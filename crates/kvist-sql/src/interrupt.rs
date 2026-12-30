//! Statement cancellation: client cancel requests, clients that hang up, `statement_timeout`,
//! `transaction_timeout`, `lock_timeout`, and server-enforced branch tier ceilings.

use std::cell::{Cell, RefCell};
use std::sync::atomic::{AtomicBool, AtomicU64, AtomicUsize, Ordering};
use std::sync::{Arc, Mutex, OnceLock};
use std::time::{Duration, Instant};

use kvist_store::{AdvisoryKey, KvistStore, StoreError, TableLockMode};

use crate::commit::{Guard, LockSet};
use crate::error::{SqlError, SqlResult};
use crate::memory::DEFAULT_WORK_MEM_BYTES;

/// How much work is done between two looks at the clock: one step of a long calculation is 1.
const WORK_PER_CHECK: usize = 1 << 20;
/// So that is every 1,024 rows.
const WORK_PER_ROW: usize = 1 << 10;
/// Maximum work allowed on a Tokio worker during an inline attempt (~128 rows / ~50–100 µs CPU)
/// before unwinding to the low-priority offload pool.
const INLINE_WORK_LIMIT: usize = 128 * WORK_PER_ROW;

#[cfg(test)]
thread_local!(static ROWS: Cell<u32> = const { Cell::new(0) });

/// Waiting statements look at their lock every `LOCK_POLL`; this leaves room for a busy machine.
const LOCK_WAIT_FRESH_MS: u64 = 250;

/// Same text as PostgreSQL's `pg_terminate_backend`.
pub const SESSION_TERMINATED: &str = "terminating connection due to administrator command";

/// PostgreSQL 17 `transaction_timeout` message (SQLSTATE `25P04`).
pub const TRANSACTION_TIMEOUT_MESSAGE: &str = "terminating transaction due to transaction timeout";

/// PostgreSQL 17 `transaction_timeout` error (SQLSTATE `25P04`).
pub fn transaction_timeout_error() -> SqlError {
    SqlError::Pg {
        code: "25P04",
        message: TRANSACTION_TIMEOUT_MESSAGE.into(),
    }
}

/// Branch protection tier governing server-enforced session timeout ceilings.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub enum BranchTier {
    /// Protected branch (e.g. `main`): unrestricted unless explicit ceilings are configured.
    #[default]
    Protected,
    /// Non-protected (dev / preview / agent) branch: subject to standard-branch timeout ceilings.
    Standard,
}

impl BranchTier {
    pub const fn from_protected(protected: bool) -> Self {
        if protected {
            Self::Protected
        } else {
            Self::Standard
        }
    }
}

/// Optional server-enforced timeout defaults and non-overridable upper ceilings for a session.
///
/// `SessionLimits::unlimited()` leaves every ceiling and default as `None` so standalone `kvistdb`
/// and protected branches keep exact PostgreSQL defaults.
///
/// When a `max_*` ceiling is active (`Some(cap)` with `cap > Duration::ZERO`):
/// - Effective timeout starts at `default_*` clamped to `cap` (or `cap` when no default is set).
/// - A client setting a stricter positive timeout lowers the effective timeout.
/// - Attempting to disable (`0`) or exceed the ceiling clamps the effective timeout to `cap`,
///   and `SHOW` / `current_setting()` report the effective clamped value transparently.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub struct SessionLimits {
    pub tier: BranchTier,
    pub default_statement_timeout: Option<Duration>,
    pub max_statement_timeout: Option<Duration>,
    pub default_idle_in_transaction_timeout: Option<Duration>,
    pub max_idle_in_transaction_timeout: Option<Duration>,
    pub default_transaction_timeout: Option<Duration>,
    pub max_transaction_timeout: Option<Duration>,
    pub default_lock_timeout: Option<Duration>,
    pub max_lock_timeout: Option<Duration>,
    /// Optional default `work_mem` in bytes for this session.
    pub default_work_mem_bytes: Option<u64>,
    /// Optional non-overridable upper ceiling on `work_mem` in bytes for this session.
    pub max_work_mem_bytes: Option<u64>,
}

impl SessionLimits {
    /// Unrestricted limits (all ceilings and defaults `None`).
    pub const fn unlimited() -> Self {
        Self {
            tier: BranchTier::Protected,
            default_statement_timeout: None,
            max_statement_timeout: None,
            default_idle_in_transaction_timeout: None,
            max_idle_in_transaction_timeout: None,
            default_transaction_timeout: None,
            max_transaction_timeout: None,
            default_lock_timeout: None,
            max_lock_timeout: None,
            default_work_mem_bytes: None,
            max_work_mem_bytes: None,
        }
    }

    /// Unrestricted limits tagged with `tier`.
    pub const fn for_tier(tier: BranchTier) -> Self {
        Self {
            tier,
            ..Self::unlimited()
        }
    }

    /// Resolve the active limits for `tier` given the configured ceilings for `Standard` branches.
    pub const fn resolve_for_tier(tier: BranchTier, standard_limits: Self) -> Self {
        match tier {
            BranchTier::Protected => Self::unlimited(),
            BranchTier::Standard => Self {
                tier: BranchTier::Standard,
                ..standard_limits
            },
        }
    }

    /// Returns `(default_ms, max_ms)` for a managed timeout parameter name, where `None` means
    /// unset/unlimited. Non-positive durations are treated as `None`.
    pub(crate) fn bounds_ms(&self, name: &str) -> (Option<u64>, Option<u64>) {
        let to_ms = |d: Option<Duration>| {
            d.map(|d| (d.as_millis().min(u128::from(i32::MAX as u64))) as u64)
                .filter(|&ms| ms > 0)
        };
        match name {
            "statement_timeout" => (
                to_ms(self.default_statement_timeout),
                to_ms(self.max_statement_timeout),
            ),
            "idle_in_transaction_session_timeout" => (
                to_ms(self.default_idle_in_transaction_timeout),
                to_ms(self.max_idle_in_transaction_timeout),
            ),
            "transaction_timeout" => (
                to_ms(self.default_transaction_timeout),
                to_ms(self.max_transaction_timeout),
            ),
            "lock_timeout" => (
                to_ms(self.default_lock_timeout),
                to_ms(self.max_lock_timeout),
            ),
            _ => (None, None),
        }
    }

    /// Resolve effective milliseconds for timeout GUC `name`, returning `(effective_ms, clamped)`.
    /// `configured_ms` is `None` when the client has not explicitly set the parameter.
    pub(crate) fn effective_timeout_ms(
        &self,
        name: &str,
        configured_ms: Option<u64>,
    ) -> (u64, bool) {
        let (default_ms, max_ms) = self.bounds_ms(name);
        match (configured_ms, max_ms) {
            (Some(v), Some(cap)) => {
                if v == 0 || v > cap {
                    (cap, true)
                } else {
                    (v, false)
                }
            }
            (None, Some(cap)) => {
                let eff = default_ms.map_or(cap, |d| d.min(cap));
                (eff, true)
            }
            (Some(v), None) => (v, false),
            (None, None) => match default_ms {
                Some(d) => (d, true),
                None => (0, false),
            },
        }
    }

    /// Resolve effective display `work_mem` bytes (`SHOW` / `current_setting` / `set_config`),
    /// returning `(effective_bytes, clamped)`.
    /// `configured_bytes` is `None` when the client has not explicitly set `work_mem`.
    pub(crate) fn effective_work_mem_bytes(&self, configured_bytes: Option<u64>) -> (u64, bool) {
        let explicit_default = self.default_work_mem_bytes.filter(|&b| b > 0);
        let max_bytes = self.max_work_mem_bytes.filter(|&b| b > 0);
        match (configured_bytes, max_bytes) {
            (Some(v), Some(cap)) if v > cap => (cap, true),
            (Some(v), _) => (v, false),
            (None, Some(cap)) => (explicit_default.map_or(cap, |d| d.min(cap)), true),
            (None, None) => match explicit_default {
                Some(d) => (d, true),
                None => (DEFAULT_WORK_MEM_BYTES, false),
            },
        }
    }

    /// Resolve the hard per-query `work_mem` enforcement cap in bytes (`0` = unlimited).
    ///
    /// Standalone `kvistdb` / `BranchTier::Protected` runs without a hard per-query cap unless
    /// the client explicitly set `work_mem` or a server default/ceiling applies.
    pub(crate) fn enforced_work_mem_bytes(&self, configured_bytes: Option<u64>) -> u64 {
        let explicit_default = self.default_work_mem_bytes.filter(|&b| b > 0);
        let max_bytes = self.max_work_mem_bytes.filter(|&b| b > 0);
        match (configured_bytes, max_bytes) {
            (Some(v), Some(cap)) => v.min(cap),
            (Some(v), None) => v,
            (None, Some(cap)) => explicit_default.map_or(cap, |d| d.min(cap)),
            (None, None) => explicit_default.unwrap_or(0),
        }
    }
}

/// Format a timeout duration in milliseconds in PostgreSQL's canonical `SHOW` style.
pub(crate) fn format_duration_ms(ms: u64) -> String {
    if ms == 0 {
        return "0".into();
    }
    if ms.is_multiple_of(86_400_000) {
        format!("{}d", ms / 86_400_000)
    } else if ms.is_multiple_of(3_600_000) {
        format!("{}h", ms / 3_600_000)
    } else if ms.is_multiple_of(60_000) {
        format!("{}min", ms / 60_000)
    } else if ms.is_multiple_of(1_000) {
        format!("{}s", ms / 1_000)
    } else {
        format!("{ms}ms")
    }
}

/// Looks whether a client is still connected. Says when to look again, or `None` if it is gone.
type Look = Box<dyn Fn() -> Option<Duration> + Send + Sync>;

/// Optional callback invoked when a statement is cancelled or terminated while queued.
type Wake = Arc<dyn Fn() + Send + Sync>;

#[derive(Default)]
struct RunState {
    running: bool,
    generation: u64,
    wake: Option<Wake>,
}

/// Stops the running statement of a session from another thread.
#[derive(Default)]
pub struct Interrupt {
    /// A statement is running (or queued in admission). Guards against a late cancel hitting the
    /// next statement, and holds the optional async wake callback while queued.
    running: Mutex<RunState>,
    /// It is made of several steps, which don't start and finish on their own.
    in_steps: AtomicBool,
    /// Set when an inline attempt unwinds with `NeedsOffload` and hands off directly to an
    /// offloaded re-run: preserves `running`, `cancelled`, and `deadline` across the handoff so
    /// `statement_timeout` counts from the first start and concurrent cancels are never lost.
    handoff: AtomicBool,
    cancelled: AtomicBool,
    /// Running statement was proactively shed under global query memory pressure (`53200`).
    oom_shed: AtomicBool,
    /// The whole session has to end. Never cleared.
    terminated: AtomicBool,
    /// When the statement last found its lock taken: milliseconds since `epoch()`, 0 = never.
    lock_wait_seen: AtomicU64,
    /// Statement deadline in milliseconds since `epoch()` (+1), 0 = none.
    deadline: AtomicU64,
    /// Transaction wall-clock deadline in milliseconds since `epoch()` (+1), 0 = none.
    tx_deadline: AtomicU64,
    /// Milliseconds, 0 = wait forever.
    lock_timeout: AtomicU64,
    client: OnceLock<Look>,
    /// Milliseconds between two looks at the client, 0 = never look.
    client_interval: AtomicU64,
    /// Milliseconds since `epoch()`, 0 = never.
    next_look: AtomicU64,
    /// Optional shared counter of currently executing `BranchTier::Protected` queries. When > 0,
    /// `BranchTier::Standard` scans stay single-core so protected branches get all CPU cores.
    protected_active: OnceLock<Arc<AtomicUsize>>,
    /// What happens while the next commit is applied.
    #[cfg(test)]
    pub(crate) in_commit: Mutex<Option<InCommit>>,
}

#[cfg(test)]
pub(crate) enum InCommit {
    Timeout,
    LookForClient,
}

thread_local! {
    /// What stops the statement that runs on this thread.
    static RUNNING: RefCell<Option<Arc<Interrupt>>> = const { RefCell::new(None) };
    /// Done since the last look at the clock.
    static WORK: Cell<usize> = const { Cell::new(0) };
    /// How often [`with_budget`] still lets this thread look at the clock.
    static BUDGET: Cell<Option<u64>> = const { Cell::new(None) };
    /// How many rows [`with_budget`] still lets scans on several cores go through.
    static SCAN_BUDGET: Cell<u64> = const { Cell::new(u64::MAX) };
}

/// Restores what was there before for the statement that ran on this thread.
pub(crate) struct RunningGuard(Option<Arc<Interrupt>>);

impl Drop for RunningGuard {
    fn drop(&mut self) {
        RUNNING.replace(self.0.take());
    }
}

/// For functions that do not get to know the session: `interrupt` stops what runs on this thread.
pub(crate) fn use_on_this_thread(interrupt: Arc<Interrupt>) -> RunningGuard {
    RunningGuard(RUNNING.replace(Some(interrupt)))
}

/// What stops the statement that runs on this thread.
pub(crate) fn running() -> Option<Arc<Interrupt>> {
    RUNNING.with_borrow(Clone::clone)
}

/// Let `interrupt` stop what runs on this thread, until the last [`RunningGuard`] is dropped.
pub(crate) fn switch_running(interrupt: Option<Arc<Interrupt>>) {
    RUNNING.set(interrupt);
}

/// Fails if the statement that runs on this thread has to stop.
pub(crate) fn check_running() -> SqlResult<()> {
    RUNNING.with_borrow(|i| i.as_ref().map_or(Ok(()), |i| i.check()))
}

/// Reset the thread-local work counter at the start of a statement. During an inline attempt on a
/// Tokio worker, pre-bias `WORK` so `tick()` / `count_work()` unwind with `NeedsOffload` after
/// `INLINE_WORK_LIMIT` work units without adding any branch to the per-row fast path.
#[inline]
pub(crate) fn reset_work_for_statement() {
    if kvist_store::is_inline_attempt() {
        WORK.set(WORK_PER_CHECK - INLINE_WORK_LIMIT);
    } else {
        WORK.set(0);
    }
}

/// Fail with `NeedsOffload` if running inline on a Tokio worker, before any irreversible side
/// effect (sequence increment, advisory lock, `set_config`, `pg_notify`, write, user function).
/// On an offload thread, permanently disarms CPU-priority demotion for this statement so a
/// side-effecting call (e.g. a writing function reached via a view or RLS policy) never drops
/// to `nice +15`.
#[inline]
pub(crate) fn before_side_effect(_site: &'static str) -> SqlResult<()> {
    if kvist_store::is_inline_attempt() {
        return Err(SqlError::needs_offload());
    }
    kvist_store::disarm_offload_demote();
    Ok(())
}

/// Count `steps` of a long calculation. Looks at the clock now and then.
#[inline]
pub(crate) fn count_work(steps: usize) -> SqlResult<()> {
    let done = WORK.get().saturating_add(steps);
    WORK.set(done);
    match done < WORK_PER_CHECK {
        true => Ok(()),
        false => check_after_work(),
    }
}

/// Run `f`, but fail once it has gone through more than about `rows` rows, or before scans on several
/// cores go through more than `scanned`. For work that may not pay off: [`Interrupt::check`] tells this
/// from a statement that has to stop.
pub(crate) fn with_budget<T>(
    rows: u64,
    scanned: u64,
    f: impl FnOnce() -> SqlResult<T>,
) -> SqlResult<T> {
    struct Restore(Option<u64>, u64);
    impl Drop for Restore {
        fn drop(&mut self) {
            BUDGET.set(self.0);
            SCAN_BUDGET.set(self.1);
        }
    }
    let looks = rows / (WORK_PER_CHECK / WORK_PER_ROW) as u64 + 1;
    let _restore = Restore(
        BUDGET.replace(Some(looks)),
        SCAN_BUDGET.replace(scanned.min(SCAN_BUDGET.get())),
    );
    f()
}

/// Does [`with_budget`] limit the scans on several cores that this thread starts?
#[inline]
pub(crate) fn limits_scans() -> bool {
    SCAN_BUDGET.get() != u64::MAX
}

/// Count the `rows` that such a scan is about to go through.
pub(crate) fn spend_scan(rows: u64) -> SqlResult<()> {
    if !limits_scans() {
        return Ok(());
    }
    match SCAN_BUDGET.get().checked_sub(rows) {
        Some(left) => {
            SCAN_BUDGET.set(left);
            Ok(())
        }
        None => Err(too_long()),
    }
}

fn too_long() -> SqlError {
    SqlError::Pg {
        code: "57014",
        message: "canceling a calculation that takes too long".into(),
    }
}

fn spend_budget() -> SqlResult<()> {
    let Some(left) = BUDGET.get() else {
        return Ok(());
    };
    // Paid by `spend_scan`, whichever thread does it.
    if kvist_store::scans_parts() {
        return Ok(());
    }
    BUDGET.set(Some(left.saturating_sub(1)));
    match left {
        0 => Err(too_long()),
        _ => Ok(()),
    }
}

#[cold]
fn check_after_work() -> SqlResult<()> {
    if kvist_store::is_inline_attempt() {
        WORK.set(0);
        return Err(SqlError::needs_offload());
    }
    kvist_store::maybe_demote_offload_thread();
    spend_budget()?;
    // Without a statement, the next `tick` looks.
    if RUNNING.with_borrow(Option::is_some) {
        WORK.set(0);
    }
    check_running()
}

fn epoch() -> Instant {
    static EPOCH: OnceLock<Instant> = OnceLock::new();
    *EPOCH.get_or_init(Instant::now)
}

/// Current monotonic instant, guaranteeing the interrupt epoch is initialized first.
pub(crate) fn now_instant() -> Instant {
    let _ = epoch();
    Instant::now()
}

/// Convert a monotonic instant to non-zero milliseconds since `epoch()` (+1).
pub(crate) fn instant_to_epoch_ms(at: Instant) -> u64 {
    (at.saturating_duration_since(epoch()).as_millis() as u64).saturating_add(1)
}

fn now_ms() -> u64 {
    (epoch().elapsed().as_millis() as u64).saturating_add(1)
}

impl Interrupt {
    /// Cancel the running statement. Returns `false` if there is none.
    pub fn cancel(&self) -> bool {
        let (was_running, wake) = {
            let state = self.running.lock().unwrap_or_else(|e| e.into_inner());
            if state.running {
                self.cancelled.store(true, Ordering::Release);
            }
            (
                state.running,
                state.running.then(|| state.wake.clone()).flatten(),
            )
        };
        if let Some(wake) = wake {
            wake();
        }
        was_running
    }

    /// Current statement generation token (monotonically incremented by [`Self::start`]).
    pub(crate) fn current_generation(&self) -> u64 {
        self.running
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .generation
    }

    /// Proactively shed the running statement due to global query memory pressure (`53200`).
    /// Unlike [`Self::terminate`], the session remains usable for subsequent queries.
    pub fn shed_for_oom(&self) {
        self.shed_for_oom_generation(0);
    }

    /// Generation-gated variant of [`Self::shed_for_oom`]: when `expected_gen != 0`, only fires
    /// if the exact statement identified by `expected_gen` is still running, preventing a late
    /// shed from killing a subsequent innocent statement on the same session.
    pub(crate) fn shed_for_oom_generation(&self, expected_gen: u64) {
        let wake = {
            let state = self.running.lock().unwrap_or_else(|e| e.into_inner());
            if expected_gen != 0 && (!state.running || state.generation != expected_gen) {
                return;
            }
            self.oom_shed.store(true, Ordering::Release);
            state.wake.clone()
        };
        if let Some(wake) = wake {
            wake();
        }
    }

    /// Returns `true` if the running statement was marked shed due to OOM pressure.
    pub fn is_oom_shed(&self) -> bool {
        self.oom_shed.load(Ordering::Acquire)
    }

    /// Stop the running statement and make every later one fail. The connection's owner ends the
    /// session once it sees `is_terminated`.
    pub fn terminate(&self) {
        self.terminated.store(true, Ordering::Release);
        let wake = self
            .running
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .wake
            .clone();
        if let Some(wake) = wake {
            wake();
        }
    }

    /// Attach the shared count of active `BranchTier::Protected` queries so `BranchTier::Standard`
    /// scans dynamically yield multi-core worker threads while protected branches are running.
    pub fn set_protected_active_counter(&self, counter: Arc<AtomicUsize>) {
        let _ = self.protected_active.set(counter);
    }

    /// Returns `true` when at least one `BranchTier::Protected` query is currently executing.
    #[inline]
    pub fn is_protected_active(&self) -> bool {
        self.protected_active
            .get()
            .is_some_and(|c| c.load(Ordering::Relaxed) > 0)
    }

    /// Remaining time until the currently running statement's `statement_timeout` deadline, if
    /// one is active (e.g. across streaming `ClientWait` chunks). Returns `Some(Duration::ZERO)`
    /// once already expired.
    pub fn remaining_statement_timeout(&self) -> Option<Duration> {
        let deadline = self.deadline.load(Ordering::Relaxed);
        if deadline == 0 {
            return None;
        }
        Some(Duration::from_millis(deadline.saturating_sub(now_ms())))
    }

    /// Mark this interrupt as active while a statement waits asynchronously in query admission,
    /// invoking `wake` whenever [`Self::cancel`] or [`Self::terminate`] is called.
    pub fn begin_queued_wait(&self, wake: Arc<dyn Fn() + Send + Sync>) -> QueuedWaitGuard<'_> {
        let mut state = self.running.lock().unwrap_or_else(|e| e.into_inner());
        let was_running = state.running;
        let prev_wake = state.wake.replace(wake);
        if !was_running {
            state.running = true;
        }
        QueuedWaitGuard {
            interrupt: self,
            was_running,
            prev_wake,
            finished: false,
        }
    }

    pub fn is_terminated(&self) -> bool {
        self.terminated.load(Ordering::Acquire)
    }

    /// Is the running statement waiting for another session's lock?
    pub fn is_waiting_for_lock(&self) -> bool {
        let seen = self.lock_wait_seen.load(Ordering::Relaxed);
        seen != 0 && now_ms().saturating_sub(seen) <= LOCK_WAIT_FRESH_MS
    }

    /// Statements stop once `look` says that the client is gone, and so does the session. It is
    /// called by the thread that runs the statement.
    pub fn watch_client(&self, look: impl Fn() -> Option<Duration> + Send + Sync + 'static) {
        let _ = self.client.set(Box::new(look));
    }

    /// The rest of the statement matters even if nobody hears of it.
    pub(crate) fn ignore_client(&self) {
        self.next_look.store(0, Ordering::Relaxed);
    }

    pub(crate) fn start(
        &self,
        statement_timeout: u64,
        tx_deadline: u64,
        lock_timeout: u64,
        client_interval: u64,
    ) -> u64 {
        if self.in_steps.load(Ordering::Relaxed) {
            return self.current_generation();
        }
        if self.handoff.swap(false, Ordering::AcqRel) {
            // Continuation of an inline attempt that bailed with `NeedsOffload`: keep `running`,
            // `cancelled`, and the original `deadline`/`tx_deadline` intact.
            self.lock_timeout.store(lock_timeout, Ordering::Relaxed);
            return self.current_generation();
        }
        let after = |ms| match ms {
            0 => 0,
            t => now_ms().saturating_add(t).max(1),
        };
        (self.deadline).store(after(statement_timeout), Ordering::Relaxed);
        (self.tx_deadline).store(tx_deadline, Ordering::Relaxed);
        if self.client.get().is_some() {
            (self.client_interval).store(client_interval, Ordering::Relaxed);
            (self.next_look).store(after(client_interval), Ordering::Relaxed);
        }
        self.lock_timeout.store(lock_timeout, Ordering::Relaxed);
        self.oom_shed.store(false, Ordering::Release);
        let mut state = self.running.lock().unwrap_or_else(|e| e.into_inner());
        state.generation = state.generation.wrapping_add(1).max(1);
        state.running = true;
        state.generation
    }

    /// Preserve `running`, `cancelled`, and `deadline` after an inline attempt bails with
    /// `NeedsOffload` until the offloaded re-run calls [`Self::start`] (or [`Self::cancel_handoff`]
    /// aborts it).
    pub(crate) fn mark_handoff(&self) {
        self.lock_wait_seen.store(0, Ordering::Relaxed);
        self.handoff.store(true, Ordering::Release);
    }

    /// Clean up a pending inline-to-offload handoff if the caller aborts before the offloaded
    /// re-run starts (e.g., admission timeout, cancel, or task drop).
    pub fn cancel_handoff(&self) {
        if self.handoff.swap(false, Ordering::AcqRel) {
            self.in_steps.store(false, Ordering::Relaxed);
            self.finish();
        }
    }

    pub(crate) fn finish(&self) {
        self.lock_wait_seen.store(0, Ordering::Relaxed);
        if self.in_steps.load(Ordering::Relaxed) {
            return;
        }
        self.handoff.store(false, Ordering::Release);
        let mut state = self.running.lock().unwrap_or_else(|e| e.into_inner());
        state.running = false;
        self.cancelled.store(false, Ordering::Release);
        self.oom_shed.store(false, Ordering::Release);
        self.deadline.store(0, Ordering::Relaxed);
        self.tx_deadline.store(0, Ordering::Relaxed);
        self.next_look.store(0, Ordering::Relaxed);
    }

    /// Fails if the running statement has to stop.
    pub fn check(&self) -> SqlResult<()> {
        let stop = |why: &str| {
            Err(SqlError::Pg {
                code: "57014",
                message: format!("canceling statement due to {why}"),
            })
        };
        if self.is_terminated() {
            return Err(SqlError::Pg {
                code: "57P01",
                message: SESSION_TERMINATED.into(),
            });
        }
        if self.cancelled.load(Ordering::Acquire) {
            return stop("user request");
        }
        if self.oom_shed.load(Ordering::Acquire) {
            return Err(SqlError::out_of_memory(
                "out of memory: standard-branch query shed due to global query memory pressure",
            ));
        }
        kvist_store::maybe_demote_offload_thread();
        let deadline = self.deadline.load(Ordering::Relaxed);
        let tx_deadline = self.tx_deadline.load(Ordering::Relaxed);
        let next_look = self.next_look.load(Ordering::Relaxed);
        if deadline == 0 && tx_deadline == 0 && next_look == 0 {
            return Ok(());
        }
        let now = now_ms();
        let stmt_expired = deadline != 0 && now >= deadline;
        let tx_expired = tx_deadline != 0 && now >= tx_deadline;
        if tx_expired && (!stmt_expired || tx_deadline <= deadline) {
            return Err(transaction_timeout_error());
        }
        if stmt_expired {
            return stop("statement timeout");
        }
        if next_look != 0 && now >= next_look {
            return self.look_for_client(now);
        }
        Ok(())
    }

    /// Like `check`, while the store applies the commit of the statement.
    pub(crate) fn check_commit(&self) -> SqlResult<()> {
        #[cfg(test)]
        match self.in_commit.lock().unwrap().take() {
            Some(InCommit::Timeout) => self.deadline.store(1, Ordering::Relaxed),
            Some(InCommit::LookForClient) => self.next_look.store(1, Ordering::Relaxed),
            None => {}
        }
        self.check()
    }

    #[cold]
    fn look_for_client(&self, now: u64) -> SqlResult<()> {
        let interval = self.client_interval.load(Ordering::Relaxed);
        // Other threads of this statement don't have to look as well.
        self.next_look.store(now + interval, Ordering::Relaxed);
        match self.client.get().map(|look| look()) {
            None => Ok(()),
            Some(Some(pause)) => {
                let pause = pause.min(Duration::from_millis(interval)).as_millis() as u64;
                self.next_look.store(now + pause, Ordering::Relaxed);
                Ok(())
            }
            Some(None) => {
                self.terminate();
                Err(SqlError::Pg {
                    code: "08006",
                    message: "connection to client lost".into(),
                })
            }
        }
    }

    /// Cheap version of `check` for loops over rows.
    #[inline]
    pub(crate) fn tick(&self) -> SqlResult<()> {
        #[cfg(test)]
        if !kvist_store::scans_parts() {
            ROWS.set(ROWS.get().wrapping_add(1));
        }
        let done = WORK.get().saturating_add(WORK_PER_ROW);
        if done < WORK_PER_CHECK {
            WORK.set(done);
            return Ok(());
        }
        WORK.set(0);
        if kvist_store::is_inline_attempt() {
            return Err(SqlError::needs_offload());
        }
        kvist_store::maybe_demote_offload_thread();
        spend_budget()?;
        self.check()
    }
}

/// How often this thread has called [`Interrupt::tick`], but for scans that several threads can
/// share. `FOLDED` has the rows of those.
#[cfg(test)]
pub(crate) fn ticks() -> u32 {
    ROWS.get()
}

impl Interrupt {
    /// To be called now and then while waiting for a lock: fails once the statement has to stop.
    pub(crate) fn check_waiting(&self, since: Instant) -> SqlResult<()> {
        self.check()?;
        self.lock_wait_seen
            .store(now_ms().max(1), Ordering::Relaxed);
        let timeout = match self.lock_timeout.load(Ordering::Relaxed) {
            0 => return Ok(()),
            ms => Duration::from_millis(ms),
        };
        if since.elapsed() < timeout {
            return Ok(());
        }
        Err(SqlError::Pg {
            code: "55P03",
            message: "canceling statement due to lock timeout".into(),
        })
    }
}

/// Fails if the branch was deleted. Whoever waits for a lock on it would wait for nothing.
pub(crate) fn check_branch(store: &KvistStore, branch: &str, id: u64) -> SqlResult<()> {
    match store.branch_id(branch) {
        Some(current) if current == id => Ok(()),
        _ => Err(StoreError::BranchNotFound(branch.to_string()).into()),
    }
}

/// Restores [`Interrupt`] state when an async admission wait ends or is dropped.
pub struct QueuedWaitGuard<'a> {
    interrupt: &'a Interrupt,
    was_running: bool,
    prev_wake: Option<Wake>,
    finished: bool,
}

impl QueuedWaitGuard<'_> {
    /// Atomically finish the queued wait while checking whether a concurrent [`Interrupt::cancel`]
    /// or [`Interrupt::terminate`] fired before `running` was cleared (zero cancel-swallow race).
    pub fn finish(mut self) -> SqlResult<()> {
        let (terminated, cancelled) = {
            let mut state = self
                .interrupt
                .running
                .lock()
                .unwrap_or_else(|e| e.into_inner());
            let terminated = self.interrupt.is_terminated();
            let cancelled = self.interrupt.cancelled.load(Ordering::Acquire);
            state.wake = self.prev_wake.take();
            if !self.was_running && !self.interrupt.in_steps.load(Ordering::Relaxed) {
                state.running = false;
                self.interrupt.cancelled.store(false, Ordering::Release);
                self.interrupt.deadline.store(0, Ordering::Relaxed);
                self.interrupt.tx_deadline.store(0, Ordering::Relaxed);
                self.interrupt.next_look.store(0, Ordering::Relaxed);
            }
            self.finished = true;
            (terminated, cancelled)
        };
        if terminated {
            return Err(SqlError::Pg {
                code: "57P01",
                message: SESSION_TERMINATED.into(),
            });
        }
        if cancelled {
            return Err(SqlError::Pg {
                code: "57014",
                message: "canceling statement due to user request".into(),
            });
        }
        self.interrupt.check()
    }
}

impl Drop for QueuedWaitGuard<'_> {
    fn drop(&mut self) {
        if self.finished {
            return;
        }
        let mut state = self
            .interrupt
            .running
            .lock()
            .unwrap_or_else(|e| e.into_inner());
        state.wake = self.prev_wake.take();
        if !self.was_running && !self.interrupt.in_steps.load(Ordering::Relaxed) {
            state.running = false;
            self.interrupt.cancelled.store(false, Ordering::Release);
            self.interrupt.deadline.store(0, Ordering::Relaxed);
            self.interrupt.tx_deadline.store(0, Ordering::Relaxed);
            self.interrupt.next_look.store(0, Ordering::Relaxed);
        }
    }
}

/// A statement that runs in steps while its client sends data. It can be cancelled and time out as
/// a whole, but between the steps whoever waits has to look.
pub struct ClientWait {
    interrupt: Arc<Interrupt>,
    handoff: bool,
}

impl ClientWait {
    /// The statement must have been started.
    pub(crate) fn new(interrupt: Arc<Interrupt>) -> Self {
        interrupt.in_steps.store(true, Ordering::Relaxed);
        Self {
            interrupt,
            handoff: false,
        }
    }

    /// Disarm `Drop` so an inline `NeedsOffload` unwind preserves `running`, `cancelled`, and
    /// `deadline` for the offloaded re-run instead of clearing them via `finish()`.
    pub(crate) fn into_handoff(mut self) {
        self.handoff = true;
        self.interrupt.in_steps.store(false, Ordering::Relaxed);
        self.interrupt.mark_handoff();
    }

    /// Fails if the statement has to stop.
    pub fn check(&self) -> SqlResult<()> {
        self.interrupt.check()
    }
}

impl Drop for ClientWait {
    fn drop(&mut self) {
        if self.handoff {
            return;
        }
        self.interrupt.in_steps.store(false, Ordering::Relaxed);
        self.interrupt.finish();
    }
}

/// Takes locks for one session.
pub(crate) struct Locker<'a> {
    pub store: &'a KvistStore,
    pub branch: &'a str,
    pub branch_id: u64,
    pub owner: u64,
    pub interrupt: &'a Interrupt,
    /// Locks from an earlier attempt of the running statement that this one has not asked for yet.
    /// Released before waiting for any other, so a retry causes no deadlock.
    pub earlier: &'a RefCell<LockSet>,
}

impl Locker<'_> {
    pub fn lock(&self, key: &[u8]) -> SqlResult<Guard> {
        if let Some(guard) = self.try_lock(key) {
            return Ok(guard);
        }
        self.earlier.borrow_mut().clear();
        let guard = (self.store).lock_row(self.branch_id, key, self.owner, self.while_waiting())?;
        Ok(Arc::new(guard))
    }

    pub fn lock_advisory(&self, key: &AdvisoryKey, for_tx: bool) -> SqlResult<()> {
        if self.store.try_advisory_lock(key, self.owner, for_tx) {
            return Ok(());
        }
        self.earlier.borrow_mut().clear();
        (self.store).advisory_lock(key, self.owner, for_tx, self.while_waiting())
    }

    fn while_waiting(&self) -> impl Fn() -> SqlResult<()> + '_ {
        let since = Instant::now();
        move || {
            check_branch(self.store, self.branch, self.branch_id)?;
            self.interrupt.check_waiting(since)
        }
    }

    pub fn try_lock(&self, key: &[u8]) -> Option<Guard> {
        let earlier = self.earlier.borrow_mut().remove(key);
        earlier.or_else(|| {
            let guard = self.store.try_lock_row(self.branch_id, key, self.owner)?;
            Some(Arc::new(guard) as Guard)
        })
    }

    /// Take the lock with a key of [`crate::commit::table_lock_key`]. Also tells whether that took
    /// waiting, or gives `None` if it would, but `may_wait` is not set.
    pub fn lock_table(
        &self,
        key: &[u8],
        mode: TableLockMode,
        may_wait: bool,
    ) -> SqlResult<Option<(Guard, bool)>> {
        if let Some(guard) = self.earlier.borrow_mut().remove(key) {
            return Ok(Some((guard, false)));
        }
        let (store, table) = (self.store, &key[..key.len() - 1]);
        if let Some(guard) = store.try_lock_table(self.branch_id, table, self.owner, mode) {
            return Ok(Some((Arc::new(guard), false)));
        }
        if !may_wait {
            return Ok(None);
        }
        self.earlier.borrow_mut().clear();
        let waiting = self.while_waiting();
        let guard = store.lock_table(self.branch_id, table, self.owner, mode, waiting)?;
        Ok(Some((Arc::new(guard), true)))
    }
}

/// Parse a duration setting such as `250`, `'250ms'`, `'1.5s'` or `'1min'` into milliseconds. The
/// largest is the one of PostgreSQL, about 24 days.
pub(crate) fn parse_duration_ms(name: &str, raw: &str) -> SqlResult<u64> {
    let s = raw.trim();
    if s.eq_ignore_ascii_case("default") {
        return Ok(0);
    }
    let is_number = |c: char| c.is_ascii_digit() || c == '.';
    let digits = s.find(|c| !is_number(c)).unwrap_or(s.len());
    let unit = match s[digits..].trim() {
        "us" => 0.001,
        "" | "ms" => 1.0,
        "s" => 1_000.0,
        "min" => 60_000.0,
        "h" => 3_600_000.0,
        "d" => 86_400_000.0,
        _ => f64::NAN,
    };
    (s[..digits].parse::<f64>().ok())
        .map(|n| (n * unit).round_ties_even())
        .filter(|ms| *ms <= f64::from(i32::MAX))
        .map(|ms| ms as u64)
        .ok_or_else(|| SqlError::Pg {
            code: "22023",
            message: format!("invalid value for parameter \"{name}\": \"{raw}\""),
        })
}
