//! Asynchronous priority query admission for multi-tenant noisy-neighbor isolation.
//!
//! Gates low-priority (`BranchTier::Standard`) queries **asynchronously before** entering
//! `tokio::task::block_in_place` so queued queries hold zero Tokio blocking threads and zero
//! storage/row/table locks.
//!
//! Key properties:
//! - **Zero-overhead protected hot path:** `BranchTier::Protected` queries (e.g. `main`) never
//!   queue or acquire a mutex — they increment an atomic counter on entry and decrement it on drop.
//! - **Work-conserving burst:** When no `Protected` query is active, `Standard` branches burst up
//!   to `standard_burst_slots` (default: host CPU count) globally, bounded per branch by
//!   `max_active_queries_per_standard_branch` (default: `4`).
//! - **Dynamic prod protection:** Whenever `protected_active > 0`, the global `Standard` budget
//!   collapses to `standard_contended_slots` (default: `(cores / 4).max(1)`), and `Standard`
//!   parallel scans yield multi-core worker threads via `protected_active_counter()`.
//! - **CockroachDB-style lock-holder bypass:** Any session already holding locks or staged writes
//!   in an open transaction bypasses queuing immediately so it finishes and releases locks with
//!   zero priority inversion.

use std::collections::HashMap;
use std::future::Future;
use std::sync::atomic::{AtomicU64, AtomicUsize, Ordering};
use std::sync::{Arc, Mutex, OnceLock};
use std::time::{Duration, Instant};

use kvist_sql::{BranchTier, Interrupt, SqlError, transaction_timeout_error};
use tokio::sync::Notify;

/// Default maximum concurrent queries allowed per `BranchTier::Standard` branch when admission is
/// enabled.
pub const DEFAULT_MAX_ACTIVE_QUERIES_PER_STANDARD_BRANCH: usize = 4;

/// Configuration for [`QueryAdmission`].
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct AdmissionConfig {
    /// Maximum concurrent queries a single `BranchTier::Standard` branch may execute at once.
    pub max_active_queries_per_standard_branch: usize,
    /// Global concurrent query budget across all `Standard` branches when no `Protected` query is
    /// executing (work-conserving burst).
    pub standard_burst_slots: usize,
    /// Global concurrent query budget across all `Standard` branches while at least one
    /// `Protected` query is executing.
    pub standard_contended_slots: usize,
}

impl Default for AdmissionConfig {
    fn default() -> Self {
        Self::with_max_per_standard_branch(DEFAULT_MAX_ACTIVE_QUERIES_PER_STANDARD_BRANCH)
    }
}

fn host_cores() -> usize {
    static CORES: OnceLock<usize> = OnceLock::new();
    *CORES.get_or_init(|| {
        // Cached once per process (same pattern as `kvist_store::memory::cores`).
        #[allow(clippy::disallowed_methods)]
        std::thread::available_parallelism()
            .map(|n| n.get())
            .unwrap_or(4)
            .max(1)
    })
}

impl AdmissionConfig {
    /// Build a default work-conserving configuration using host CPU parallelism and the given
    /// per-branch concurrency cap for `BranchTier::Standard` branches.
    pub fn with_max_per_standard_branch(max_active_queries_per_standard_branch: usize) -> Self {
        let cores = host_cores();
        Self {
            max_active_queries_per_standard_branch: max_active_queries_per_standard_branch.max(1),
            standard_burst_slots: cores,
            standard_contended_slots: (cores / 4).max(1),
        }
    }

    fn normalized(self) -> Self {
        let max_per_branch = self.max_active_queries_per_standard_branch.max(1);
        let burst = self.standard_burst_slots.max(1);
        let contended = self.standard_contended_slots.clamp(1, burst);
        Self {
            max_active_queries_per_standard_branch: max_per_branch,
            standard_burst_slots: burst,
            standard_contended_slots: contended,
        }
    }
}

/// Point-in-time snapshot of [`QueryAdmission`] counters for observability and Prometheus `/metrics`.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub struct AdmissionStats {
    /// Currently executing `BranchTier::Protected` queries.
    pub protected_active: usize,
    /// Currently executing admitted `BranchTier::Standard` queries.
    pub standard_active: usize,
    /// Currently queued `BranchTier::Standard` queries waiting for an admission slot.
    pub standard_queued: usize,
    /// Cumulative number of `BranchTier::Standard` queries that had to wait in the queue.
    pub standard_throttled_total: u64,
    /// Cumulative number of `BranchTier::Standard` queries that bypassed queuing because they
    /// already held locks or staged writes in an open transaction.
    pub lock_bypass_total: u64,
}

/// Error returned when a queued query is cancelled, times out, or its connection is revoked before
/// acquiring an admission slot.
#[derive(Debug)]
pub enum AdmissionError {
    /// Cancelled (`57014`), timed out (`57014` / `25P04`), or terminated (`57P01`).
    Sql(SqlError),
    /// Connection revoked due to server shutdown, listener stop, drain, or credential rotation
    /// (`57P01`).
    Revoked(&'static str),
}

#[derive(Default)]
struct StandardState {
    standard_active: usize,
    per_branch: HashMap<Arc<str>, usize>,
}

/// Shared async priority admission scheduler across branches of a server or project.
pub struct QueryAdmission {
    config: AdmissionConfig,
    protected_active: Arc<AtomicUsize>,
    standard_active: AtomicUsize,
    standard_queued: AtomicUsize,
    standard_throttled_total: AtomicU64,
    lock_bypass_total: AtomicU64,
    state: Mutex<StandardState>,
    notify: Notify,
}

impl Default for QueryAdmission {
    fn default() -> Self {
        Self::new(AdmissionConfig::default())
    }
}

impl QueryAdmission {
    pub fn new(config: AdmissionConfig) -> Self {
        Self {
            config: config.normalized(),
            protected_active: Arc::new(AtomicUsize::new(0)),
            standard_active: AtomicUsize::new(0),
            standard_queued: AtomicUsize::new(0),
            standard_throttled_total: AtomicU64::new(0),
            lock_bypass_total: AtomicU64::new(0),
            state: Mutex::new(StandardState::default()),
            notify: Notify::new(),
        }
    }

    pub fn config(&self) -> AdmissionConfig {
        self.config
    }

    /// Shared atomic counter of currently executing `BranchTier::Protected` queries. Pass to
    /// [`Interrupt::set_protected_active_counter`] so `Standard` scans yield parallel threads
    /// whenever a protected branch is active.
    pub fn protected_active_counter(&self) -> Arc<AtomicUsize> {
        Arc::clone(&self.protected_active)
    }

    /// Lightweight lock-free snapshot of admission counters.
    pub fn stats(&self) -> AdmissionStats {
        AdmissionStats {
            protected_active: self.protected_active.load(Ordering::Relaxed),
            standard_active: self.standard_active.load(Ordering::Relaxed),
            standard_queued: self.standard_queued.load(Ordering::Relaxed),
            standard_throttled_total: self.standard_throttled_total.load(Ordering::Relaxed),
            lock_bypass_total: self.lock_bypass_total.load(Ordering::Relaxed),
        }
    }

    /// O(1) lock-free admission for `BranchTier::Protected` queries (never waits).
    #[inline]
    pub fn acquire_protected(self: &Arc<Self>) -> AdmissionPermit {
        self.protected_active.fetch_add(1, Ordering::SeqCst);
        AdmissionPermit {
            admission: Arc::clone(self),
            kind: PermitKind::Protected,
        }
    }

    /// O(1) lock-free CockroachDB-style lock-holder priority bypass (never waits).
    #[inline]
    pub fn acquire_lock_bypass(self: &Arc<Self>) -> AdmissionPermit {
        self.lock_bypass_total.fetch_add(1, Ordering::Relaxed);
        AdmissionPermit {
            admission: Arc::clone(self),
            kind: PermitKind::LockBypass,
        }
    }

    /// Non-blocking attempt to acquire a `BranchTier::Standard` execution slot.
    pub fn try_acquire_standard(self: &Arc<Self>, branch_id: &str) -> Option<AdmissionPermit> {
        let mut state = self.state.lock().unwrap_or_else(|e| e.into_inner());
        let budget = self.effective_standard_budget();
        if state.standard_active >= budget {
            return None;
        }
        let branch_active = state.per_branch.get(branch_id).copied().unwrap_or(0);
        if branch_active >= self.config.max_active_queries_per_standard_branch {
            return None;
        }
        let key = if let Some((existing, count)) = state.per_branch.get_key_value(branch_id) {
            let key = Arc::clone(existing);
            let next = *count + 1;
            state.per_branch.insert(Arc::clone(&key), next);
            key
        } else {
            let key: Arc<str> = Arc::from(branch_id);
            state.per_branch.insert(Arc::clone(&key), 1);
            key
        };
        state.standard_active += 1;
        self.standard_active
            .store(state.standard_active, Ordering::Relaxed);
        Some(AdmissionPermit {
            admission: Arc::clone(self),
            kind: PermitKind::Standard { branch_id: key },
        })
    }

    /// Non-blocking attempt to acquire a `BranchTier::Standard` slot using a pre-allocated branch
    /// key (zero heap allocation on the hot path).
    pub(crate) fn try_acquire_standard_arc(
        self: &Arc<Self>,
        branch_id: &Arc<str>,
    ) -> Option<AdmissionPermit> {
        let mut state = self.state.lock().unwrap_or_else(|e| e.into_inner());
        let budget = self.effective_standard_budget();
        if state.standard_active >= budget {
            return None;
        }
        let branch_active = state.per_branch.get(branch_id).copied().unwrap_or(0);
        if branch_active >= self.config.max_active_queries_per_standard_branch {
            return None;
        }
        *state.per_branch.entry(Arc::clone(branch_id)).or_insert(0) += 1;
        state.standard_active += 1;
        self.standard_active
            .store(state.standard_active, Ordering::Relaxed);
        Some(AdmissionPermit {
            admission: Arc::clone(self),
            kind: PermitKind::Standard {
                branch_id: Arc::clone(branch_id),
            },
        })
    }

    #[inline]
    fn effective_standard_budget(&self) -> usize {
        if self.protected_active.load(Ordering::SeqCst) > 0 {
            self.config.standard_contended_slots
        } else {
            self.config.standard_burst_slots
        }
    }

    /// Acquire an execution permit asynchronously before entering `tokio::task::block_in_place`.
    ///
    /// - `BranchTier::Protected` returns immediately in O(1) without touching a mutex.
    /// - `holds_locks == true` bypasses standard queuing immediately (zero priority inversion).
    /// - `BranchTier::Standard` waits asynchronously until both its per-branch cap and the global
    ///   standard budget have capacity, respecting `statement_timeout`, `transaction_timeout`
    ///   (`25P04`), `CancelKey` (`57014`), `Interrupt::terminate` (`57P01`), and `shutdown`
    ///   (`57P01`).
    #[allow(clippy::too_many_arguments)]
    pub async fn acquire<F>(
        self: &Arc<Self>,
        branch_id: &str,
        tier: BranchTier,
        holds_locks: bool,
        interrupt: &Interrupt,
        statement_timeout: Option<Duration>,
        transaction_deadline: Option<Instant>,
        shutdown: F,
    ) -> Result<AdmissionPermit, AdmissionError>
    where
        F: Future<Output = &'static str>,
    {
        if tier == BranchTier::Protected {
            return Ok(self.acquire_protected());
        }
        if holds_locks {
            return Ok(self.acquire_lock_bypass());
        }
        if let Some(permit) = self.try_acquire_standard(branch_id) {
            return Ok(permit);
        }
        let key: Arc<str> = Arc::from(branch_id);
        self.acquire_standard_queued(
            &key,
            interrupt,
            statement_timeout,
            transaction_deadline,
            shutdown,
        )
        .await
    }

    #[allow(clippy::too_many_arguments)]
    pub(crate) async fn acquire_arc<F>(
        self: &Arc<Self>,
        branch_id: &Arc<str>,
        tier: BranchTier,
        holds_locks: bool,
        interrupt: &Interrupt,
        statement_timeout: Option<Duration>,
        transaction_deadline: Option<Instant>,
        shutdown: F,
    ) -> Result<AdmissionPermit, AdmissionError>
    where
        F: Future<Output = &'static str>,
    {
        if tier == BranchTier::Protected {
            return Ok(self.acquire_protected());
        }
        if holds_locks {
            return Ok(self.acquire_lock_bypass());
        }
        if let Some(permit) = self.try_acquire_standard_arc(branch_id) {
            return Ok(permit);
        }
        self.acquire_standard_queued(
            branch_id,
            interrupt,
            statement_timeout,
            transaction_deadline,
            shutdown,
        )
        .await
    }

    async fn acquire_standard_queued<F>(
        self: &Arc<Self>,
        branch_id: &Arc<str>,
        interrupt: &Interrupt,
        statement_timeout: Option<Duration>,
        transaction_deadline: Option<Instant>,
        shutdown: F,
    ) -> Result<AdmissionPermit, AdmissionError>
    where
        F: Future<Output = &'static str>,
    {
        #[derive(Clone, Copy)]
        enum WaitDeadlineKind {
            Statement,
            Transaction,
        }

        let deadline_err = |kind: WaitDeadlineKind| match kind {
            WaitDeadlineKind::Statement => AdmissionError::Sql(SqlError::Pg {
                code: "57014",
                message: "canceling statement due to statement timeout".into(),
            }),
            WaitDeadlineKind::Transaction => AdmissionError::Sql(transaction_timeout_error()),
        };

        interrupt.check().map_err(AdmissionError::Sql)?;

        let stmt_deadline = statement_timeout.and_then(|d| Instant::now().checked_add(d));
        let earliest = match (stmt_deadline, transaction_deadline) {
            (Some(s), Some(t)) => {
                if t <= s {
                    Some((t, WaitDeadlineKind::Transaction))
                } else {
                    Some((s, WaitDeadlineKind::Statement))
                }
            }
            (Some(s), None) => Some((s, WaitDeadlineKind::Statement)),
            (None, Some(t)) => Some((t, WaitDeadlineKind::Transaction)),
            (None, None) => None,
        };
        if let Some((at, kind)) = earliest
            && Instant::now() >= at
        {
            return Err(deadline_err(kind));
        }

        self.standard_throttled_total
            .fetch_add(1, Ordering::Relaxed);

        struct QueueGuard<'a>(&'a AtomicUsize);
        impl Drop for QueueGuard<'_> {
            fn drop(&mut self) {
                self.0.fetch_sub(1, Ordering::SeqCst);
            }
        }
        self.standard_queued.fetch_add(1, Ordering::SeqCst);
        let _queue_guard = QueueGuard(&self.standard_queued);

        let cancel_notify = Arc::new(Notify::new());
        let wake_notify = Arc::clone(&cancel_notify);
        let wait_guard = interrupt.begin_queued_wait(Arc::new(move || {
            wake_notify.notify_waiters();
        }));

        tokio::pin!(shutdown);
        let deadline_sleep = async {
            match earliest {
                Some((at, _)) => tokio::time::sleep_until(at.into()).await,
                None => std::future::pending().await,
            }
        };
        tokio::pin!(deadline_sleep);

        loop {
            let cancel_fut = cancel_notify.notified();
            tokio::pin!(cancel_fut);
            cancel_fut.as_mut().enable();

            interrupt.check().map_err(AdmissionError::Sql)?;
            if let Some((at, kind)) = earliest
                && Instant::now() >= at
            {
                return Err(deadline_err(kind));
            }

            // Register on `self.notify` BEFORE checking `state` and `protected_active` so no
            // concurrent `AdmissionPermit::drop` wakeup can be missed.
            let slot_fut = self.notify.notified();
            tokio::pin!(slot_fut);
            slot_fut.as_mut().enable();

            if let Some(permit) = self.try_acquire_standard_arc(branch_id) {
                if let Err(err) = wait_guard.finish() {
                    drop(permit);
                    return Err(AdmissionError::Sql(err));
                }
                return Ok(permit);
            }

            tokio::select! {
                biased;
                reason = &mut shutdown => return Err(AdmissionError::Revoked(reason)),
                () = &mut cancel_fut => {
                    interrupt.check().map_err(AdmissionError::Sql)?;
                }
                () = &mut deadline_sleep => {
                    if let Some((_, kind)) = earliest {
                        return Err(deadline_err(kind));
                    }
                }
                () = &mut slot_fut => {}
            }
        }
    }
}

enum PermitKind {
    Protected,
    LockBypass,
    Standard { branch_id: Arc<str> },
}

/// Panic-safe RAII permit returned by [`QueryAdmission::acquire`]. Releases the slot and wakes
/// queued waiters on drop.
pub struct AdmissionPermit {
    admission: Arc<QueryAdmission>,
    kind: PermitKind,
}

impl AdmissionPermit {
    /// Returns `true` if this permit belongs to a `BranchTier::Protected` query.
    #[inline]
    pub fn is_protected(&self) -> bool {
        matches!(self.kind, PermitKind::Protected)
    }
}

impl Drop for AdmissionPermit {
    fn drop(&mut self) {
        match &self.kind {
            PermitKind::Protected => {
                let prev = self
                    .admission
                    .protected_active
                    .fetch_sub(1, Ordering::SeqCst);
                if prev == 1 && self.admission.standard_queued.load(Ordering::SeqCst) > 0 {
                    self.admission.notify.notify_waiters();
                }
            }
            PermitKind::LockBypass => {}
            PermitKind::Standard { branch_id } => {
                {
                    let mut state = self
                        .admission
                        .state
                        .lock()
                        .unwrap_or_else(|e| e.into_inner());
                    state.standard_active = state.standard_active.saturating_sub(1);
                    self.admission
                        .standard_active
                        .store(state.standard_active, Ordering::Relaxed);
                    if let Some(count) = state.per_branch.get_mut(branch_id) {
                        if *count <= 1 {
                            state.per_branch.remove(branch_id);
                        } else {
                            *count -= 1;
                        }
                    }
                }
                if self.admission.standard_queued.load(Ordering::SeqCst) > 0 {
                    self.admission.notify.notify_waiters();
                }
            }
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[tokio::test]
    async fn protected_bypasses_and_collapses_then_restores_standard_burst_budget() {
        let admission = Arc::new(QueryAdmission::new(AdmissionConfig {
            max_active_queries_per_standard_branch: 4,
            standard_burst_slots: 4,
            standard_contended_slots: 1,
        }));
        let interrupt = Interrupt::default();

        // Idle: dev bursts up to burst_slots (4) without waiting.
        let p1 = admission.try_acquire_standard("dev").unwrap();
        let p2 = admission.try_acquire_standard("dev").unwrap();
        let p3 = admission.try_acquire_standard("dev").unwrap();
        let p4 = admission.try_acquire_standard("dev").unwrap();
        assert!(admission.try_acquire_standard("dev").is_none());
        assert_eq!(admission.stats().standard_active, 4);

        // Protected query enters immediately even while standard slots are full.
        let prot = admission
            .acquire(
                "main",
                BranchTier::Protected,
                false,
                &interrupt,
                None,
                None,
                std::future::pending(),
            )
            .await
            .unwrap();
        assert_eq!(admission.stats().protected_active, 1);

        // Drop 3 standard permits -> 1 still active == contended_slots(1), so a new standard
        // query must queue until protected finishes!
        drop((p2, p3, p4));
        assert_eq!(admission.stats().standard_active, 1);
        assert!(admission.try_acquire_standard("dev2").is_none());

        let adm2 = Arc::clone(&admission);
        let waiter = tokio::spawn(async move {
            let i = Interrupt::default();
            adm2.acquire(
                "dev2",
                BranchTier::Standard,
                false,
                &i,
                Some(Duration::from_secs(2)),
                None,
                std::future::pending(),
            )
            .await
        });

        // Wait until the waiter is queued.
        tokio::time::timeout(Duration::from_secs(1), async {
            while admission.stats().standard_queued == 0 {
                tokio::task::yield_now().await;
            }
        })
        .await
        .unwrap();
        assert_eq!(admission.stats().standard_throttled_total, 1);

        // Dropping the protected permit expands the budget back to 4 and wakes the queued waiter!
        drop(prot);
        let acquired = tokio::time::timeout(Duration::from_secs(1), waiter)
            .await
            .unwrap()
            .unwrap()
            .unwrap();
        assert_eq!(admission.stats().protected_active, 0);
        assert_eq!(admission.stats().standard_active, 2);
        assert_eq!(admission.stats().standard_queued, 0);

        drop((p1, acquired));
        assert_eq!(admission.stats().standard_active, 0);
    }

    #[tokio::test]
    async fn queued_waiter_wakes_immediately_on_cancel_timeout_and_shutdown_without_leaks() {
        let admission = Arc::new(QueryAdmission::new(AdmissionConfig {
            max_active_queries_per_standard_branch: 1,
            standard_burst_slots: 1,
            standard_contended_slots: 1,
        }));
        let holder = admission.try_acquire_standard("dev").unwrap();

        // 1. CancelKey / Interrupt::cancel wakes queued waiter with 57014.
        let interrupt = Arc::new(Interrupt::default());
        let adm = Arc::clone(&admission);
        let intr = Arc::clone(&interrupt);
        let cancel_task = tokio::spawn(async move {
            adm.acquire(
                "dev",
                BranchTier::Standard,
                false,
                &intr,
                None,
                None,
                std::future::pending(),
            )
            .await
        });
        tokio::time::timeout(Duration::from_secs(1), async {
            while admission.stats().standard_queued == 0 {
                tokio::task::yield_now().await;
            }
        })
        .await
        .unwrap();
        assert!(interrupt.cancel());
        let err = tokio::time::timeout(Duration::from_secs(1), cancel_task)
            .await
            .unwrap()
            .unwrap()
            .err()
            .expect("expected cancel error");
        match err {
            AdmissionError::Sql(e) => assert_eq!(e.sqlstate(), "57014"),
            other => panic!("unexpected error: {other:?}"),
        }
        assert_eq!(admission.stats().standard_queued, 0);

        // 2. statement_timeout wakes queued waiter with 57014.
        let i2 = Interrupt::default();
        let err = admission
            .acquire(
                "dev",
                BranchTier::Standard,
                false,
                &i2,
                Some(Duration::from_millis(40)),
                None,
                std::future::pending(),
            )
            .await
            .err()
            .unwrap();
        match err {
            AdmissionError::Sql(e) => assert_eq!(e.sqlstate(), "57014"),
            other => panic!("unexpected error: {other:?}"),
        }
        assert_eq!(admission.stats().standard_queued, 0);

        // 3. transaction_timeout wakes queued waiter with 25P04.
        let i3 = Interrupt::default();
        let err = admission
            .acquire(
                "dev",
                BranchTier::Standard,
                false,
                &i3,
                Some(Duration::from_secs(5)),
                Some(Instant::now() + Duration::from_millis(40)),
                std::future::pending(),
            )
            .await
            .err()
            .unwrap();
        match err {
            AdmissionError::Sql(e) => assert_eq!(e.sqlstate(), "25P04"),
            other => panic!("unexpected error: {other:?}"),
        }
        assert_eq!(admission.stats().standard_queued, 0);

        // 4. shutdown wakes queued waiter with Revoked (57P01).
        let (tx, mut rx) = tokio::sync::watch::channel(false);
        let adm = Arc::clone(&admission);
        let shutdown_task = tokio::spawn(async move {
            let i4 = Interrupt::default();
            adm.acquire(
                "dev",
                BranchTier::Standard,
                false,
                &i4,
                None,
                None,
                async move {
                    let _ = rx.changed().await;
                    "shutdown"
                },
            )
            .await
        });
        tokio::time::timeout(Duration::from_secs(1), async {
            while admission.stats().standard_queued == 0 {
                tokio::task::yield_now().await;
            }
        })
        .await
        .unwrap();
        tx.send(true).unwrap();
        let err = tokio::time::timeout(Duration::from_secs(1), shutdown_task)
            .await
            .unwrap()
            .unwrap()
            .err()
            .unwrap();
        assert!(matches!(err, AdmissionError::Revoked("shutdown")));
        assert_eq!(admission.stats().standard_queued, 0);

        // 5. Lock-holder bypasses saturated queue immediately.
        let i5 = Interrupt::default();
        let bypass = admission
            .acquire(
                "dev",
                BranchTier::Standard,
                true,
                &i5,
                None,
                None,
                std::future::pending(),
            )
            .await
            .unwrap();
        assert_eq!(admission.stats().lock_bypass_total, 1);
        drop(bypass);

        // Releasing holder returns standard_active to 0 with zero leaks.
        drop(holder);
        assert_eq!(admission.stats().standard_active, 0);
        assert_eq!(admission.stats().standard_queued, 0);
    }

    #[tokio::test]
    async fn zero_remaining_timeout_and_finish_cancel_are_never_swallowed() {
        let admission = Arc::new(QueryAdmission::new(AdmissionConfig {
            max_active_queries_per_standard_branch: 1,
            standard_burst_slots: 1,
            standard_contended_slots: 1,
        }));
        let holder = admission.try_acquire_standard("dev").unwrap();

        // Already-expired remaining statement timeout (`Some(Duration::ZERO)`) fails immediately.
        let i1 = Interrupt::default();
        let err = admission
            .acquire(
                "dev",
                BranchTier::Standard,
                false,
                &i1,
                Some(Duration::ZERO),
                None,
                std::future::pending(),
            )
            .await
            .err()
            .unwrap();
        match err {
            AdmissionError::Sql(e) => assert_eq!(e.sqlstate(), "57014"),
            other => panic!("unexpected error: {other:?}"),
        }

        // `QueuedWaitGuard::finish` reports a cancel that arrived while `running` was still true
        // and leaves the interrupt clean for the next statement.
        let i2 = Interrupt::default();
        let guard = i2.begin_queued_wait(Arc::new(|| {}));
        assert!(i2.cancel());
        let err = guard.finish().unwrap_err();
        assert_eq!(err.sqlstate(), "57014");
        assert!(!i2.cancel(), "interrupt must be idle after finish()");
        assert!(i2.check().is_ok());

        drop(holder);
    }
}
