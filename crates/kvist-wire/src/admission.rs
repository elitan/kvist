//! Asynchronous priority query admission for multi-tenant noisy-neighbor isolation.
//!
//! Gates low-priority (`BranchTier::Standard`) queries **asynchronously before** entering
//! `tokio::task::block_in_place` so queued queries hold zero Tokio blocking threads and zero
//! storage/row/table locks.
//!
//! Key properties:
//! - **Low-overhead protected hot path:** `BranchTier::Protected` queries (e.g. `main`) never
//!   queue, clone an `Arc`, or acquire a mutex — they increment a cache-line-isolated atomic
//!   counter on entry and decrement it on drop.
//! - **Fair per-branch FIFO with branch round-robin:** Each `Standard` branch has its own FIFO
//!   waiter queue, and freed slots visit queued branches in turn so a branch at its per-branch cap
//!   never blocks other branches. Newcomers do not pass waiting queries.
//! - **Direct 1-for-1 slot handoff (no broadcast):** Releasing a slot directly transfers an
//!   `AdmissionPermit` to the next eligible waiter over a `oneshot` channel. If that waiter is
//!   cancelled, times out, or drops its future before or after `send`, dropping the `AdmissionPermit`
//!   automatically passes the slot to the next eligible waiter.
//! - **Work-conserving burst & dynamic prod protection:** When `protected_active == 0`, `Standard`
//!   branches burst up to `standard_burst_slots` (default: host CPU count) globally, bounded per
//!   branch by `max_active_queries_per_standard_branch` (default: `4`). While `protected_active > 0`,
//!   the global `Standard` budget collapses to `standard_contended_slots` (default: `(cores / 4).max(1)`).
//! - **CockroachDB-style lock-holder bypass:** Any session already holding locks or staged writes
//!   in an open transaction bypasses queuing immediately so it finishes and releases locks with
//!   zero priority inversion.

use std::collections::{HashMap, VecDeque};
use std::future::Future;
use std::sync::atomic::{AtomicBool, AtomicU64, AtomicUsize, Ordering, fence};
use std::sync::{Arc, Mutex, OnceLock};
use std::time::{Duration, Instant};

use kvist_sql::{BranchTier, Interrupt, SqlError, transaction_timeout_error};
use tokio::sync::{Notify, oneshot};

/// Default maximum concurrent queries allowed per `BranchTier::Standard` branch when admission is
/// enabled.
pub const DEFAULT_MAX_ACTIVE_QUERIES_PER_STANDARD_BRANCH: usize = 4;

/// Default time `BranchTier::Protected` must remain continuously idle before queued `Standard`
/// branches expand from `standard_contended_slots` back to `standard_burst_slots`. Prevents
/// 1–2 client protected workloads from leaking full burst scans during brief inter-query gaps.
pub const DEFAULT_PROTECTED_IDLE_HOLDOFF: Duration = Duration::from_millis(3);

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

#[repr(align(64))]
struct CachePadded<T>(T);

struct ProtectedSlot {
    active: Arc<AtomicUsize>,
    /// Bumped on Protected `1 -> 0` exits while Standard waiters are queued so the single holdoff
    /// timer detects continued Protected traffic without acquiring `state`.
    activity_gen: AtomicU64,
}

struct QueuedSlot {
    queued: AtomicUsize,
    /// True while the single Protected-idle holdoff timer keeps the Standard budget at
    /// `standard_contended_slots`.
    holdoff_active: AtomicBool,
}

struct Waiter {
    id: u64,
    tx: oneshot::Sender<AdmissionPermit>,
}

#[derive(Default)]
struct StandardState {
    standard_active: usize,
    queued_count: usize,
    per_branch: HashMap<Arc<str>, usize>,
    /// Per-branch FIFO queues of waiting Standard queries.
    queues: HashMap<Arc<str>, VecDeque<Waiter>>,
    /// Round-robin ring of branches that have at least one queued waiter.
    /// Invariant: a branch appears at most once, and iff `queues.get(b)` is non-empty.
    branch_order: VecDeque<Arc<str>>,
    next_waiter_id: u64,
    /// Ensures at most one background holdoff timer task runs at a time.
    holdoff_timer_running: bool,
}

enum Grants {
    Empty,
    One(oneshot::Sender<AdmissionPermit>, AdmissionPermit),
    Many(Vec<(oneshot::Sender<AdmissionPermit>, AdmissionPermit)>),
}

impl Grants {
    fn push(&mut self, tx: oneshot::Sender<AdmissionPermit>, permit: AdmissionPermit) {
        match std::mem::replace(self, Self::Empty) {
            Self::Empty => *self = Self::One(tx, permit),
            Self::One(tx0, p0) => *self = Self::Many(vec![(tx0, p0), (tx, permit)]),
            Self::Many(mut v) => {
                v.push((tx, permit));
                *self = Self::Many(v);
            }
        }
    }

    fn dispatch(self) {
        match self {
            Self::Empty => {}
            Self::One(tx, permit) => {
                // If the receiver closed between `is_closed()` and `send()`, dropping the returned
                // `AdmissionPermit` outside the mutex re-acquires `state` and hands the slot on.
                if let Err(permit) = tx.send(permit) {
                    drop(permit);
                }
            }
            Self::Many(list) => {
                for (tx, permit) in list {
                    if let Err(permit) = tx.send(permit) {
                        drop(permit);
                    }
                }
            }
        }
    }
}

/// Shared async priority admission scheduler across branches of a server or project.
pub struct QueryAdmission {
    config: AdmissionConfig,
    protected_idle_holdoff: Duration,
    /// Isolated cache line so Protected increments never false-share with Standard state.
    protected: CachePadded<ProtectedSlot>,
    /// Isolated cache line so Protected's drop check (`queued == 0`) stays in L1.
    queued: CachePadded<QueuedSlot>,
    standard_active: AtomicUsize,
    standard_throttled_total: AtomicU64,
    lock_bypass_total: AtomicU64,
    state: Mutex<StandardState>,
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
            protected_idle_holdoff: DEFAULT_PROTECTED_IDLE_HOLDOFF,
            protected: CachePadded(ProtectedSlot {
                active: Arc::new(AtomicUsize::new(0)),
                activity_gen: AtomicU64::new(0),
            }),
            queued: CachePadded(QueuedSlot {
                queued: AtomicUsize::new(0),
                holdoff_active: AtomicBool::new(false),
            }),
            standard_active: AtomicUsize::new(0),
            standard_throttled_total: AtomicU64::new(0),
            lock_bypass_total: AtomicU64::new(0),
            state: Mutex::new(StandardState::default()),
        }
    }

    /// Override how long `BranchTier::Protected` must stay idle before queued `Standard` queries
    /// expand from `standard_contended_slots` back to `standard_burst_slots`.
    pub fn with_protected_idle_holdoff(mut self, holdoff: Duration) -> Self {
        self.protected_idle_holdoff = holdoff;
        self
    }

    pub fn config(&self) -> AdmissionConfig {
        self.config
    }

    /// Shared atomic counter of currently executing `BranchTier::Protected` queries. Pass to
    /// [`Interrupt::set_protected_active_counter`] so `Standard` scans yield parallel threads
    /// whenever a protected branch is active.
    pub fn protected_active_counter(&self) -> Arc<AtomicUsize> {
        Arc::clone(&self.protected.0.active)
    }

    /// Lightweight lock-free snapshot of admission counters.
    pub fn stats(&self) -> AdmissionStats {
        AdmissionStats {
            protected_active: self.protected.0.active.load(Ordering::Relaxed),
            standard_active: self.standard_active.load(Ordering::Relaxed),
            standard_queued: self.queued.0.queued.load(Ordering::Relaxed),
            standard_throttled_total: self.standard_throttled_total.load(Ordering::Relaxed),
            lock_bypass_total: self.lock_bypass_total.load(Ordering::Relaxed),
        }
    }

    /// O(1) lock-free admission for `BranchTier::Protected` queries (never waits).
    #[inline]
    pub fn acquire_protected(self: &Arc<Self>) -> AdmissionPermit {
        self.enter_protected();
        AdmissionPermit {
            admission: Arc::clone(self),
            kind: PermitKind::Protected,
        }
    }

    /// Zero-`Arc`-clone borrowed admission for `BranchTier::Protected` queries on the wire hot path.
    #[inline]
    pub(crate) fn acquire_protected_fast<'a>(self: &'a Arc<Self>) -> FastPermit<'a> {
        self.enter_protected();
        FastPermit::Protected(self)
    }

    #[inline]
    fn enter_protected(&self) {
        // Entry only raises `protected.active` and never reads `queued`. A Standard query racing
        // on the 0 -> 1 edge may observe 0 and take one burst slot, which is equivalent to
        // entering immediately before this Protected query; no wake-up can be lost.
        self.protected.0.active.fetch_add(1, Ordering::Relaxed);
    }

    #[inline]
    fn exit_protected(self: &Arc<Self>) {
        // Release pairs with any subsequent Acquire/SeqCst observation; only the 1 -> 0 transition
        // can raise the global Standard budget from `contended` back to `burst`.
        let prev = self.protected.0.active.fetch_sub(1, Ordering::Release);
        if prev == 1 {
            // Dekker Store-Load barrier paired with `fence(SeqCst)` in `acquire_standard_queued`
            // between updating `queued` and re-reading `protected.active`. Because both `SeqCst`
            // fences sit in the single total `SeqCst` order:
            //   (a) if this fence precedes the waiter's fence, the waiter sees `active == 0`
            //       and claims capacity immediately;
            //   (b) if the waiter's fence precedes this fence, we see `queued > 0` below and
            //       either extend/arm the holdoff timer or wake immediately when holdoff is zero.
            fence(Ordering::SeqCst);
            if self.queued.0.queued.load(Ordering::Relaxed) > 0 {
                self.on_protected_idle();
            }
        }
    }

    /// Cold path reached only when Protected transitions `1 -> 0` while Standard queries are queued.
    /// Keeps `main` lock-free once the single holdoff timer is already armed.
    #[cold]
    fn on_protected_idle(self: &Arc<Self>) {
        if self.protected_idle_holdoff.is_zero() {
            self.wake_eligible();
            return;
        }
        // Dekker pair with the holdoff timer's disarm path: bump `activity_gen` before checking
        // `holdoff_active` so the timer either sees our new generation and keeps the holdoff armed,
        // or we observe `holdoff_active == false` and re-arm below.
        self.protected
            .0
            .activity_gen
            .fetch_add(1, Ordering::Relaxed);
        fence(Ordering::SeqCst);
        if self.queued.0.holdoff_active.load(Ordering::Relaxed) {
            return;
        }
        let grants = {
            let mut state = self.state.lock().unwrap_or_else(|e| e.into_inner());
            if state.branch_order.is_empty() {
                Grants::Empty
            } else {
                self.arm_burst_holdoff_locked(&mut state);
                let budget = self.effective_standard_budget();
                self.grant_eligible_locked(&mut state, budget)
            }
        };
        grants.dispatch();
    }

    fn arm_burst_holdoff_locked(self: &Arc<Self>, state: &mut StandardState) {
        if self.protected_idle_holdoff.is_zero() {
            return;
        }
        self.queued.0.holdoff_active.store(true, Ordering::Release);
        if state.holdoff_timer_running {
            return;
        }
        let Ok(handle) = tokio::runtime::Handle::try_current() else {
            // No Tokio runtime (sync test): do not leave holdoff stuck armed.
            self.queued.0.holdoff_active.store(false, Ordering::Release);
            return;
        };
        state.holdoff_timer_running = true;
        let weak = Arc::downgrade(self);
        let holdoff = self.protected_idle_holdoff;
        handle.spawn(async move {
            let mut seen_gen = weak.upgrade().map_or(0, |adm| {
                adm.protected.0.activity_gen.load(Ordering::Acquire)
            });
            loop {
                tokio::time::sleep(holdoff).await;
                let Some(adm) = weak.upgrade() else {
                    return;
                };
                let active = adm.protected.0.active.load(Ordering::Acquire);
                let cur_gen = adm.protected.0.activity_gen.load(Ordering::Acquire);
                if active > 0 || cur_gen != seen_gen {
                    seen_gen = cur_gen;
                    if adm.queued.0.queued.load(Ordering::Relaxed) > 0 || active > 0 {
                        continue;
                    }
                }
                let grants = {
                    let mut st = adm.state.lock().unwrap_or_else(|e| e.into_inner());
                    // Dekker barrier paired with `on_protected_idle`: clear `holdoff_active`
                    // before checking `active`/`activity_gen` so either we observe concurrent
                    // Protected activity and re-arm, or Protected observes `false` and re-arms.
                    adm.queued.0.holdoff_active.store(false, Ordering::Relaxed);
                    fence(Ordering::SeqCst);
                    let active2 = adm.protected.0.active.load(Ordering::Relaxed);
                    let gen2 = adm.protected.0.activity_gen.load(Ordering::Relaxed);
                    if (active2 > 0 || gen2 != seen_gen) && !st.branch_order.is_empty() {
                        adm.queued.0.holdoff_active.store(true, Ordering::Release);
                        seen_gen = gen2;
                        continue;
                    }
                    st.holdoff_timer_running = false;
                    let budget = adm.effective_standard_budget();
                    adm.grant_eligible_locked(&mut st, budget)
                };
                grants.dispatch();
                return;
            }
        });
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

    /// Zero-`Arc`-clone borrowed lock-holder bypass on the wire hot path.
    #[inline]
    pub(crate) fn acquire_lock_bypass_fast(&self) -> FastPermit<'static> {
        self.lock_bypass_total.fetch_add(1, Ordering::Relaxed);
        FastPermit::LockBypass
    }

    #[inline]
    fn effective_standard_budget(&self) -> usize {
        if self.protected.0.active.load(Ordering::Relaxed) > 0
            || self.queued.0.holdoff_active.load(Ordering::Acquire)
        {
            self.config.standard_contended_slots
        } else {
            self.config.standard_burst_slots
        }
    }

    /// Pop and grant one eligible queued waiter in branch round-robin order.
    fn grant_one_locked(
        self: &Arc<Self>,
        state: &mut StandardState,
        budget: usize,
    ) -> Option<(oneshot::Sender<AdmissionPermit>, AdmissionPermit)> {
        if state.standard_active >= budget {
            return None;
        }
        let branches_to_try = state.branch_order.len();
        for _ in 0..branches_to_try {
            let branch = state.branch_order.pop_front()?;
            let Some(q) = state.queues.get_mut(&branch) else {
                continue;
            };
            while q.front().is_some_and(|w| w.tx.is_closed()) {
                q.pop_front();
                state.queued_count -= 1;
                self.queued
                    .0
                    .queued
                    .store(state.queued_count, Ordering::Relaxed);
            }
            if q.is_empty() {
                state.queues.remove(&branch);
                continue;
            }
            let branch_active = state.per_branch.get(&branch).copied().unwrap_or(0);
            if branch_active >= self.config.max_active_queries_per_standard_branch {
                state.branch_order.push_back(branch);
                continue;
            }
            let waiter = q.pop_front().unwrap();
            state.queued_count -= 1;
            self.queued
                .0
                .queued
                .store(state.queued_count, Ordering::Relaxed);
            if q.is_empty() {
                state.queues.remove(&branch);
            } else {
                state.branch_order.push_back(Arc::clone(&branch));
            }
            if let Some(count) = state.per_branch.get_mut(&branch) {
                *count += 1;
            } else {
                state.per_branch.insert(Arc::clone(&branch), 1);
            }
            state.standard_active += 1;
            self.standard_active
                .store(state.standard_active, Ordering::Relaxed);
            let permit = AdmissionPermit {
                admission: Arc::clone(self),
                kind: PermitKind::Standard { branch_id: branch },
            };
            return Some((waiter.tx, permit));
        }
        None
    }

    /// Grant as many eligible queued waiters as fit under `budget`.
    fn grant_eligible_locked(self: &Arc<Self>, state: &mut StandardState, budget: usize) -> Grants {
        let mut grants = Grants::Empty;
        while let Some((tx, permit)) = self.grant_one_locked(state, budget) {
            grants.push(tx, permit);
        }
        grants
    }

    fn wake_eligible(self: &Arc<Self>) {
        let grants = {
            let mut state = self.state.lock().unwrap_or_else(|e| e.into_inner());
            let budget = self.effective_standard_budget();
            self.grant_eligible_locked(&mut state, budget)
        };
        grants.dispatch();
    }

    /// Try to acquire a Standard slot without waiting, never barging ahead of queued waiters.
    fn try_acquire_standard_locked(
        self: &Arc<Self>,
        state: &mut StandardState,
        branch_id: &Arc<str>,
    ) -> (bool, Grants) {
        let budget = self.effective_standard_budget();
        let mut grants = Grants::Empty;
        // If budget opened (e.g. Protected just went idle), serve earlier waiters first.
        if !state.branch_order.is_empty() && state.standard_active < budget {
            grants = self.grant_eligible_locked(state, budget);
        }
        if state.standard_active >= budget {
            return (false, grants);
        }
        // Newcomers must not pass queued waiters on the same branch.
        if let Some(q) = state.queues.get_mut(branch_id) {
            while q.front().is_some_and(|w| w.tx.is_closed()) {
                q.pop_front();
                state.queued_count -= 1;
                self.queued
                    .0
                    .queued
                    .store(state.queued_count, Ordering::Relaxed);
            }
            if !q.is_empty() {
                return (false, grants);
            }
            state.queues.remove(branch_id);
            state.branch_order.retain(|b| b != branch_id);
        }
        let branch_active = state.per_branch.get(branch_id).copied().unwrap_or(0);
        if branch_active >= self.config.max_active_queries_per_standard_branch {
            return (false, grants);
        }
        if let Some(count) = state.per_branch.get_mut(branch_id) {
            *count += 1;
        } else {
            state.per_branch.insert(Arc::clone(branch_id), 1);
        }
        state.standard_active += 1;
        self.standard_active
            .store(state.standard_active, Ordering::Relaxed);
        (true, grants)
    }

    /// Non-blocking attempt to acquire a `BranchTier::Standard` execution slot.
    pub fn try_acquire_standard(self: &Arc<Self>, branch_id: &str) -> Option<AdmissionPermit> {
        let key: Arc<str> = Arc::from(branch_id);
        self.try_acquire_standard_arc(&key)
    }

    /// Non-blocking attempt to acquire an owned `BranchTier::Standard` slot.
    pub(crate) fn try_acquire_standard_arc(
        self: &Arc<Self>,
        branch_id: &Arc<str>,
    ) -> Option<AdmissionPermit> {
        let (acquired, grants) = {
            let mut state = self.state.lock().unwrap_or_else(|e| e.into_inner());
            self.try_acquire_standard_locked(&mut state, branch_id)
        };
        grants.dispatch();
        acquired.then(|| AdmissionPermit {
            admission: Arc::clone(self),
            kind: PermitKind::Standard {
                branch_id: Arc::clone(branch_id),
            },
        })
    }

    /// Zero-`Arc`-clone borrowed Standard fast-path acquisition when a slot is immediately free.
    #[inline]
    pub(crate) fn try_acquire_standard_fast<'a>(
        self: &'a Arc<Self>,
        branch_id: &'a Arc<str>,
    ) -> Option<FastPermit<'a>> {
        let (acquired, grants) = {
            let mut state = self.state.lock().unwrap_or_else(|e| e.into_inner());
            self.try_acquire_standard_locked(&mut state, branch_id)
        };
        grants.dispatch();
        acquired.then(|| FastPermit::Standard(self, branch_id))
    }

    fn release_standard(self: &Arc<Self>, branch_id: &str) {
        let grants = {
            let mut state = self.state.lock().unwrap_or_else(|e| e.into_inner());
            state.standard_active = state.standard_active.saturating_sub(1);
            self.standard_active
                .store(state.standard_active, Ordering::Relaxed);
            if let Some(count) = state.per_branch.get_mut(branch_id) {
                if *count <= 1 {
                    state.per_branch.remove(branch_id);
                } else {
                    *count -= 1;
                }
            }
            if state.branch_order.is_empty() {
                Grants::Empty
            } else {
                if self.protected.0.active.load(Ordering::Relaxed) > 0 {
                    self.arm_burst_holdoff_locked(&mut state);
                }
                let budget = self.effective_standard_budget();
                self.grant_eligible_locked(&mut state, budget)
            }
        };
        grants.dispatch();
    }

    /// Acquire an execution permit asynchronously before entering `tokio::task::block_in_place`.
    ///
    /// - `BranchTier::Protected` returns immediately in O(1) without touching a mutex.
    /// - `holds_locks == true` bypasses standard queuing immediately (zero priority inversion).
    /// - `BranchTier::Standard` waits asynchronously in strict per-branch FIFO order (with
    ///   round-robin across branches) until both its per-branch cap and the global standard budget
    ///   have capacity, respecting `statement_timeout`, `transaction_timeout` (`25P04`),
    ///   `CancelKey` (`57014`), `Interrupt::terminate` (`57P01`), and `shutdown` (`57P01`).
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
        let key: Arc<str> = Arc::from(branch_id);
        if let Some(permit) = self.try_acquire_standard_arc(&key) {
            return Ok(permit);
        }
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
    pub(crate) async fn acquire_standard_queued<F>(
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

        let cancel_notify = Arc::new(Notify::new());
        let wake_notify = Arc::clone(&cancel_notify);
        let wait_guard = interrupt.begin_queued_wait(Arc::new(move || {
            wake_notify.notify_waiters();
        }));

        // Re-check interrupt after registering the cancel callback so a cancel racing with
        // registration is never missed.
        if let Err(err) = interrupt.check() {
            return Err(AdmissionError::Sql(err));
        }

        let (tx, mut rx) = oneshot::channel::<AdmissionPermit>();
        let (waiter_id, immediate, grants) = {
            let mut state = self.state.lock().unwrap_or_else(|e| e.into_inner());
            let (acquired, mut grants) = self.try_acquire_standard_locked(&mut state, branch_id);
            if acquired {
                (0u64, true, grants)
            } else {
                let id = state.next_waiter_id;
                state.next_waiter_id = state.next_waiter_id.wrapping_add(1);
                let q = state.queues.entry(Arc::clone(branch_id)).or_default();
                let was_empty = q.is_empty();
                q.push_back(Waiter { id, tx });
                if was_empty {
                    state.branch_order.push_back(Arc::clone(branch_id));
                }
                state.queued_count += 1;
                self.queued
                    .0
                    .queued
                    .store(state.queued_count, Ordering::Relaxed);
                self.standard_throttled_total
                    .fetch_add(1, Ordering::Relaxed);
                // Dekker barrier paired with `exit_protected`: ensures either Protected sees
                // `queued > 0` or we observe `protected.active == 0` below.
                fence(Ordering::SeqCst);
                if self.protected.0.active.load(Ordering::Relaxed) > 0 {
                    self.arm_burst_holdoff_locked(&mut state);
                }
                let budget = self.effective_standard_budget();
                if state.standard_active < budget {
                    let extra = self.grant_eligible_locked(&mut state, budget);
                    match extra {
                        Grants::Empty => {}
                        Grants::One(t, p) => grants.push(t, p),
                        Grants::Many(v) => {
                            for (t, p) in v {
                                grants.push(t, p);
                            }
                        }
                    }
                }
                (id, false, grants)
            }
        };
        grants.dispatch();

        if immediate {
            let permit = AdmissionPermit {
                admission: Arc::clone(self),
                kind: PermitKind::Standard {
                    branch_id: Arc::clone(branch_id),
                },
            };
            if let Err(err) = wait_guard.finish() {
                drop(permit);
                return Err(AdmissionError::Sql(err));
            }
            return Ok(permit);
        }

        struct QueueGuard<'a> {
            admission: &'a Arc<QueryAdmission>,
            branch_id: &'a Arc<str>,
            waiter_id: u64,
            received: bool,
        }
        impl Drop for QueueGuard<'_> {
            fn drop(&mut self) {
                if !self.received {
                    let mut state = self
                        .admission
                        .state
                        .lock()
                        .unwrap_or_else(|e| e.into_inner());
                    if let Some((removed, empty)) = state.queues.get_mut(self.branch_id).map(|q| {
                        let before = q.len();
                        q.retain(|w| w.id != self.waiter_id);
                        (before - q.len(), q.is_empty())
                    }) {
                        if removed > 0 {
                            state.queued_count -= removed;
                            self.admission
                                .queued
                                .0
                                .queued
                                .store(state.queued_count, Ordering::Relaxed);
                        }
                        if empty {
                            state.queues.remove(self.branch_id);
                            state.branch_order.retain(|b| b != self.branch_id);
                        }
                    }
                }
            }
        }
        let mut queue_guard = QueueGuard {
            admission: self,
            branch_id,
            waiter_id,
            received: false,
        };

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
                res = &mut rx => {
                    queue_guard.received = true;
                    let permit = res.expect("admission waiter sender closed while waiting");
                    if let Err(err) = wait_guard.finish() {
                        drop(permit);
                        return Err(AdmissionError::Sql(err));
                    }
                    return Ok(permit);
                }
            }
        }
    }
}

enum PermitKind {
    Protected,
    LockBypass,
    Standard { branch_id: Arc<str> },
}

/// Panic-safe RAII permit returned by [`QueryAdmission::acquire`]. Releases the slot and wakes the
/// next eligible waiter on drop.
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
            PermitKind::Protected => self.admission.exit_protected(),
            PermitKind::LockBypass => {}
            PermitKind::Standard { branch_id } => self.admission.release_standard(branch_id),
        }
    }
}

/// Zero-`Arc`-clone permit used inside `kvist-wire` for fast uncontended paths (`Protected`,
/// `LockBypass`, uncontended `Standard`), wrapping an owned [`AdmissionPermit`] only when a
/// `Standard` query had to wait in the queue.
pub(crate) enum FastPermit<'a> {
    Protected(&'a Arc<QueryAdmission>),
    LockBypass,
    Standard(&'a Arc<QueryAdmission>, &'a Arc<str>),
    Owned(AdmissionPermit),
}

impl FastPermit<'_> {
    #[inline]
    pub fn is_protected(&self) -> bool {
        match self {
            Self::Protected(_) => true,
            Self::Owned(p) => p.is_protected(),
            Self::LockBypass | Self::Standard(_, _) => false,
        }
    }
}

impl Drop for FastPermit<'_> {
    #[inline]
    fn drop(&mut self) {
        match self {
            Self::Protected(adm) => adm.exit_protected(),
            Self::LockBypass => {}
            Self::Standard(adm, branch_id) => adm.release_standard(branch_id),
            Self::Owned(_) => {}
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

    #[tokio::test]
    async fn fifo_within_branch_and_no_barging() {
        let admission = Arc::new(QueryAdmission::new(AdmissionConfig {
            max_active_queries_per_standard_branch: 1,
            standard_burst_slots: 2,
            standard_contended_slots: 1,
        }));
        let holder = admission.try_acquire_standard("dev").unwrap();
        let order = Arc::new(Mutex::new(Vec::new()));

        let mut tasks = Vec::new();
        for idx in 0..8usize {
            let adm = Arc::clone(&admission);
            let ord = Arc::clone(&order);
            let task = tokio::spawn(async move {
                let i = Interrupt::default();
                let permit = adm
                    .acquire(
                        "dev",
                        BranchTier::Standard,
                        false,
                        &i,
                        Some(Duration::from_secs(2)),
                        None,
                        std::future::pending(),
                    )
                    .await
                    .unwrap();
                ord.lock().unwrap().push(idx);
                drop(permit);
            });
            // Ensure strict enqueue ordering 0..8.
            tokio::time::timeout(Duration::from_secs(1), async {
                while admission.stats().standard_queued < idx + 1 {
                    tokio::task::yield_now().await;
                }
            })
            .await
            .unwrap();
            tasks.push(task);
        }

        // A newcomer must not barge ahead of queued waiters even though global burst = 2.
        assert!(admission.try_acquire_standard("dev").is_none());

        drop(holder);
        for task in tasks {
            tokio::time::timeout(Duration::from_secs(1), task)
                .await
                .unwrap()
                .unwrap();
        }
        assert_eq!(*order.lock().unwrap(), (0..8).collect::<Vec<_>>());
        assert_eq!(admission.stats().standard_active, 0);
        assert_eq!(admission.stats().standard_queued, 0);
    }

    #[tokio::test]
    async fn round_robin_across_branches_and_capped_branch_never_blocks_others() {
        // Global burst = 2, per-branch cap = 1.
        let admission = Arc::new(QueryAdmission::new(AdmissionConfig {
            max_active_queries_per_standard_branch: 1,
            standard_burst_slots: 2,
            standard_contended_slots: 1,
        }));
        let hold_a = admission.try_acquire_standard("a").unwrap();
        let hold_b = admission.try_acquire_standard("b").unwrap();

        // Queue 3 waiters on branch A (at its cap 1) BEFORE branch C arrives.
        let mut a_tasks = Vec::new();
        for _ in 0..3 {
            let adm = Arc::clone(&admission);
            a_tasks.push(tokio::spawn(async move {
                let i = Interrupt::default();
                adm.acquire(
                    "a",
                    BranchTier::Standard,
                    false,
                    &i,
                    Some(Duration::from_secs(2)),
                    None,
                    std::future::pending(),
                )
                .await
                .unwrap()
            }));
        }
        tokio::time::timeout(Duration::from_secs(1), async {
            while admission.stats().standard_queued < 3 {
                tokio::task::yield_now().await;
            }
        })
        .await
        .unwrap();

        // Queue 1 waiter on branch C (0 active < cap 1).
        let adm_c = Arc::clone(&admission);
        let c_task = tokio::spawn(async move {
            let i = Interrupt::default();
            adm_c
                .acquire(
                    "c",
                    BranchTier::Standard,
                    false,
                    &i,
                    Some(Duration::from_secs(2)),
                    None,
                    std::future::pending(),
                )
                .await
                .unwrap()
        });
        tokio::time::timeout(Duration::from_secs(1), async {
            while admission.stats().standard_queued < 4 {
                tokio::task::yield_now().await;
            }
        })
        .await
        .unwrap();

        // Release B's slot while A is STILL holding its cap-1 slot: C must wake immediately!
        drop(hold_b);
        let c_permit = tokio::time::timeout(Duration::from_secs(1), c_task)
            .await
            .unwrap()
            .unwrap();
        assert_eq!(admission.stats().standard_active, 2);

        drop((hold_a, c_permit));
        for t in a_tasks {
            let p = tokio::time::timeout(Duration::from_secs(1), t)
                .await
                .unwrap()
                .unwrap();
            drop(p);
        }
        assert_eq!(admission.stats().standard_active, 0);
        assert_eq!(admission.stats().standard_queued, 0);
    }

    #[tokio::test]
    async fn protected_idle_wakes_all_newly_fitting_waiters_and_cancelled_handoff_passes_slot() {
        let admission = Arc::new(QueryAdmission::new(AdmissionConfig {
            max_active_queries_per_standard_branch: 2,
            standard_burst_slots: 4,
            standard_contended_slots: 1,
        }));
        let prot = admission.acquire_protected();
        let hold = admission.try_acquire_standard("b0").unwrap();

        // Queue 4 waiters across b1, b2, b3, b4 while main holds standard budget to 1.
        // Cancel waiter 0 right before releasing `prot` so slot handoff must skip / pass on to all
        // 3 remaining waiters (raising standard_active from 1 -> 4).
        let intr0 = Arc::new(Interrupt::default());
        let mut waiters = Vec::new();
        for idx in 0..4usize {
            let adm = Arc::clone(&admission);
            let intr = if idx == 0 {
                Arc::clone(&intr0)
            } else {
                Arc::new(Interrupt::default())
            };
            let branch = format!("b{}", idx + 1);
            waiters.push(tokio::spawn(async move {
                adm.acquire(
                    &branch,
                    BranchTier::Standard,
                    false,
                    &intr,
                    Some(Duration::from_secs(2)),
                    None,
                    std::future::pending(),
                )
                .await
            }));
        }
        tokio::time::timeout(Duration::from_secs(1), async {
            while admission.stats().standard_queued < 4 {
                tokio::task::yield_now().await;
            }
        })
        .await
        .unwrap();

        // Cancel waiter 0 and immediately release protected permit in the same turn.
        assert!(intr0.cancel());
        drop(prot);

        let r0 = tokio::time::timeout(Duration::from_secs(1), waiters.remove(0))
            .await
            .unwrap()
            .unwrap();
        assert!(r0.is_err(), "cancelled waiter must fail");

        let mut held = vec![hold];
        for w in waiters {
            let p = tokio::time::timeout(Duration::from_secs(1), w)
                .await
                .unwrap()
                .unwrap()
                .unwrap();
            held.push(p);
        }
        assert_eq!(admission.stats().standard_active, 4);
        drop(held);
        assert_eq!(admission.stats().standard_active, 0);
        assert_eq!(admission.stats().standard_queued, 0);
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 4)]
    async fn randomized_model_never_loses_wakeup_or_violates_caps() {
        let cfg = AdmissionConfig {
            max_active_queries_per_standard_branch: 2,
            standard_burst_slots: 4,
            standard_contended_slots: 1,
        };
        let admission = Arc::new(QueryAdmission::new(cfg));
        let branches = ["b0", "b1", "b2", "b3"];

        // Background protected traffic toggling busy/idle while standard waiters queue & cancel.
        let stop_prot = Arc::new(std::sync::atomic::AtomicBool::new(false));
        let adm_p = Arc::clone(&admission);
        let stop_p = Arc::clone(&stop_prot);
        let prot_task = tokio::spawn(async move {
            let mut rng = 0x1234_5678_9abc_def0u64;
            while !stop_p.load(Ordering::Relaxed) {
                rng = rng.wrapping_mul(6364136223846793005).wrapping_add(1);
                let p = adm_p.acquire_protected();
                let us = (rng % 400) + 50;
                tokio::time::sleep(Duration::from_micros(us)).await;
                drop(p);
                let gap = (rng >> 16) % 300;
                tokio::time::sleep(Duration::from_micros(gap)).await;
            }
        });

        let mut handles = Vec::new();
        for wid in 0..32u64 {
            let adm = Arc::clone(&admission);
            handles.push(tokio::spawn(async move {
                let mut rng = wid
                    .wrapping_mul(6364136223846793005)
                    .wrapping_add(1442695040888963407);
                for _ in 0..25 {
                    rng = rng.wrapping_mul(6364136223846793005).wrapping_add(1);
                    let branch = branches[(rng as usize) % branches.len()];
                    let action = (rng >> 8) % 10;
                    let intr = Arc::new(Interrupt::default());
                    let timeout = if action == 0 {
                        Some(Duration::from_micros((rng % 300) + 10))
                    } else {
                        Some(Duration::from_secs(5))
                    };
                    let (sh_tx, mut sh_rx) = tokio::sync::watch::channel(false);

                    // Occasionally cancel or trigger shutdown concurrently with slot handoff.
                    if action == 1 {
                        let i2 = Arc::clone(&intr);
                        let delay = Duration::from_micros((rng >> 16) % 400);
                        tokio::spawn(async move {
                            tokio::time::sleep(delay).await;
                            let _ = i2.cancel();
                        });
                    } else if action == 2 {
                        let delay = Duration::from_micros((rng >> 16) % 400);
                        tokio::spawn(async move {
                            tokio::time::sleep(delay).await;
                            let _ = sh_tx.send(true);
                        });
                    }

                    let res = if action == 3 {
                        // Drop future mid-wait on a short timeout wrapper.
                        match tokio::time::timeout(
                            Duration::from_micros((rng % 200) + 10),
                            adm.acquire(
                                branch,
                                BranchTier::Standard,
                                false,
                                &intr,
                                timeout,
                                None,
                                std::future::pending(),
                            ),
                        )
                        .await
                        {
                            Ok(r) => r,
                            Err(_) => continue,
                        }
                    } else {
                        adm.acquire(
                            branch,
                            BranchTier::Standard,
                            false,
                            &intr,
                            timeout,
                            None,
                            async move {
                                let _ = sh_rx.changed().await;
                                "revoked"
                            },
                        )
                        .await
                    };

                    if let Ok(permit) = res {
                        let st = adm.stats();
                        assert!(
                            st.standard_active <= cfg.standard_burst_slots,
                            "burst cap exceeded: {st:?}"
                        );
                        tokio::time::sleep(Duration::from_micros((rng >> 24) % 250)).await;
                        drop(permit);
                    }
                }
            }));
        }

        for h in handles {
            tokio::time::timeout(Duration::from_secs(10), h)
                .await
                .expect("randomized admission model hung (lost wakeup!)")
                .unwrap();
        }
        stop_prot.store(true, Ordering::Relaxed);
        prot_task.await.unwrap();

        let final_stats = admission.stats();
        assert_eq!(final_stats.protected_active, 0);
        assert_eq!(final_stats.standard_active, 0);
        assert_eq!(final_stats.standard_queued, 0);
        let st = admission.state.lock().unwrap();
        assert!(st.per_branch.is_empty());
        assert!(st.queues.is_empty());
        assert!(st.branch_order.is_empty());
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 4)]
    async fn protected_idle_holdoff_keeps_contended_cap_across_short_gaps_then_opens_burst() {
        let admission = Arc::new(
            QueryAdmission::new(AdmissionConfig {
                max_active_queries_per_standard_branch: 4,
                standard_burst_slots: 4,
                standard_contended_slots: 1,
            })
            .with_protected_idle_holdoff(Duration::from_millis(25)),
        );

        let prot = admission.acquire_protected();
        let hold = admission.try_acquire_standard("b0").unwrap();

        let mut waiters = Vec::new();
        for idx in 1..=3usize {
            let adm = Arc::clone(&admission);
            let branch = format!("b{idx}");
            waiters.push(tokio::spawn(async move {
                let i = Interrupt::default();
                adm.acquire(
                    &branch,
                    BranchTier::Standard,
                    false,
                    &i,
                    Some(Duration::from_secs(2)),
                    None,
                    std::future::pending(),
                )
                .await
                .unwrap()
            }));
        }
        tokio::time::timeout(Duration::from_secs(1), async {
            while admission.stats().standard_queued < 3 {
                tokio::task::yield_now().await;
            }
        })
        .await
        .unwrap();

        drop(prot);
        for _ in 0..7 {
            tokio::time::sleep(Duration::from_millis(8)).await;
            assert_eq!(
                admission.stats().standard_active,
                1,
                "burst must not open while protected keeps arriving within holdoff"
            );
            let pulse = admission.acquire_protected();
            drop(pulse);
        }

        let mut held = vec![hold];
        for w in waiters {
            let p = tokio::time::timeout(Duration::from_millis(500), w)
                .await
                .expect("burst must open once protected is truly idle")
                .unwrap();
            held.push(p);
        }
        assert_eq!(admission.stats().standard_active, 4);
        drop(held);
        assert_eq!(admission.stats().standard_active, 0);
        assert_eq!(admission.stats().standard_queued, 0);
    }
}
