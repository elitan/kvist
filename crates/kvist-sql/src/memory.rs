//! Hierarchical ClickHouse-style batched query memory tracker (`work_mem` → SQLSTATE `53200`).
//!
//! Three-level budget hierarchy:
//! - [`GlobalMemoryBudget`]: process/server-wide cap across all branches/projects (optional,
//!   `0` = unlimited), with a `BranchTier::Standard` soft-shedding watermark (default 70%) so
//!   non-protected branches shed *before* `BranchTier::Protected` (`main`) ever fails.
//! - [`TierMemoryBudget`]: shared cap for `BranchTier::Standard` branches so a burst of dev/agent
//!   branches cannot collectively starve `main`.
//! - [`QueryMemoryBudget`]: per-query `work_mem` cap, clamped by any server-enforced ceiling for
//!   `BranchTier::Standard`.
//!
//! ## Zero-Contention Hot Path
//! Each active thread caches a signed `Cell<i64>` byte delta (`LOCAL_PENDING`) and a flush
//! threshold (`LOCAL_BATCH_LIMIT`, up to `BATCH_BYTES = 256 KiB`). Normal `track_bytes` /
//! `untrack_bytes` calls perform only thread-local `Cell` arithmetic — zero atomics, zero mutexes,
//! zero `RefCell` borrows — flushing to `QueryMemoryBudget` only when the local batch overflows
//! or underflows, or when a [`MemoryScopeGuard`] / worker thread exits.

use std::cell::{Cell, RefCell};
use std::collections::HashMap;
use std::mem::{size_of, size_of_val};
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};
use std::sync::{Arc, Mutex, Weak};

use crate::error::{SqlError, SqlResult};
use crate::interrupt::{BranchTier, Interrupt};
use crate::types::Value;
use crate::vectorized::HashableValue;

/// Thread-local batching granularity (256 KiB), modeled on ClickHouse's `MemoryTracker`.
pub const BATCH_BYTES: i64 = 256 * 1024;

/// Default per-query `work_mem` displayed by `SHOW work_mem` (64 MiB). When no explicit
/// `SET work_mem`, branch-tier ceiling, or global budget is active, queries run without a hard
/// cap so non-spilling large queries are not killed unexpectedly.
pub const DEFAULT_WORK_MEM_BYTES: u64 = 64 * 1024 * 1024;

/// PostgreSQL minimum valid `work_mem` (64 KiB).
pub const MIN_WORK_MEM_BYTES: u64 = 64 * 1024;

/// Default percentage of [`GlobalMemoryBudget`] at which `BranchTier::Standard` allocations begin
/// shedding so `BranchTier::Protected` (`main`) keeps guaranteed headroom.
pub const DEFAULT_STANDARD_WATERMARK_PCT: u64 = 70;

const KB: u64 = 1024;
const MB: u64 = 1024 * KB;
const GB: u64 = 1024 * MB;
const TB: u64 = 1024 * GB;

/// Parse a PostgreSQL `work_mem` setting string (`kB`, `MB`, `GB`, `TB`, `B`, or integer `kB`).
pub fn parse_work_mem_bytes(raw: &str) -> SqlResult<u64> {
    let trimmed = raw.trim().trim_matches('\'').trim();
    if trimmed.is_empty() {
        return Err(invalid_work_mem(raw));
    }
    const UNITS: [(&str, u64); 5] = [("TB", TB), ("GB", GB), ("MB", MB), ("kB", KB), ("B", 1)];
    let (digits, mult) = UNITS
        .iter()
        .find_map(|&(suffix, m)| trimmed.strip_suffix(suffix).map(|d| (d.trim_end(), m)))
        // PostgreSQL's base unit for `work_mem` when no unit suffix is provided is `kB`.
        .unwrap_or((trimmed, KB));

    if digits.is_empty() {
        return Err(invalid_work_mem(raw));
    }
    let val: f64 = digits.parse().map_err(|_| invalid_work_mem(raw))?;
    if !val.is_finite() || val < 0.0 {
        return Err(invalid_work_mem(raw));
    }
    let bytes_f = (val * mult as f64).round();
    if !bytes_f.is_finite() || bytes_f < MIN_WORK_MEM_BYTES as f64 || bytes_f > i64::MAX as f64 {
        return Err(SqlError::Pg {
            code: "22023",
            message: format!(
                "{trimmed} is outside the valid range for parameter \"work_mem\" (64kB .. 8EB)"
            ),
        });
    }
    Ok(bytes_f as u64)
}

fn invalid_work_mem(raw: &str) -> SqlError {
    SqlError::Pg {
        code: "22023",
        message: format!("invalid value for parameter \"work_mem\": \"{raw}\""),
    }
}

/// Format a byte count in PostgreSQL's canonical `SHOW work_mem` style.
pub fn format_bytes_pg(bytes: u64) -> String {
    if bytes == 0 {
        return "0".into();
    }
    if bytes.is_multiple_of(TB) {
        format!("{}TB", bytes / TB)
    } else if bytes.is_multiple_of(GB) {
        format!("{}GB", bytes / GB)
    } else if bytes.is_multiple_of(MB) {
        format!("{}MB", bytes / MB)
    } else if bytes.is_multiple_of(KB) {
        format!("{}kB", bytes / KB)
    } else {
        format!("{bytes}B")
    }
}

/// Shared memory cap for a single [`BranchTier`] (e.g. all `BranchTier::Standard` branches
/// combined).
pub struct TierMemoryBudget {
    tier: BranchTier,
    limit_bytes: AtomicU64,
    used_bytes: AtomicU64,
}

impl TierMemoryBudget {
    /// Create a tier budget with `limit_bytes` (`0` = unlimited).
    pub fn new(tier: BranchTier, limit_bytes: u64) -> Self {
        Self {
            tier,
            limit_bytes: AtomicU64::new(limit_bytes),
            used_bytes: AtomicU64::new(0),
        }
    }

    pub fn tier(&self) -> BranchTier {
        self.tier
    }

    pub fn limit_bytes(&self) -> u64 {
        self.limit_bytes.load(Ordering::Relaxed)
    }

    pub fn set_limit_bytes(&self, limit_bytes: u64) {
        self.limit_bytes.store(limit_bytes, Ordering::Relaxed);
    }

    pub fn used_bytes(&self) -> u64 {
        self.used_bytes.load(Ordering::Acquire)
    }

    /// Atomically reserve `delta` bytes if within `limit_bytes` (`0` = unlimited).
    /// Returns `Err(limit_bytes)` on breach.
    pub fn try_reserve(&self, delta: u64) -> Result<(), u64> {
        if delta == 0 {
            return Ok(());
        }
        let limit = self.limit_bytes.load(Ordering::Relaxed);
        if limit == 0 {
            self.used_bytes.fetch_add(delta, Ordering::AcqRel);
            return Ok(());
        }
        let mut cur = self.used_bytes.load(Ordering::Acquire);
        loop {
            let next = cur.saturating_add(delta);
            if next > limit {
                return Err(limit);
            }
            match self.used_bytes.compare_exchange_weak(
                cur,
                next,
                Ordering::AcqRel,
                Ordering::Acquire,
            ) {
                Ok(_) => return Ok(()),
                Err(actual) => cur = actual,
            }
        }
    }

    /// Unconditionally charge `delta` bytes (used for cleanup flushes).
    fn charge_unconditional(&self, delta: u64) {
        if delta > 0 {
            self.used_bytes.fetch_add(delta, Ordering::AcqRel);
        }
    }

    /// Release `delta` previously reserved bytes.
    pub fn release(&self, delta: u64) {
        if delta == 0 {
            return;
        }
        let prev = self.used_bytes.fetch_sub(delta, Ordering::AcqRel);
        debug_assert!(
            prev >= delta,
            "TierMemoryBudget underflow: prev={prev} delta={delta}"
        );
    }
}

/// Lock-free point-in-time snapshot of [`GlobalMemoryBudget`] telemetry for Prometheus `/metrics`.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub struct MemoryStats {
    /// Configured global query memory limit in bytes (`0` = unlimited).
    pub limit_bytes: u64,
    /// Current tracked query memory across all tiers in bytes.
    pub used_bytes: u64,
    /// Current tracked query memory for `BranchTier::Protected` branches in bytes.
    pub protected_used_bytes: u64,
    /// Current tracked query memory for `BranchTier::Standard` branches in bytes.
    pub standard_used_bytes: u64,
    /// High-water mark of tracked query memory in bytes.
    pub peak_used_bytes: u64,
    /// Cumulative `53200` OOM rejections on `BranchTier::Protected` branches.
    pub oom_rejected_protected_total: u64,
    /// Cumulative `53200` OOM rejections on `BranchTier::Standard` branches.
    pub oom_rejected_standard_total: u64,
    /// Cumulative `BranchTier::Standard` queries proactively shed under global memory pressure.
    pub standard_shed_total: u64,
}

enum GlobalReserveErr {
    StandardTierCap { limit: u64 },
    GlobalStandardWatermark { watermark: u64, global_limit: u64 },
    GlobalCap { limit: u64 },
}

/// Process-wide query memory budget shared across all projects and branches.
///
/// When `limit_bytes > 0`:
/// - `BranchTier::Standard` queries collectively share a [`TierMemoryBudget`] capped at
///   `standard_watermark_pct` (default 70%) of `limit_bytes` and fail new reservations once global
///   usage reaches that watermark, leaving guaranteed headroom for `BranchTier::Protected` (`main`).
/// - When a `BranchTier::Protected` query encounters global memory pressure, the heaviest active
///   `BranchTier::Standard` queries are immediately marked shed (`53200` + interrupt wake) and
///   their in-flight bytes are credited as reclaiming so `Protected` proceeds without sleeping.
pub struct GlobalMemoryBudget {
    limit_bytes: AtomicU64,
    standard_watermark_pct: AtomicU64,
    used_bytes: AtomicU64,
    protected_used_bytes: AtomicU64,
    standard_used_bytes: AtomicU64,
    shed_reclaiming_bytes: AtomicU64,
    peak_used_bytes: AtomicU64,
    oom_rejected_protected_total: AtomicU64,
    oom_rejected_standard_total: AtomicU64,
    standard_shed_total: AtomicU64,
    standard_tier: Arc<TierMemoryBudget>,
    next_query_id: AtomicU64,
    active_standard: Mutex<HashMap<u64, Weak<QueryMemoryBudget>>>,
}

impl Default for GlobalMemoryBudget {
    fn default() -> Self {
        Self::unlimited()
    }
}

impl GlobalMemoryBudget {
    /// Unlimited global query memory budget (per-query `work_mem` still applies).
    pub fn unlimited() -> Self {
        Self::with_tier_limit(0, 0, DEFAULT_STANDARD_WATERMARK_PCT)
    }

    /// Global query memory budget capped at `limit_bytes` (`0` = unlimited) using the default
    /// 70% `Standard` tier soft-shedding watermark.
    pub fn new(limit_bytes: u64) -> Self {
        Self::with_standard_watermark(limit_bytes, DEFAULT_STANDARD_WATERMARK_PCT)
    }

    /// Global query memory budget with an explicit `Standard` watermark percentage (`1..=100`).
    pub fn with_standard_watermark(limit_bytes: u64, watermark_pct: u64) -> Self {
        let pct = watermark_pct.clamp(1, 100);
        let tier_cap = if limit_bytes > 0 {
            ((u128::from(limit_bytes) * u128::from(pct)) / 100) as u64
        } else {
            0
        };
        Self::with_tier_limit(limit_bytes, tier_cap, pct)
    }

    /// Global query memory budget with explicit global cap, `Standard` tier cap, and watermark %.
    pub fn with_tier_limit(
        limit_bytes: u64,
        standard_tier_limit_bytes: u64,
        watermark_pct: u64,
    ) -> Self {
        let pct = watermark_pct.clamp(1, 100);
        Self {
            limit_bytes: AtomicU64::new(limit_bytes),
            standard_watermark_pct: AtomicU64::new(pct),
            used_bytes: AtomicU64::new(0),
            protected_used_bytes: AtomicU64::new(0),
            standard_used_bytes: AtomicU64::new(0),
            shed_reclaiming_bytes: AtomicU64::new(0),
            peak_used_bytes: AtomicU64::new(0),
            oom_rejected_protected_total: AtomicU64::new(0),
            oom_rejected_standard_total: AtomicU64::new(0),
            standard_shed_total: AtomicU64::new(0),
            standard_tier: Arc::new(TierMemoryBudget::new(
                BranchTier::Standard,
                standard_tier_limit_bytes,
            )),
            next_query_id: AtomicU64::new(1),
            active_standard: Mutex::new(HashMap::new()),
        }
    }

    pub fn limit_bytes(&self) -> u64 {
        self.limit_bytes.load(Ordering::Relaxed)
    }

    pub fn used_bytes(&self) -> u64 {
        self.used_bytes.load(Ordering::Acquire)
    }

    pub fn standard_tier(&self) -> &Arc<TierMemoryBudget> {
        &self.standard_tier
    }

    pub fn standard_watermark_bytes(&self) -> u64 {
        let limit = self.limit_bytes.load(Ordering::Relaxed);
        if limit == 0 {
            return 0;
        }
        let pct = self.standard_watermark_pct.load(Ordering::Relaxed);
        ((u128::from(limit) * u128::from(pct)) / 100) as u64
    }

    /// Lock-free snapshot of memory counters for Prometheus `/metrics` and tests.
    pub fn stats(&self) -> MemoryStats {
        MemoryStats {
            limit_bytes: self.limit_bytes.load(Ordering::Relaxed),
            used_bytes: self.used_bytes.load(Ordering::Acquire),
            protected_used_bytes: self.protected_used_bytes.load(Ordering::Acquire),
            standard_used_bytes: self.standard_used_bytes.load(Ordering::Acquire),
            peak_used_bytes: self.peak_used_bytes.load(Ordering::Relaxed),
            oom_rejected_protected_total: self.oom_rejected_protected_total.load(Ordering::Relaxed),
            oom_rejected_standard_total: self.oom_rejected_standard_total.load(Ordering::Relaxed),
            standard_shed_total: self.standard_shed_total.load(Ordering::Relaxed),
        }
    }

    pub(crate) fn record_oom_rejection(&self, tier: BranchTier) {
        match tier {
            BranchTier::Protected => {
                self.oom_rejected_protected_total
                    .fetch_add(1, Ordering::Relaxed);
            }
            BranchTier::Standard => {
                self.oom_rejected_standard_total
                    .fetch_add(1, Ordering::Relaxed);
            }
        }
    }

    fn next_id(&self) -> u64 {
        self.next_query_id.fetch_add(1, Ordering::Relaxed)
    }

    fn update_peak(&self, used: u64) {
        let mut peak = self.peak_used_bytes.load(Ordering::Relaxed);
        while used > peak {
            match self.peak_used_bytes.compare_exchange_weak(
                peak,
                used,
                Ordering::Relaxed,
                Ordering::Relaxed,
            ) {
                Ok(_) => break,
                Err(actual) => peak = actual,
            }
        }
    }

    fn register_standard(&self, id: u64, weak: Weak<QueryMemoryBudget>) {
        let mut map = self
            .active_standard
            .lock()
            .unwrap_or_else(|e| e.into_inner());
        map.insert(id, weak);
    }

    fn unregister_standard(&self, id: u64) {
        let mut map = self
            .active_standard
            .lock()
            .unwrap_or_else(|e| e.into_inner());
        map.remove(&id);
    }

    /// Shed the heaviest active `Standard` query(ies) until at least `target_bytes` have been
    /// marked for reclamation (or no unshed `Standard` queries remain). Returns bytes newly
    /// marked for reclamation.
    ///
    /// Lock ordering: acquires `active_standard` briefly to snapshot live `Arc`s, releases it,
    /// and ONLY THEN locks individual query accounting structs — zero nested locks.
    fn shed_standard_for_protected(&self, target_bytes: u64) -> u64 {
        let candidates: Vec<Arc<QueryMemoryBudget>> = {
            let mut map = self
                .active_standard
                .lock()
                .unwrap_or_else(|e| e.into_inner());
            let mut live = Vec::with_capacity(map.len());
            map.retain(|_, weak| match weak.upgrade() {
                Some(arc) => {
                    live.push(arc);
                    true
                }
                None => false,
            });
            live
        };

        if candidates.is_empty() {
            return 0;
        }

        // Rank heaviest memory holders first without taking any per-query lock.
        let mut ranked: Vec<(u64, Arc<QueryMemoryBudget>)> = candidates
            .into_iter()
            .filter_map(|q| {
                let bytes = q.charged_snapshot.load(Ordering::Relaxed);
                (bytes > 0).then_some((bytes, q))
            })
            .collect();
        ranked.sort_unstable_by(|(a, _), (b, _)| b.cmp(a));

        let mut reclaimed = 0u64;
        for (_, victim) in ranked {
            let newly_reclaimed = victim.mark_shed(self);
            if newly_reclaimed > 0 {
                reclaimed = reclaimed.saturating_add(newly_reclaimed);
                if reclaimed >= target_bytes {
                    break;
                }
            }
        }
        reclaimed
    }

    fn try_reserve(&self, tier: BranchTier, delta: u64) -> Result<(), GlobalReserveErr> {
        if delta == 0 {
            return Ok(());
        }
        match tier {
            BranchTier::Standard => {
                if let Err(limit) = self.standard_tier.try_reserve(delta) {
                    return Err(GlobalReserveErr::StandardTierCap { limit });
                }
                let limit = self.limit_bytes.load(Ordering::Relaxed);
                if limit == 0 {
                    let next = self.used_bytes.fetch_add(delta, Ordering::AcqRel) + delta;
                    self.standard_used_bytes.fetch_add(delta, Ordering::AcqRel);
                    self.update_peak(next);
                    return Ok(());
                }
                let watermark = self.standard_watermark_bytes();
                let mut cur = self.used_bytes.load(Ordering::Acquire);
                loop {
                    let reclaiming = self.shed_reclaiming_bytes.load(Ordering::Acquire);
                    let effective = cur.saturating_sub(reclaiming);
                    if effective.saturating_add(delta) > watermark {
                        self.standard_tier.release(delta);
                        return Err(GlobalReserveErr::GlobalStandardWatermark {
                            watermark,
                            global_limit: limit,
                        });
                    }
                    let next = cur.saturating_add(delta);
                    match self.used_bytes.compare_exchange_weak(
                        cur,
                        next,
                        Ordering::AcqRel,
                        Ordering::Acquire,
                    ) {
                        Ok(_) => {
                            self.standard_used_bytes.fetch_add(delta, Ordering::AcqRel);
                            self.update_peak(next);
                            return Ok(());
                        }
                        Err(actual) => cur = actual,
                    }
                }
            }
            BranchTier::Protected => {
                let limit = self.limit_bytes.load(Ordering::Relaxed);
                if limit == 0 {
                    let next = self.used_bytes.fetch_add(delta, Ordering::AcqRel) + delta;
                    self.protected_used_bytes.fetch_add(delta, Ordering::AcqRel);
                    self.update_peak(next);
                    return Ok(());
                }
                let watermark = self.standard_watermark_bytes();
                loop {
                    let cur = self.used_bytes.load(Ordering::Acquire);
                    let reclaiming = self.shed_reclaiming_bytes.load(Ordering::Acquire);
                    let effective = cur.saturating_sub(reclaiming);
                    let next_effective = effective.saturating_add(delta);
                    if next_effective > limit {
                        let deficit = next_effective - limit;
                        let freed = self.shed_standard_for_protected(deficit);
                        if freed > 0 {
                            continue;
                        }
                        return Err(GlobalReserveErr::GlobalCap { limit });
                    }
                    let next = cur.saturating_add(delta);
                    match self.used_bytes.compare_exchange_weak(
                        cur,
                        next,
                        Ordering::AcqRel,
                        Ordering::Acquire,
                    ) {
                        Ok(_) => {
                            self.protected_used_bytes.fetch_add(delta, Ordering::AcqRel);
                            self.update_peak(next);
                            // Proactively shed Standard queries when Protected pushes past watermark.
                            if next_effective >= watermark
                                && self.standard_used_bytes.load(Ordering::Relaxed)
                                    > self.shed_reclaiming_bytes.load(Ordering::Relaxed)
                            {
                                let excess = next_effective.saturating_sub(watermark).max(1);
                                self.shed_standard_for_protected(excess);
                            }
                            return Ok(());
                        }
                        Err(_) => continue,
                    }
                }
            }
        }
    }

    /// Speculative reservation that never sheds other queries and never records OOM/shed metrics.
    /// Used by optional fast paths (like `hashed_rows::Held`) that fall back cleanly when full.
    fn try_reserve_no_shed(&self, tier: BranchTier, delta: u64) -> bool {
        if delta == 0 {
            return true;
        }
        match tier {
            BranchTier::Standard => {
                if self.standard_tier.try_reserve(delta).is_err() {
                    return false;
                }
                let limit = self.limit_bytes.load(Ordering::Relaxed);
                if limit == 0 {
                    let next = self.used_bytes.fetch_add(delta, Ordering::AcqRel) + delta;
                    self.standard_used_bytes.fetch_add(delta, Ordering::AcqRel);
                    self.update_peak(next);
                    return true;
                }
                let watermark = self.standard_watermark_bytes();
                let mut cur = self.used_bytes.load(Ordering::Acquire);
                loop {
                    let reclaiming = self.shed_reclaiming_bytes.load(Ordering::Acquire);
                    let effective = cur.saturating_sub(reclaiming);
                    if effective.saturating_add(delta) > watermark {
                        self.standard_tier.release(delta);
                        return false;
                    }
                    let next = cur.saturating_add(delta);
                    match self.used_bytes.compare_exchange_weak(
                        cur,
                        next,
                        Ordering::AcqRel,
                        Ordering::Acquire,
                    ) {
                        Ok(_) => {
                            self.standard_used_bytes.fetch_add(delta, Ordering::AcqRel);
                            self.update_peak(next);
                            return true;
                        }
                        Err(actual) => cur = actual,
                    }
                }
            }
            BranchTier::Protected => {
                let limit = self.limit_bytes.load(Ordering::Relaxed);
                if limit == 0 {
                    let next = self.used_bytes.fetch_add(delta, Ordering::AcqRel) + delta;
                    self.protected_used_bytes.fetch_add(delta, Ordering::AcqRel);
                    self.update_peak(next);
                    return true;
                }
                let mut cur = self.used_bytes.load(Ordering::Acquire);
                loop {
                    let reclaiming = self.shed_reclaiming_bytes.load(Ordering::Acquire);
                    let effective = cur.saturating_sub(reclaiming);
                    if effective.saturating_add(delta) > limit {
                        return false;
                    }
                    let next = cur.saturating_add(delta);
                    match self.used_bytes.compare_exchange_weak(
                        cur,
                        next,
                        Ordering::AcqRel,
                        Ordering::Acquire,
                    ) {
                        Ok(_) => {
                            self.protected_used_bytes.fetch_add(delta, Ordering::AcqRel);
                            self.update_peak(next);
                            return true;
                        }
                        Err(actual) => cur = actual,
                    }
                }
            }
        }
    }

    fn charge_unconditional(&self, tier: BranchTier, delta: u64) {
        if delta == 0 {
            return;
        }
        if tier == BranchTier::Standard {
            self.standard_tier.charge_unconditional(delta);
            self.standard_used_bytes.fetch_add(delta, Ordering::AcqRel);
        } else {
            self.protected_used_bytes.fetch_add(delta, Ordering::AcqRel);
        }
        let next = self.used_bytes.fetch_add(delta, Ordering::AcqRel) + delta;
        self.update_peak(next);
    }

    fn release(&self, tier: BranchTier, bytes: u64, reclaim_dec: u64) {
        if bytes > 0 {
            let prev = self.used_bytes.fetch_sub(bytes, Ordering::AcqRel);
            debug_assert!(
                prev >= bytes,
                "GlobalMemoryBudget used underflow: prev={prev} bytes={bytes}"
            );
            match tier {
                BranchTier::Standard => {
                    let prev_std = self.standard_used_bytes.fetch_sub(bytes, Ordering::AcqRel);
                    debug_assert!(prev_std >= bytes);
                    self.standard_tier.release(bytes);
                }
                BranchTier::Protected => {
                    let prev_prot = self.protected_used_bytes.fetch_sub(bytes, Ordering::AcqRel);
                    debug_assert!(prev_prot >= bytes);
                }
            }
        }
        if reclaim_dec > 0 {
            let prev = self
                .shed_reclaiming_bytes
                .fetch_sub(reclaim_dec, Ordering::AcqRel);
            debug_assert!(
                prev >= reclaim_dec,
                "GlobalMemoryBudget reclaiming underflow: prev={prev} reclaim_dec={reclaim_dec}"
            );
        }
    }
}

#[derive(Default)]
struct QueryAccounting {
    /// Lazily assigned id in `global.active_standard` (`0` = never registered).
    id: u64,
    /// Net bytes reported across all threads of this query (may transiently go negative if one
    /// thread frees memory allocated by another thread before the allocator thread flushes).
    net_bytes: i64,
    /// Non-negative bytes currently charged to `GlobalMemoryBudget` / `TierMemoryBudget`.
    charged_bytes: u64,
    /// Portion of `charged_bytes` currently credited in `global.shed_reclaiming_bytes`.
    shed_reclaiming: u64,
    /// Whether this `Standard` query has been inserted into `global.active_standard`.
    registered: bool,
    /// Whether this `Standard` query was shed by `GlobalMemoryBudget`.
    shed: bool,
    /// Ensures `oom_rejected_{tier}_total` is incremented at most once per query even if both
    /// `mark_shed` and a subsequent reservation see OOM.
    oom_recorded: bool,
}

/// Per-query memory tracker (`work_mem`) backed by optional [`GlobalMemoryBudget`] and
/// [`TierMemoryBudget`].
///
/// Dropping the last `Arc<QueryMemoryBudget>` unconditionally releases any remaining charged
/// bytes back to the tier and global budgets, making memory accounting leaks impossible across
/// errors, cancellations, and panics.
pub struct QueryMemoryBudget {
    tier: BranchTier,
    work_mem_bytes: u64,
    batch_limit_bytes: i64,
    global: Option<Arc<GlobalMemoryBudget>>,
    interrupt: Option<Arc<Interrupt>>,
    /// Statement generation captured from `interrupt` so a late `mark_shed` can never kill the
    /// next innocent statement on the same session.
    interrupt_generation: u64,
    /// Lock-free mirror of `accounting.shed` for suspended `RowStream` portal checks.
    shed: AtomicBool,
    /// Lock-free mirror of `accounting.charged_bytes` for victim ranking and observability.
    charged_snapshot: AtomicU64,
    peak_bytes: AtomicU64,
    accounting: Mutex<QueryAccounting>,
}

fn compute_batch_limit(
    tier: BranchTier,
    work_mem_bytes: u64,
    global: Option<&Arc<GlobalMemoryBudget>>,
) -> i64 {
    let global_limit = global.map(|g| g.limit_bytes()).filter(|&l| l > 0);
    let tier_limit = if tier == BranchTier::Standard {
        global
            .map(|g| g.standard_tier().limit_bytes())
            .filter(|&l| l > 0)
    } else {
        None
    };
    let smallest_limit = [
        (work_mem_bytes > 0).then_some(work_mem_bytes),
        global_limit,
        tier_limit,
    ]
    .into_iter()
    .flatten()
    .min();
    match smallest_limit {
        Some(lim) => (lim / 4).clamp(1, BATCH_BYTES as u64) as i64,
        // No query, tier, or global memory cap is active -> short-circuit hot-loop tracking.
        None => 0,
    }
}

impl QueryMemoryBudget {
    /// Create a per-query budget with `work_mem_bytes` (`0` = unlimited per-query cap).
    pub fn new(
        tier: BranchTier,
        work_mem_bytes: u64,
        global: Option<Arc<GlobalMemoryBudget>>,
        interrupt: Option<Arc<Interrupt>>,
    ) -> Arc<Self> {
        let interrupt_generation = interrupt.as_ref().map_or(0, |i| i.current_generation());
        Self::new_with_generation(
            tier,
            work_mem_bytes,
            global,
            interrupt,
            interrupt_generation,
        )
    }

    pub(crate) fn new_with_generation(
        tier: BranchTier,
        work_mem_bytes: u64,
        global: Option<Arc<GlobalMemoryBudget>>,
        interrupt: Option<Arc<Interrupt>>,
        interrupt_generation: u64,
    ) -> Arc<Self> {
        let batch_limit_bytes = compute_batch_limit(tier, work_mem_bytes, global.as_ref());
        Arc::new(Self {
            tier,
            work_mem_bytes,
            batch_limit_bytes,
            global,
            interrupt,
            interrupt_generation,
            shed: AtomicBool::new(false),
            charged_snapshot: AtomicU64::new(0),
            peak_bytes: AtomicU64::new(0),
            accounting: Mutex::new(QueryAccounting::default()),
        })
    }

    /// Reuse an unshared, zero-charged `QueryMemoryBudget` for the next statement on the same
    /// session, avoiding heap allocation and global `Arc` refcount atomics on the OLTP hot path.
    pub(crate) fn reset_for_query(
        &mut self,
        tier: BranchTier,
        work_mem_bytes: u64,
        interrupt_generation: u64,
    ) -> bool {
        let acct = self.accounting.get_mut().unwrap_or_else(|e| e.into_inner());
        if acct.charged_bytes != 0 || acct.registered || acct.shed_reclaiming != 0 {
            return false;
        }
        self.interrupt_generation = interrupt_generation;
        if self.tier == tier
            && self.work_mem_bytes == work_mem_bytes
            && acct.net_bytes == 0
            && !acct.shed
            && !acct.oom_recorded
            && self.batch_limit_bytes > 0
            && *self.peak_bytes.get_mut() == 0
        {
            return true;
        }
        acct.net_bytes = 0;
        acct.shed = false;
        acct.oom_recorded = false;
        if self.tier != tier || self.work_mem_bytes != work_mem_bytes {
            self.tier = tier;
            self.work_mem_bytes = work_mem_bytes;
            self.batch_limit_bytes =
                compute_batch_limit(tier, work_mem_bytes, self.global.as_ref());
        }
        *self.shed.get_mut() = false;
        *self.charged_snapshot.get_mut() = 0;
        *self.peak_bytes.get_mut() = 0;
        true
    }

    pub(crate) fn matches_global(&self, global: Option<&Arc<GlobalMemoryBudget>>) -> bool {
        match (&self.global, global) {
            (Some(a), Some(b)) => Arc::ptr_eq(a, b),
            (None, None) => true,
            _ => false,
        }
    }

    pub fn is_shed(&self) -> bool {
        self.shed.load(Ordering::Acquire)
    }

    pub fn check_shed(&self) -> SqlResult<()> {
        if self.is_shed() {
            return Err(SqlError::out_of_memory(
                "out of memory: standard-branch query shed due to global query memory pressure",
            ));
        }
        Ok(())
    }

    pub fn tier(&self) -> BranchTier {
        self.tier
    }

    pub fn work_mem_bytes(&self) -> u64 {
        self.work_mem_bytes
    }

    pub fn batch_limit_bytes(&self) -> i64 {
        self.batch_limit_bytes
    }

    pub fn used_bytes(&self) -> u64 {
        self.charged_snapshot.load(Ordering::Acquire)
    }

    pub fn peak_bytes(&self) -> u64 {
        self.peak_bytes.load(Ordering::Relaxed)
    }

    fn update_peak(&self, bytes: u64) {
        let mut peak = self.peak_bytes.load(Ordering::Relaxed);
        while bytes > peak {
            match self.peak_bytes.compare_exchange_weak(
                peak,
                bytes,
                Ordering::Relaxed,
                Ordering::Relaxed,
            ) {
                Ok(_) => break,
                Err(actual) => peak = actual,
            }
        }
    }

    /// Mark this `Standard` query as shed under global memory pressure. Returns the additional
    /// bytes newly added to `global.shed_reclaiming_bytes`.
    fn mark_shed(&self, global: &GlobalMemoryBudget) -> u64 {
        let (newly_reclaimed, should_count_shed, should_record_oom) = {
            let mut acct = self.accounting.lock().unwrap_or_else(|e| e.into_inner());
            let first_shed = !acct.shed;
            acct.shed = true;
            self.shed.store(true, Ordering::Release);
            let add = acct.charged_bytes.saturating_sub(acct.shed_reclaiming);
            acct.shed_reclaiming = acct.charged_bytes;
            if add > 0 {
                global
                    .shed_reclaiming_bytes
                    .fetch_add(add, Ordering::AcqRel);
            }
            let record_oom = if !acct.oom_recorded && acct.charged_bytes > 0 {
                acct.oom_recorded = true;
                true
            } else {
                false
            };
            (add, first_shed && acct.charged_bytes > 0, record_oom)
        };
        if should_count_shed {
            global.standard_shed_total.fetch_add(1, Ordering::Relaxed);
        }
        if should_record_oom {
            global.record_oom_rejection(self.tier);
        }
        if let Some(ref interrupt) = self.interrupt {
            interrupt.shed_for_oom_generation(self.interrupt_generation);
        }
        newly_reclaimed
    }

    /// Apply a signed delta from a thread-local flush (or direct reservation).
    /// When `check_limits` is `true`, positive deltas that breach `work_mem`, tier cap, global
    /// cap, or shed state are rejected with SQLSTATE `53200` without mutating accounting.
    pub(crate) fn apply_delta(self: &Arc<Self>, delta: i64, check_limits: bool) -> SqlResult<()> {
        if delta == 0 {
            return Ok(());
        }
        let mut register_id = 0u64;
        let res = {
            let mut acct = self.accounting.lock().unwrap_or_else(|e| e.into_inner());
            let new_net = acct.net_bytes.saturating_add(delta);
            let new_charged = new_net.max(0) as u64;
            let old_charged = acct.charged_bytes;

            if new_charged > old_charged {
                let inc = new_charged - old_charged;
                if check_limits {
                    if acct.shed {
                        if !acct.oom_recorded {
                            acct.oom_recorded = true;
                            if let Some(ref g) = self.global {
                                g.record_oom_rejection(self.tier);
                            }
                        }
                        return Err(SqlError::out_of_memory(
                            "out of memory: standard-branch query shed due to global query memory pressure",
                        ));
                    }
                    if self.work_mem_bytes > 0 && new_charged > self.work_mem_bytes {
                        if !acct.oom_recorded {
                            acct.oom_recorded = true;
                            if let Some(ref g) = self.global {
                                g.record_oom_rejection(self.tier);
                            }
                        }
                        return Err(SqlError::out_of_memory(format!(
                            "out of memory: query exceeded work_mem limit ({})",
                            format_bytes_pg(self.work_mem_bytes)
                        )));
                    }
                    if let Some(ref g) = self.global
                        && let Err(err) = g.try_reserve(self.tier, inc)
                    {
                        if !acct.oom_recorded {
                            acct.oom_recorded = true;
                            g.record_oom_rejection(self.tier);
                        }
                        return Err(match err {
                            GlobalReserveErr::StandardTierCap { limit } => {
                                SqlError::out_of_memory(format!(
                                    "out of memory: standard-branch tier memory limit ({}) exceeded",
                                    format_bytes_pg(limit)
                                ))
                            }
                            GlobalReserveErr::GlobalStandardWatermark {
                                watermark,
                                global_limit,
                            } => {
                                g.standard_shed_total.fetch_add(1, Ordering::Relaxed);
                                SqlError::out_of_memory(format!(
                                    "out of memory: standard-branch query rejected under global memory pressure (watermark {} of {})",
                                    format_bytes_pg(watermark),
                                    format_bytes_pg(global_limit)
                                ))
                            }
                            GlobalReserveErr::GlobalCap { limit } => {
                                SqlError::out_of_memory(format!(
                                    "out of memory: global query memory limit ({}) exceeded",
                                    format_bytes_pg(limit)
                                ))
                            }
                        });
                    }
                } else if let Some(ref g) = self.global {
                    g.charge_unconditional(self.tier, inc);
                }

                acct.net_bytes = new_net;
                acct.charged_bytes = new_charged;
                self.charged_snapshot.store(new_charged, Ordering::Release);
                self.update_peak(new_charged);

                if self.tier == BranchTier::Standard
                    && !acct.registered
                    && let Some(ref g) = self.global
                {
                    acct.registered = true;
                    let id = g.next_id();
                    acct.id = id;
                    register_id = id;
                }
                Ok(())
            } else if new_charged < old_charged {
                let dec = old_charged - new_charged;
                let reclaim_dec = acct.shed_reclaiming.saturating_sub(new_charged);
                acct.shed_reclaiming = acct.shed_reclaiming.saturating_sub(reclaim_dec);
                acct.net_bytes = new_net;
                acct.charged_bytes = new_charged;
                self.charged_snapshot.store(new_charged, Ordering::Release);
                if let Some(ref g) = self.global {
                    g.release(self.tier, dec, reclaim_dec);
                }
                Ok(())
            } else {
                acct.net_bytes = new_net;
                Ok(())
            }
        };

        // Register outside `self.accounting` lock to maintain strict lock ordering.
        if register_id != 0
            && let Some(ref g) = self.global
        {
            g.register_standard(register_id, Arc::downgrade(self));
        }
        res
    }

    /// Direct speculative reservation that never records OOM/shed counters and never sheds other
    /// queries (used by `hashed_rows::Held`, which falls back cleanly when memory is tight).
    pub(crate) fn try_reserve_direct_no_oom(self: &Arc<Self>, bytes: u64) -> bool {
        if bytes == 0 {
            return true;
        }
        let delta = bytes.min(i64::MAX as u64) as i64;
        let mut register_id = 0u64;
        let ok = {
            let mut acct = self.accounting.lock().unwrap_or_else(|e| e.into_inner());
            let new_net = acct.net_bytes.saturating_add(delta);
            let new_charged = new_net.max(0) as u64;
            let old_charged = acct.charged_bytes;
            if new_charged > old_charged {
                let inc = new_charged - old_charged;
                if acct.shed || (self.work_mem_bytes > 0 && new_charged > self.work_mem_bytes) {
                    return false;
                }
                if let Some(ref g) = self.global
                    && !g.try_reserve_no_shed(self.tier, inc)
                {
                    return false;
                }
                acct.net_bytes = new_net;
                acct.charged_bytes = new_charged;
                self.charged_snapshot.store(new_charged, Ordering::Release);
                self.update_peak(new_charged);
                if self.tier == BranchTier::Standard
                    && !acct.registered
                    && let Some(ref g) = self.global
                {
                    acct.registered = true;
                    let id = g.next_id();
                    acct.id = id;
                    register_id = id;
                }
            } else {
                acct.net_bytes = new_net;
            }
            true
        };
        if register_id != 0
            && let Some(ref g) = self.global
        {
            g.register_standard(register_id, Arc::downgrade(self));
        }
        ok
    }

    /// Direct release bypassing thread-local batching (pairs with [`Self::try_reserve_direct_no_oom`]).
    pub(crate) fn release_direct(self: &Arc<Self>, bytes: u64) {
        if bytes == 0 {
            return;
        }
        let delta = -(bytes.min(i64::MAX as u64) as i64);
        let _ = self.apply_delta(delta, false);
    }
}

impl Drop for QueryMemoryBudget {
    fn drop(&mut self) {
        let acct = self.accounting.get_mut().unwrap_or_else(|e| e.into_inner());
        let remaining = acct.charged_bytes;
        let reclaim = acct.shed_reclaiming;
        let registered_id = acct.registered.then_some(acct.id).filter(|&id| id != 0);
        acct.charged_bytes = 0;
        acct.shed_reclaiming = 0;
        acct.net_bytes = 0;
        self.charged_snapshot.store(0, Ordering::Release);
        if let Some(ref g) = self.global {
            if remaining > 0 || reclaim > 0 {
                g.release(self.tier, remaining, reclaim);
            }
            if let Some(id) = registered_id {
                g.unregister_standard(id);
            }
        }
    }
}

/// Thread-local holder for the active query budget whose `Drop` guarantees worker threads
/// (e.g. `std::thread::scope` parallel scan helpers) flush pending deltas before exiting.
struct LocalBudgetHolder {
    budget: RefCell<Option<Arc<QueryMemoryBudget>>>,
}

impl Drop for LocalBudgetHolder {
    fn drop(&mut self) {
        let pending = LOCAL_PENDING.try_with(|c| c.replace(0)).unwrap_or(0);
        let _ = LOCAL_BATCH_LIMIT.try_with(|c| c.set(0));
        if let Some(budget) = self.budget.get_mut().take()
            && pending != 0
            && Arc::strong_count(&budget) > 1
        {
            let _ = budget.apply_delta(pending, false);
        }
    }
}

thread_local! {
    /// Signed unflushed byte delta on this thread. `const`-initialized (no TLS destructor).
    static LOCAL_PENDING: Cell<i64> = const { Cell::new(0) };
    /// Flush threshold on this thread (`0` = no active query budget on this thread).
    static LOCAL_BATCH_LIMIT: Cell<i64> = const { Cell::new(0) };
    /// Active [`QueryMemoryBudget`] on this thread.
    static LOCAL_BUDGET: LocalBudgetHolder = const {
        LocalBudgetHolder {
            budget: RefCell::new(None),
        }
    };
}

/// RAII scope guard binding a [`QueryMemoryBudget`] to the current thread.
///
/// On drop (normal return, `?` error, cancel, or panic unwind), flushes any pending thread-local
/// delta and restores the previous thread-local budget (if nested).
pub struct MemoryScopeGuard {
    prev_budget: Option<Arc<QueryMemoryBudget>>,
    prev_batch_limit: i64,
    finished: bool,
}

impl MemoryScopeGuard {
    /// End the scope and return the bound [`QueryMemoryBudget`] so the caller (`Session`) can
    /// reuse it on the next OLTP statement if it remained unshared and zero-charged.
    pub(crate) fn finish(mut self) -> Option<Arc<QueryMemoryBudget>> {
        self.finished = true;
        self.teardown()
    }

    fn teardown(&mut self) -> Option<Arc<QueryMemoryBudget>> {
        let pending = LOCAL_PENDING.replace(0);
        let current = LOCAL_BUDGET.with(|h| h.budget.replace(self.prev_budget.take()));
        LOCAL_BATCH_LIMIT.set(self.prev_batch_limit);
        if let Some(ref budget) = current
            && pending != 0
            // Fast path: when this guard holds the sole `Arc` (typical OLTP query finishing),
            // skipping the final flush avoids 2 unnecessary global atomics before `Drop` / reuse.
            && Arc::strong_count(budget) > 1
        {
            let _ = budget.apply_delta(pending, false);
        }
        current
    }
}

impl Drop for MemoryScopeGuard {
    fn drop(&mut self) {
        if !self.finished {
            let _ = self.teardown();
        }
    }
}

/// Bind `budget` to the current thread until the returned [`MemoryScopeGuard`] is dropped.
pub fn enter_query(budget: Arc<QueryMemoryBudget>) -> MemoryScopeGuard {
    let prev_pending = LOCAL_PENDING.replace(0);
    let new_limit = budget.batch_limit_bytes();
    let prev_limit = LOCAL_BATCH_LIMIT.replace(new_limit);
    let prev_budget = LOCAL_BUDGET.with(|h| h.budget.replace(Some(budget)));
    if let Some(ref prev) = prev_budget
        && prev_pending != 0
    {
        let _ = prev.apply_delta(prev_pending, false);
    }
    MemoryScopeGuard {
        prev_budget,
        prev_batch_limit: prev_limit,
        finished: false,
    }
}

/// Temporarily suspend memory tracking on this thread (for a nested unlimited query when an
/// outer scope had tracking active).
pub(crate) fn enter_inactive() -> MemoryScopeGuard {
    let prev_pending = LOCAL_PENDING.replace(0);
    let prev_limit = LOCAL_BATCH_LIMIT.replace(0);
    let prev_budget = LOCAL_BUDGET.with(|h| h.budget.replace(None));
    if let Some(ref prev) = prev_budget
        && prev_pending != 0
    {
        let _ = prev.apply_delta(prev_pending, false);
    }
    MemoryScopeGuard {
        prev_budget,
        prev_batch_limit: prev_limit,
        finished: false,
    }
}

/// Returns `true` when the current thread has an active query, tier, or global memory cap.
///
/// Hot loops should check this (or use [`MemoryReservation::try_grow_with`] /
/// [`MemoryReservation::try_grow_row`]) BEFORE estimating row or key sizes so unlimited queries
/// pay only a single predicted-not-taken TLS load.
#[inline]
pub fn is_tracking_active() -> bool {
    LOCAL_BATCH_LIMIT.get() != 0
}

/// Return the [`QueryMemoryBudget`] currently bound to this thread, if any.
pub fn current_query() -> Option<Arc<QueryMemoryBudget>> {
    LOCAL_BUDGET.with(|h| h.budget.borrow().clone())
}

/// Switch the active query budget on a worker thread (used by `thread_state::share()`).
///
/// If this thread already holds the exact same `Arc<QueryMemoryBudget>` (e.g. the main query
/// thread participating in a parallel scan), this is a zero-cost no-op.
pub(crate) fn switch_query(budget: Option<Arc<QueryMemoryBudget>>) {
    let same = LOCAL_BUDGET.with(|h| match (&*h.budget.borrow(), &budget) {
        (Some(a), Some(b)) => Arc::ptr_eq(a, b),
        (None, None) => true,
        _ => false,
    });
    if same {
        return;
    }
    let prev_pending = LOCAL_PENDING.replace(0);
    let new_limit = budget.as_ref().map_or(0, |b| b.batch_limit_bytes());
    LOCAL_BATCH_LIMIT.set(new_limit);
    let prev = LOCAL_BUDGET.with(|h| h.budget.replace(budget));
    if let Some(prev) = prev
        && prev_pending != 0
        && Arc::strong_count(&prev) > 1
    {
        let _ = prev.apply_delta(prev_pending, false);
    }
}

/// Force-flush the current thread's local delta to its active [`QueryMemoryBudget`].
pub fn flush_current_thread() -> SqlResult<()> {
    let pending = LOCAL_PENDING.get();
    if pending == 0 || LOCAL_BATCH_LIMIT.get() == 0 {
        return Ok(());
    }
    if pending > 0 {
        flush_alloc_slow(pending)
    } else {
        flush_free_slow(pending);
        Ok(())
    }
}

/// Charge `bytes` to the active query's memory budget using thread-local 256 KiB batching.
///
/// Hot path: 2 TLS `Cell` ops, zero atomics, zero mutexes, zero `RefCell` borrows.
#[inline]
pub fn track_bytes(bytes: usize) -> SqlResult<()> {
    if bytes == 0 {
        return Ok(());
    }
    let limit = LOCAL_BATCH_LIMIT.get();
    if limit == 0 {
        return Ok(());
    }
    let delta = bytes.min(i64::MAX as usize) as i64;
    let next = LOCAL_PENDING.get().saturating_add(delta);
    if next < limit {
        LOCAL_PENDING.set(next);
        return Ok(());
    }
    flush_alloc_slow(next)
}

/// Release `bytes` back to the active query's memory budget using thread-local 256 KiB batching.
#[inline]
pub fn untrack_bytes(bytes: usize) {
    if bytes == 0 {
        return;
    }
    let limit = LOCAL_BATCH_LIMIT.get();
    if limit == 0 {
        return;
    }
    let delta = bytes.min(i64::MAX as usize) as i64;
    let next = LOCAL_PENDING.get().saturating_sub(delta);
    if next > -limit {
        LOCAL_PENDING.set(next);
        return;
    }
    flush_free_slow(next);
}

#[cold]
#[inline(never)]
fn flush_alloc_slow(next: i64) -> SqlResult<()> {
    let budget = LOCAL_BUDGET.with(|h| h.budget.borrow().clone());
    let Some(budget) = budget else {
        LOCAL_PENDING.set(0);
        LOCAL_BATCH_LIMIT.set(0);
        return Ok(());
    };
    budget.apply_delta(next, true)?;
    LOCAL_PENDING.set(0);
    Ok(())
}

#[cold]
#[inline(never)]
fn flush_free_slow(next: i64) {
    let budget = LOCAL_BUDGET.with(|h| h.budget.borrow().clone());
    let Some(budget) = budget else {
        LOCAL_PENDING.set(0);
        LOCAL_BATCH_LIMIT.set(0);
        return;
    };
    let _ = budget.apply_delta(next, false);
    LOCAL_PENDING.set(0);
}

/// RAII reservation tracking bytes held by an operator buffer (hash table, sort buffer, window
/// partition, CTE, etc.). Automatically releases its exact reserved bytes on `Drop`.
#[derive(Debug, Default)]
pub struct MemoryReservation {
    bytes: usize,
}

impl MemoryReservation {
    #[inline]
    pub const fn new() -> Self {
        Self { bytes: 0 }
    }

    #[inline]
    pub const fn bytes(&self) -> usize {
        self.bytes
    }

    #[inline]
    pub fn try_grow(&mut self, additional: usize) -> SqlResult<()> {
        if additional == 0 {
            return Ok(());
        }
        track_bytes(additional)?;
        self.bytes = self.bytes.saturating_add(additional);
        Ok(())
    }

    /// Fast-path reservation: short-circuits with a single TLS load before invoking `bytes_fn`
    /// when no query, tier, or global memory cap is active on this thread.
    #[inline]
    pub fn try_grow_with(&mut self, bytes_fn: impl FnOnce() -> usize) -> SqlResult<()> {
        if !is_tracking_active() {
            return Ok(());
        }
        self.try_grow(bytes_fn())
    }

    /// Track a single materialized row into this reservation, short-circuiting before estimating
    /// row bytes when no memory cap is active.
    #[inline]
    pub fn try_grow_row(&mut self, row: &[Value]) -> SqlResult<()> {
        if !is_tracking_active() {
            return Ok(());
        }
        self.try_grow(estimate_row_bytes(row))
    }

    #[inline]
    pub fn shrink(&mut self, freed: usize) {
        let n = freed.min(self.bytes);
        if n > 0 {
            self.bytes -= n;
            untrack_bytes(n);
        }
    }

    #[inline]
    pub fn clear(&mut self) {
        let n = std::mem::take(&mut self.bytes);
        if n > 0 {
            untrack_bytes(n);
        }
    }
}

impl Drop for MemoryReservation {
    #[inline]
    fn drop(&mut self) {
        if self.bytes > 0 {
            untrack_bytes(self.bytes);
        }
    }
}

/// Fast deterministic heap+inline size estimate of a single [`Value`].
#[inline]
pub fn estimate_value_bytes(val: &Value) -> usize {
    const BASE: usize = size_of::<Value>();
    BASE + estimate_value_heap_bytes(val)
}

#[inline]
fn estimate_value_heap_bytes(val: &Value) -> usize {
    const ALLOC_OVERHEAD: usize = 16;
    match val {
        Value::Text(s) => s.len() + ALLOC_OVERHEAD,
        Value::Bytea(b) => b.len() + ALLOC_OVERHEAD,
        Value::Numeric(n) => n.digits.len() * 2 + ALLOC_OVERHEAD,
        Value::Vector(v) => v.len() * 4 + ALLOC_OVERHEAD,
        Value::Jsonb(j) => estimate_json_bytes(j),
        Value::Array(items) => {
            size_of_val(items.as_slice())
                + ALLOC_OVERHEAD
                + items.iter().map(estimate_value_heap_bytes).sum::<usize>()
        }
        Value::Row(row) => {
            let items = row.values();
            size_of_val(items)
                + ALLOC_OVERHEAD
                + items.iter().map(estimate_value_heap_bytes).sum::<usize>()
        }
        Value::TsVector(v) => v.len() * 32 + ALLOC_OVERHEAD,
        Value::TsQuery(_) | Value::Spatial(_) => 64,
        _ => 0,
    }
}

fn estimate_json_bytes(j: &serde_json::Value) -> usize {
    const ITEM: usize = size_of::<serde_json::Value>();
    const ALLOC_OVERHEAD: usize = 16;
    match j {
        serde_json::Value::Null | serde_json::Value::Bool(_) | serde_json::Value::Number(_) => 0,
        serde_json::Value::String(s) => s.len() + ALLOC_OVERHEAD,
        serde_json::Value::Array(arr) => {
            arr.len() * ITEM + ALLOC_OVERHEAD + arr.iter().map(estimate_json_bytes).sum::<usize>()
        }
        serde_json::Value::Object(map) => map
            .iter()
            .map(|(k, v)| {
                k.len() + size_of::<String>() + ITEM + 2 * ALLOC_OVERHEAD + estimate_json_bytes(v)
            })
            .sum(),
    }
}

/// Fast deterministic size estimate of a materialized `Vec<Value>` row.
#[inline]
pub fn estimate_row_bytes(row: &[Value]) -> usize {
    const ROW_OVERHEAD: usize = size_of::<Vec<Value>>() + 16;
    ROW_OVERHEAD + size_of_val(row) + row.iter().map(estimate_value_heap_bytes).sum::<usize>()
}

/// Fast deterministic size estimate of a [`HashableValue`] key.
#[inline]
pub fn estimate_hashable_bytes(key: &HashableValue) -> usize {
    const ALLOC_OVERHEAD: usize = 16;
    size_of::<HashableValue>()
        + match key {
            HashableValue::Text(s) => s.len() + ALLOC_OVERHEAD,
            HashableValue::Bytes(b) => b.len() + ALLOC_OVERHEAD,
            HashableValue::List(items) => {
                ALLOC_OVERHEAD + items.iter().map(estimate_hashable_bytes).sum::<usize>()
            }
            _ => 0,
        }
}

/// Fast deterministic size estimate of a slice of [`HashableValue`] keys (e.g. `GroupKey`).
#[inline]
pub fn estimate_group_key_bytes(keys: &[HashableValue]) -> usize {
    size_of::<Vec<HashableValue>>() + 16 + keys.iter().map(estimate_hashable_bytes).sum::<usize>()
}

/// Track a single materialized row directly against the current thread's query budget.
#[inline]
pub fn track_row(row: &[Value]) -> SqlResult<usize> {
    if !is_tracking_active() {
        return Ok(0);
    }
    let bytes = estimate_row_bytes(row);
    track_bytes(bytes)?;
    Ok(bytes)
}

/// Track a slice of materialized rows into `res`.
pub fn track_rows(rows: &[Vec<Value>], res: &mut MemoryReservation) -> SqlResult<()> {
    if !is_tracking_active() {
        return Ok(());
    }
    for row in rows {
        res.try_grow(estimate_row_bytes(row))?;
    }
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn parses_and_formats_pg_work_mem_units() {
        assert_eq!(parse_work_mem_bytes("64kB").unwrap(), 64 * KB);
        assert_eq!(parse_work_mem_bytes("64").unwrap(), 64 * KB);
        assert_eq!(parse_work_mem_bytes("4096").unwrap(), 4 * MB);
        assert_eq!(parse_work_mem_bytes("4MB").unwrap(), 4 * MB);
        assert_eq!(parse_work_mem_bytes(" 64MB ").unwrap(), 64 * MB);
        assert_eq!(parse_work_mem_bytes("1GB").unwrap(), GB);
        assert_eq!(parse_work_mem_bytes("1.5 GB").unwrap(), 1536 * MB);
        assert_eq!(parse_work_mem_bytes("65536B").unwrap(), 64 * KB);

        assert_eq!(format_bytes_pg(64 * KB), "64kB");
        assert_eq!(format_bytes_pg(4 * MB), "4MB");
        assert_eq!(format_bytes_pg(GB), "1GB");
        assert_eq!(format_bytes_pg(1536 * MB), "1536MB");
        assert_eq!(format_bytes_pg(70_000), "70000B");

        for bad in ["", "0", "-4MB", "32kB", "64mb", "MB", "foo", "NaN"] {
            let err = parse_work_mem_bytes(bad).unwrap_err();
            assert_eq!(err.sqlstate(), "22023", "expected 22023 for {bad:?}");
        }
    }

    #[test]
    fn batched_tracker_enforces_work_mem_and_zero_leaks_on_drop_and_panic() {
        let global = Arc::new(GlobalMemoryBudget::new(10 * MB));
        {
            let budget = QueryMemoryBudget::new(
                BranchTier::Standard,
                512 * KB,
                Some(Arc::clone(&global)),
                None,
            );
            let _guard = enter_query(Arc::clone(&budget));
            let mut res = MemoryReservation::new();
            for _ in 0..4 {
                res.try_grow((100 * KB) as usize).unwrap();
            }
            let err = res.try_grow((200 * KB) as usize).unwrap_err();
            assert_eq!(err.sqlstate(), "53200");
            assert!(err.to_string().contains("work_mem"));
        }
        assert_eq!(global.used_bytes(), 0);
        assert_eq!(global.standard_tier().used_bytes(), 0);

        // Panic unwind safety: zero leak even when panicking mid-query!
        let global_for_panic = Arc::clone(&global);
        let panicked = std::panic::catch_unwind(move || {
            let budget =
                QueryMemoryBudget::new(BranchTier::Standard, 2 * MB, Some(global_for_panic), None);
            let _guard = enter_query(budget);
            track_bytes((600 * KB) as usize).unwrap();
            panic!("simulated operator panic");
        });
        assert!(panicked.is_err());
        assert_eq!(global.used_bytes(), 0);
        assert_eq!(global.standard_tier().used_bytes(), 0);
    }

    #[test]
    fn cross_thread_alloc_and_free_balances_to_exact_zero() {
        let global = Arc::new(GlobalMemoryBudget::new(16 * MB));
        let budget = QueryMemoryBudget::new(
            BranchTier::Protected,
            8 * MB,
            Some(Arc::clone(&global)),
            None,
        );
        {
            let _main_guard = enter_query(Arc::clone(&budget));
            std::thread::scope(|s| {
                for _ in 0..4 {
                    let b = Arc::clone(&budget);
                    s.spawn(move || {
                        let _g = enter_query(b);
                        for _ in 0..10 {
                            track_bytes((40 * KB) as usize).unwrap();
                        }
                    });
                }
            });
            // All 4 worker threads exited and flushed 400 KiB each = 1,600 KiB.
            assert_eq!(budget.used_bytes(), 1_600 * KB);
            // Main thread frees what workers allocated!
            for _ in 0..40 {
                untrack_bytes((40 * KB) as usize);
            }
            flush_current_thread().unwrap();
            assert_eq!(budget.used_bytes(), 0);
            assert_eq!(global.used_bytes(), 0);
        }
        drop(budget);
        assert_eq!(global.used_bytes(), 0);
    }

    #[test]
    fn protected_sheds_heaviest_standard_query_under_global_pressure() {
        let global = Arc::new(GlobalMemoryBudget::new(10 * MB)); // 7 MB standard watermark
        let std_int = Arc::new(Interrupt::default());
        let std_budget = QueryMemoryBudget::new(
            BranchTier::Standard,
            16 * MB,
            Some(Arc::clone(&global)),
            Some(Arc::clone(&std_int)),
        );
        {
            let _g = enter_query(Arc::clone(&std_budget));
            track_bytes((6 * MB) as usize).unwrap();
            flush_current_thread().unwrap();
            assert_eq!(global.used_bytes(), 6 * MB);
        }

        // Protected query requests 6 MB (6 + 6 = 12 MB > 10 MB) -> sheds Standard and succeeds!
        let prot_budget = QueryMemoryBudget::new(
            BranchTier::Protected,
            16 * MB,
            Some(Arc::clone(&global)),
            None,
        );
        {
            let _g = enter_query(Arc::clone(&prot_budget));
            track_bytes((6 * MB) as usize).unwrap();
            flush_current_thread().unwrap();
        }
        assert!(std_int.is_oom_shed());
        assert_eq!(std_int.check().unwrap_err().sqlstate(), "53200");
        assert!(global.stats().standard_shed_total >= 1);

        // Next Standard allocation also fails with 53200.
        {
            let _g = enter_query(Arc::clone(&std_budget));
            let err = track_bytes((512 * KB) as usize).unwrap_err();
            assert_eq!(err.sqlstate(), "53200");
        }

        drop(std_budget);
        drop(prot_budget);
        assert_eq!(global.used_bytes(), 0);
        assert_eq!(global.standard_tier().used_bytes(), 0);
        assert_eq!(global.stats().protected_used_bytes, 0);
        assert_eq!(global.stats().standard_used_bytes, 0);
    }

    #[test]
    fn stale_generation_shed_does_not_kill_subsequent_statement_on_same_session() {
        let global = Arc::new(GlobalMemoryBudget::new(10 * MB));
        let int = Arc::new(Interrupt::default());
        // Simulate Q1 starting on generation 1 and registering in global active_standard.
        int.start(0, 0, 0, 0);
        let q1 = QueryMemoryBudget::new(
            BranchTier::Standard,
            16 * MB,
            Some(Arc::clone(&global)),
            Some(Arc::clone(&int)),
        );
        {
            let _g = enter_query(Arc::clone(&q1));
            track_bytes((6 * MB) as usize).unwrap();
            flush_current_thread().unwrap();
        }
        // Q1 finishes on its session and Q2 starts (generation 2), while a Protected thread still
        // holds an upgraded Arc to Q1 and calls mark_shed.
        int.finish();
        int.start(0, 0, 0, 0);
        let prot = QueryMemoryBudget::new(
            BranchTier::Protected,
            16 * MB,
            Some(Arc::clone(&global)),
            None,
        );
        {
            let _g = enter_query(Arc::clone(&prot));
            track_bytes((6 * MB) as usize).unwrap();
            flush_current_thread().unwrap();
        }
        // Q1 was marked shed, but Q2 (generation 2) on `int` MUST NOT be killed!
        assert!(q1.is_shed());
        assert!(!int.is_oom_shed());
        assert!(int.check().is_ok());
        int.finish();

        drop(q1);
        drop(prot);
        assert_eq!(global.used_bytes(), 0);
    }
}
