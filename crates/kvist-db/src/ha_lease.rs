//! PacificA Cluster Configuration Store & S3 Conditional-Write Lease Primitive.
//!
//! Stores cluster topology, strictly monotonic configuration epochs, term-history LSN boundaries,
//! and primary leases inside a single JSON object (`{prefix}/ha/state.json`) guarded by atomic
//! S3 conditional writes (`If-None-Match: *` and `If-Match: <ETag>`).
//!
//! Together with [`LocalLeaseGuard`]'s monotonic-clock self-fencing, this provides single-binary,
//! zero-etcd, split-brain-proof primary election and failover coordination.

use std::collections::{HashSet, VecDeque};
use std::io;
use std::sync::{Arc, Mutex, PoisonError};
use std::time::{Duration, Instant};

use serde::{Deserialize, Serialize};

use crate::tiering::{CasPutOutcome, ObjectStore, TierError};

/// Maximum recently observed ETag -> state-metadata pairs retained for local pre-flight checks.
const MAX_OBSERVED_VERSIONS: usize = 64;

/// Replication durability mode for a PacificA HA cluster.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum HaSyncMode {
    /// Block commits unless at least one synchronous standby acknowledges WAL flush (`KACK`).
    Strict,
    /// Degrade to durable S3 WAL segment uploads (`If-None-Match: *`) when no sync standby is live.
    S3WalFallback,
    /// Asynchronous replication only; primary commits locally without waiting for standbys.
    Async,
}

/// Network identity and listening endpoints of a cluster node.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct NodeEndpoint {
    pub node_id: String,
    pub pg_addr: String,
    pub repl_addr: String,
}

/// Records the starting WAL LSN for a given configuration epoch.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
pub struct TermHistoryEntry {
    pub epoch: u64,
    pub start_lsn: u64,
}

/// Authoritative PacificA cluster topology and lease document persisted in `{prefix}/ha/state.json`.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct ClusterState {
    pub cluster_id: String,
    /// Strictly monotonic configuration epoch (`>= 1`).
    pub epoch: u64,
    pub primary: NodeEndpoint,
    pub sync_standbys: Vec<String>,
    pub mode: HaSyncMode,
    pub term_history: Vec<TermHistoryEntry>,
    /// Wall-clock deadline (Unix epoch milliseconds) before which standbys must not auto-promote.
    pub lease_until_ms: u64,
}

impl ClusterState {
    /// Validate internal PacificA state invariants.
    pub fn validate(&self) -> io::Result<()> {
        if self.cluster_id.trim().is_empty() {
            return Err(invalid_input("cluster_id must not be empty"));
        }
        if self.epoch == 0 {
            return Err(invalid_input("epoch must be >= 1"));
        }
        let primary_id = self.primary.node_id.trim();
        if primary_id.is_empty() {
            return Err(invalid_input("primary.node_id must not be empty"));
        }
        let mut seen_standbys = HashSet::with_capacity(self.sync_standbys.len());
        for standby in &self.sync_standbys {
            let trimmed = standby.trim();
            if trimmed.is_empty() {
                return Err(invalid_input(
                    "sync_standbys must not contain empty node IDs",
                ));
            }
            if trimmed == primary_id {
                return Err(invalid_input(
                    "primary node cannot also appear in sync_standbys",
                ));
            }
            if !seen_standbys.insert(trimmed) {
                return Err(invalid_input(format!(
                    "sync_standbys contains duplicate node ID '{trimmed}'"
                )));
            }
        }
        if self.term_history.is_empty() {
            return Err(invalid_input("term_history must not be empty"));
        }
        let mut prev: Option<TermHistoryEntry> = None;
        for &entry in &self.term_history {
            if entry.epoch == 0 {
                return Err(invalid_input("term_history epoch must be >= 1"));
            }
            if let Some(p) = prev {
                if entry.epoch <= p.epoch {
                    return Err(invalid_input(
                        "term_history epochs must be strictly increasing",
                    ));
                }
                if entry.start_lsn < p.start_lsn {
                    return Err(invalid_input(
                        "term_history start_lsn must be monotonically non-decreasing",
                    ));
                }
            }
            prev = Some(entry);
        }
        if self.term_history.last().map(|e| e.epoch) != Some(self.epoch) {
            return Err(invalid_input(
                "term_history last entry epoch must equal cluster epoch",
            ));
        }
        Ok(())
    }

    /// Return the starting LSN of the latest term in `term_history`.
    pub fn current_term_start_lsn(&self) -> u64 {
        self.term_history.last().map_or(0, |e| e.start_lsn)
    }
}

/// Validate a transition from `current` to `next`, enforcing monotonic epoch, append-only
/// `term_history`, immutable `cluster_id`, and no topology/mode mutation within the same epoch.
pub fn validate_transition(current: &ClusterState, next: &ClusterState) -> io::Result<()> {
    current.validate()?;
    next.validate()?;
    if next.cluster_id != current.cluster_id {
        return Err(invalid_input("cluster_id cannot change across transitions"));
    }
    if next.epoch < current.epoch {
        return Err(invalid_input(format!(
            "cannot regress epoch from {} to {}",
            current.epoch, next.epoch
        )));
    }
    if next.term_history.len() < current.term_history.len()
        || !next.term_history.starts_with(&current.term_history)
    {
        return Err(invalid_input(
            "term_history must be an append-only extension of the prior term_history",
        ));
    }
    if next.epoch == current.epoch {
        if next.term_history != current.term_history {
            return Err(invalid_input(
                "term_history cannot change without advancing epoch",
            ));
        }
        if next.primary != current.primary
            || next.sync_standbys != current.sync_standbys
            || next.mode != current.mode
        {
            return Err(invalid_input(
                "topology or replication mode cannot change without advancing epoch",
            ));
        }
    } else if next.term_history.len() == current.term_history.len() {
        return Err(invalid_input(
            "advancing epoch must append a new term_history entry",
        ));
    }
    Ok(())
}

/// Cluster state paired with its opaque CAS version token (S3 `ETag` or monotonic memory version).
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct VersionedClusterState {
    pub state: ClusterState,
    pub version: String,
}

/// Result of an atomic compare-and-swap operation on [`ConfigStore`].
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum CasOutcome {
    /// The write committed atomically and returned the updated state with its new version token.
    Committed(VersionedClusterState),
    /// Precondition failed (`If-None-Match: *` saw an existing object, or `If-Match` saw a newer ETag).
    Conflict,
}

/// PacificA configuration store abstraction backed by atomic compare-and-swap writes.
pub trait ConfigStore: Send + Sync {
    /// Read the current cluster state and its version token (`ETag`), or `Ok(None)` if uninitialized.
    fn get_state(&self) -> io::Result<Option<VersionedClusterState>>;

    /// Atomically create the initial cluster state (`If-None-Match: *`).
    fn create_initial_state(&self, state: &ClusterState) -> io::Result<CasOutcome>;

    /// Atomically replace the cluster state iff its stored version matches `expected_version`
    /// (`If-Match: <expected_version>`).
    fn cas_state(&self, expected_version: &str, next: &ClusterState) -> io::Result<CasOutcome>;
}

/// [`ConfigStore`] implementation over any [`ObjectStore`] at `{prefix}/ha/state.json` using S3
/// conditional writes (`If-None-Match: *` and `If-Match: <ETag>`).
pub struct S3CasConfigStore {
    store: Arc<dyn ObjectStore>,
    state_key: String,
    observed: Mutex<VecDeque<(String, ClusterState)>>,
}

impl S3CasConfigStore {
    /// Create a config store storing cluster state at `{prefix}/ha/state.json` (or `ha/state.json`
    /// if `prefix` is empty or only slashes).
    pub fn new(store: Arc<dyn ObjectStore>, prefix: &str) -> Self {
        let trimmed = prefix.trim_matches('/');
        let state_key = if trimmed.is_empty() {
            "ha/state.json".to_string()
        } else {
            format!("{trimmed}/ha/state.json")
        };
        Self {
            store,
            state_key,
            observed: Mutex::new(VecDeque::new()),
        }
    }

    /// The exact object key used in the underlying [`ObjectStore`].
    pub fn state_key(&self) -> &str {
        &self.state_key
    }

    fn record_observed(&self, version: &str, state: &ClusterState) {
        let mut observed = self.observed.lock().unwrap_or_else(PoisonError::into_inner);
        if let Some(pos) = observed.iter().position(|(v, _)| v == version) {
            observed.remove(pos);
        }
        if observed.len() >= MAX_OBSERVED_VERSIONS {
            observed.pop_front();
        }
        observed.push_back((version.to_string(), state.clone()));
    }

    fn lookup_observed(&self, version: &str) -> Option<ClusterState> {
        let observed = self.observed.lock().unwrap_or_else(PoisonError::into_inner);
        observed
            .iter()
            .rev()
            .find(|(v, _)| v == version)
            .map(|(_, state)| state.clone())
    }
}

impl ConfigStore for S3CasConfigStore {
    fn get_state(&self) -> io::Result<Option<VersionedClusterState>> {
        let Some((bytes, etag)) = self
            .store
            .get_object_with_etag(&self.state_key)
            .map_err(tier_err_to_io)?
        else {
            return Ok(None);
        };
        let state: ClusterState = serde_json::from_slice(&bytes).map_err(|e| {
            io::Error::new(
                io::ErrorKind::InvalidData,
                format!("invalid cluster state JSON: {e}"),
            )
        })?;
        state.validate()?;
        self.record_observed(&etag, &state);
        Ok(Some(VersionedClusterState {
            state,
            version: etag,
        }))
    }

    fn create_initial_state(&self, state: &ClusterState) -> io::Result<CasOutcome> {
        state.validate()?;
        let bytes = serde_json::to_vec_pretty(state)
            .map_err(|e| io::Error::new(io::ErrorKind::InvalidInput, e.to_string()))?;
        match self
            .store
            .put_object_if_none_match(&self.state_key, &bytes)
            .map_err(tier_err_to_io)?
        {
            CasPutOutcome::Written { etag } => {
                self.record_observed(&etag, state);
                Ok(CasOutcome::Committed(VersionedClusterState {
                    state: state.clone(),
                    version: etag,
                }))
            }
            CasPutOutcome::PreconditionFailed => Ok(CasOutcome::Conflict),
        }
    }

    fn cas_state(&self, expected_version: &str, next: &ClusterState) -> io::Result<CasOutcome> {
        let expected_version = validate_version_token(expected_version)?;
        next.validate()?;
        if let Some(prev) = self.lookup_observed(expected_version) {
            validate_transition(&prev, next)?;
        }
        let bytes = serde_json::to_vec_pretty(next)
            .map_err(|e| io::Error::new(io::ErrorKind::InvalidInput, e.to_string()))?;
        match self
            .store
            .put_object_if_match(&self.state_key, &bytes, expected_version)
            .map_err(tier_err_to_io)?
        {
            CasPutOutcome::Written { etag } => {
                self.record_observed(&etag, next);
                Ok(CasOutcome::Committed(VersionedClusterState {
                    state: next.clone(),
                    version: etag,
                }))
            }
            CasPutOutcome::PreconditionFailed => Ok(CasOutcome::Conflict),
        }
    }
}

/// Parameters for initializing a brand-new PacificA cluster at `epoch = 1`.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct BootstrapParams {
    pub cluster_id: String,
    pub primary: NodeEndpoint,
    pub sync_standbys: Vec<String>,
    pub mode: HaSyncMode,
    pub start_lsn: u64,
    pub now_ms: u64,
    pub lease_ttl_ms: u64,
}

/// Atomically initialize `epoch = 1` via `If-None-Match: *`.
///
/// Returns [`CasOutcome::Conflict`] if another node has already bootstrapped the cluster.
pub fn bootstrap_primary(
    store: &dyn ConfigStore,
    params: BootstrapParams,
) -> io::Result<CasOutcome> {
    if params.lease_ttl_ms == 0 {
        return Err(invalid_input("lease_ttl_ms must be > 0"));
    }
    let lease_until_ms = params
        .now_ms
        .checked_add(params.lease_ttl_ms)
        .ok_or_else(|| invalid_input("lease_until_ms overflow"))?;
    let state = ClusterState {
        cluster_id: params.cluster_id,
        epoch: 1,
        primary: params.primary,
        sync_standbys: params.sync_standbys,
        mode: params.mode,
        term_history: vec![TermHistoryEntry {
            epoch: 1,
            start_lsn: params.start_lsn,
        }],
        lease_until_ms,
    };
    store.create_initial_state(&state)
}

/// Result of a primary attempting to renew its lease in the current epoch.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum LeaseRenewalOutcome {
    /// Lease extended cleanly in the same epoch; contains the new versioned state.
    Renewed(VersionedClusterState),
    /// Another node changed the cluster state (e.g. promoted a new epoch).
    /// The caller MUST immediately self-fence and stop serving primary traffic.
    Fenced,
}

/// Refresh `lease_until_ms` in the same `epoch` via `If-Match`.
///
/// Immediately returns [`LeaseRenewalOutcome::Fenced`] on any CAS conflict (meaning another node
/// advanced the epoch or modified the cluster state).
pub fn renew_primary_lease(
    store: &dyn ConfigStore,
    current: &VersionedClusterState,
    primary_node_id: &str,
    now_ms: u64,
    lease_ttl_ms: u64,
) -> io::Result<LeaseRenewalOutcome> {
    current.state.validate()?;
    if lease_ttl_ms == 0 {
        return Err(invalid_input("lease_ttl_ms must be > 0"));
    }
    if current.state.primary.node_id != primary_node_id {
        return Ok(LeaseRenewalOutcome::Fenced);
    }
    let proposed_until_ms = now_ms
        .checked_add(lease_ttl_ms)
        .ok_or_else(|| invalid_input("lease_until_ms overflow"))?;
    // Never shrink an already-granted lease deadline on minor wall-clock step-back.
    let lease_until_ms = proposed_until_ms.max(current.state.lease_until_ms);

    let mut next = current.state.clone();
    next.lease_until_ms = lease_until_ms;
    validate_transition(&current.state, &next)?;
    match store.cas_state(&current.version, &next)? {
        CasOutcome::Committed(updated) => Ok(LeaseRenewalOutcome::Renewed(updated)),
        CasOutcome::Conflict => Ok(LeaseRenewalOutcome::Fenced),
    }
}

/// Atomically surrender the primary lease in the current epoch (`lease_until_ms = 0`) via
/// `If-Match` for a planned graceful switchover after the local store has been fenced/demoted.
///
/// Standbys immediately observe the expired lease and can promote to `epoch + 1` without waiting
/// for `lease_ttl`.
pub fn surrender_primary_lease(
    store: &dyn ConfigStore,
    current: &VersionedClusterState,
    primary_node_id: &str,
) -> io::Result<LeaseRenewalOutcome> {
    current.state.validate()?;
    if current.state.primary.node_id != primary_node_id {
        return Ok(LeaseRenewalOutcome::Fenced);
    }
    let mut next = current.state.clone();
    next.lease_until_ms = 0;
    validate_transition(&current.state, &next)?;
    match store.cas_state(&current.version, &next)? {
        CasOutcome::Committed(updated) => Ok(LeaseRenewalOutcome::Renewed(updated)),
        CasOutcome::Conflict => Ok(LeaseRenewalOutcome::Fenced),
    }
}

/// Parameters for promoting a standby to `epoch + 1`.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct PromotionParams {
    pub candidate: NodeEndpoint,
    pub sync_standbys: Vec<String>,
    pub mode: HaSyncMode,
    pub standby_flush_lsn: u64,
    pub now_ms: u64,
    pub lease_ttl_ms: u64,
    /// When `true`, allows manual operator promotion even while `now_ms < current.lease_until_ms`.
    pub force: bool,
}

/// Result of a standby attempting to promote to `epoch + 1`.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum PromotionOutcome {
    /// Standby atomically became the new primary at `epoch + 1`.
    Promoted(VersionedClusterState),
    /// Automatic promotion refused because the current primary's lease has not yet expired.
    LeaseNotExpired {
        lease_until_ms: u64,
        remaining_ms: u64,
    },
    /// Another node updated the cluster state concurrently (lost the `If-Match` CAS race).
    Conflict,
}

/// Promote a standby to `epoch + 1` via `If-Match`, appending `(epoch + 1, standby_flush_lsn)`
/// to `term_history`.
///
/// Refuses automatic promotion while `now_ms < current.state.lease_until_ms` unless `params.force`
/// is set for a manual operator failover.
pub fn try_promote_standby(
    store: &dyn ConfigStore,
    current: &VersionedClusterState,
    params: PromotionParams,
) -> io::Result<PromotionOutcome> {
    current.state.validate()?;
    if params.lease_ttl_ms == 0 {
        return Err(invalid_input("lease_ttl_ms must be > 0"));
    }
    if !params.force && params.now_ms < current.state.lease_until_ms {
        return Ok(PromotionOutcome::LeaseNotExpired {
            lease_until_ms: current.state.lease_until_ms,
            remaining_ms: current.state.lease_until_ms - params.now_ms,
        });
    }
    let next_epoch = current
        .state
        .epoch
        .checked_add(1)
        .ok_or_else(|| invalid_input("cluster epoch overflow"))?;
    let lease_until_ms = params
        .now_ms
        .checked_add(params.lease_ttl_ms)
        .ok_or_else(|| invalid_input("lease_until_ms overflow"))?;

    let mut term_history = current.state.term_history.clone();
    term_history.push(TermHistoryEntry {
        epoch: next_epoch,
        start_lsn: params.standby_flush_lsn,
    });

    let next = ClusterState {
        cluster_id: current.state.cluster_id.clone(),
        epoch: next_epoch,
        primary: params.candidate,
        sync_standbys: params.sync_standbys,
        mode: params.mode,
        term_history,
        lease_until_ms,
    };
    validate_transition(&current.state, &next)?;
    match store.cas_state(&current.version, &next)? {
        CasOutcome::Committed(updated) => Ok(PromotionOutcome::Promoted(updated)),
        CasOutcome::Conflict => Ok(PromotionOutcome::Conflict),
    }
}

/// Result of a primary transitioning to [`HaSyncMode::S3WalFallback`].
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum FallbackTransitionOutcome {
    /// Transition committed at `epoch + 1` with empty `sync_standbys` and `HaSyncMode::S3WalFallback`.
    Transitioned(VersionedClusterState),
    /// Another node modified the cluster state concurrently (e.g. standby promoted).
    /// The caller MUST immediately self-fence.
    Fenced,
}

/// Primary drops dead synchronous standbys and advances to `epoch + 1` with
/// `mode = HaSyncMode::S3WalFallback` via `If-Match`.
///
/// Fenced automatically against concurrent standby promotion via `If-Match`.
pub fn transition_to_s3_wal_fallback(
    store: &dyn ConfigStore,
    current: &VersionedClusterState,
    primary_node_id: &str,
    current_lsn: u64,
    now_ms: u64,
    lease_ttl_ms: u64,
) -> io::Result<FallbackTransitionOutcome> {
    current.state.validate()?;
    if lease_ttl_ms == 0 {
        return Err(invalid_input("lease_ttl_ms must be > 0"));
    }
    if current.state.primary.node_id != primary_node_id {
        return Ok(FallbackTransitionOutcome::Fenced);
    }
    let next_epoch = current
        .state
        .epoch
        .checked_add(1)
        .ok_or_else(|| invalid_input("cluster epoch overflow"))?;
    let proposed_until_ms = now_ms
        .checked_add(lease_ttl_ms)
        .ok_or_else(|| invalid_input("lease_until_ms overflow"))?;
    let lease_until_ms = proposed_until_ms.max(current.state.lease_until_ms);

    let mut term_history = current.state.term_history.clone();
    term_history.push(TermHistoryEntry {
        epoch: next_epoch,
        start_lsn: current_lsn,
    });

    let next = ClusterState {
        cluster_id: current.state.cluster_id.clone(),
        epoch: next_epoch,
        primary: current.state.primary.clone(),
        sync_standbys: Vec::new(),
        mode: HaSyncMode::S3WalFallback,
        term_history,
        lease_until_ms,
    };
    validate_transition(&current.state, &next)?;
    match store.cas_state(&current.version, &next)? {
        CasOutcome::Committed(updated) => Ok(FallbackTransitionOutcome::Transitioned(updated)),
        CasOutcome::Conflict => Ok(FallbackTransitionOutcome::Fenced),
    }
}

/// Monotonic-clock self-fencing lease guard held locally by the primary.
///
/// Callers should capture `attempt_started = Instant::now()` **before** issuing the S3 renewal
/// `If-Match` request and pass `attempt_started` into [`Self::new`] or [`Self::record_renewal`]
/// once the request commits. That way HTTP round-trip latency and wall-clock jumps can never
/// overstate remaining lease validity.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct LocalLeaseGuard {
    last_renewed_mono: Instant,
    lease_ttl: Duration,
    safety_margin: Duration,
    fenced: bool,
}

impl LocalLeaseGuard {
    pub fn new(last_renewed_mono: Instant, lease_ttl: Duration, safety_margin: Duration) -> Self {
        Self {
            last_renewed_mono,
            lease_ttl,
            safety_margin,
            fenced: false,
        }
    }

    /// Record a successful lease renewal anchored at the monotonic timestamp taken before the RPC.
    pub fn record_renewal(&mut self, renewed_at_mono: Instant) {
        if !self.fenced && renewed_at_mono > self.last_renewed_mono {
            self.last_renewed_mono = renewed_at_mono;
        }
    }

    /// Record a successful lease renewal bounded by the actual wall-clock extension committed in
    /// `ConfigStore` (`new_lease_until_ms - prev_lease_until_ms`).
    ///
    /// If the primary's wall clock stepped backward and `renew_primary_lease` clamped
    /// `new_lease_until_ms == prev_lease_until_ms`, `last_renewed_mono` does NOT advance, so the
    /// primary still self-fences before standbys observe lease expiry.
    pub fn record_bounded_renewal(
        &mut self,
        renewed_at_mono: Instant,
        prev_lease_until_ms: u64,
        new_lease_until_ms: u64,
    ) {
        if self.fenced {
            return;
        }
        let extended_ms = new_lease_until_ms.saturating_sub(prev_lease_until_ms);
        let max_mono = self
            .last_renewed_mono
            .checked_add(Duration::from_millis(extended_ms))
            .unwrap_or(renewed_at_mono);
        let bounded = renewed_at_mono.min(max_mono);
        if bounded > self.last_renewed_mono {
            self.last_renewed_mono = bounded;
        }
    }

    /// Permanently fence this lease guard (e.g. after a `Fenced` CAS conflict).
    pub fn mark_fenced(&mut self) {
        self.fenced = true;
    }

    pub fn is_fenced(&self) -> bool {
        self.fenced
    }

    pub fn last_renewed_mono(&self) -> Instant {
        self.last_renewed_mono
    }

    pub fn lease_ttl(&self) -> Duration {
        self.lease_ttl
    }

    pub fn safety_margin(&self) -> Duration {
        self.safety_margin
    }

    /// O(1) monotonic check returning `true` iff the primary is still within
    /// `lease_ttl - safety_margin` and has not been fenced.
    pub fn is_lease_valid(&self, now_mono: Instant) -> bool {
        if self.fenced || self.safety_margin >= self.lease_ttl {
            return false;
        }
        let effective_ttl = self.lease_ttl - self.safety_margin;
        now_mono.saturating_duration_since(self.last_renewed_mono) < effective_ttl
    }

    /// Remaining time before this guard requires the primary to self-fence.
    pub fn remaining_safe_duration(&self, now_mono: Instant) -> Duration {
        if self.fenced || self.safety_margin >= self.lease_ttl {
            return Duration::ZERO;
        }
        let effective_ttl = self.lease_ttl - self.safety_margin;
        let elapsed = now_mono.saturating_duration_since(self.last_renewed_mono);
        effective_ttl.saturating_sub(elapsed)
    }
}

fn invalid_input(msg: impl Into<String>) -> io::Error {
    io::Error::new(io::ErrorKind::InvalidInput, msg.into())
}

fn validate_version_token(version: &str) -> io::Result<&str> {
    let trimmed = version.trim();
    if trimmed.is_empty() || trimmed.contains(['\r', '\n']) {
        return Err(invalid_input(
            "expected_version must be a non-empty single-line ETag",
        ));
    }
    Ok(trimmed)
}

fn tier_err_to_io(err: TierError) -> io::Error {
    match err {
        TierError::Io(e) => e,
        TierError::Http { status, body } => {
            io::Error::other(format!("object store HTTP error (status {status}): {body}"))
        }
        other => io::Error::other(other.to_string()),
    }
}
