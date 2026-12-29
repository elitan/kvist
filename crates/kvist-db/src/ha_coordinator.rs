//! Automatic PacificA Failover Coordinator & Degraded `s3-wal-fallback` Orchestration.
//!
//! Coordinates a 2-node (or 1+N) Primary / Standby KvistDB cluster using:
//! - [`crate::ha_lease::ConfigStore`] (`If-Match` / `If-None-Match` CAS epochs & primary leases),
//! - [`crate::ha_lease::LocalLeaseGuard`] (monotonic `Instant` self-fencing immune to wall-clock jumps),
//! - [`crate::replication::ReplicationPrimary`] & [`crate::replication::WalStandbyReplica`] (`KREP` + `KWAL` + `KACK`),
//! - [`crate::ha_wal_fallback::S3WalFallbackStore`] (degraded zero-RPO S3 WAL shipping & recovery).

use std::io;
use std::path::PathBuf;
use std::sync::Arc;
use std::time::{Duration, Instant, SystemTime, UNIX_EPOCH};

use kvist_store::superblock::Superblock;
use kvist_store::{KvistStore, OsFileIo, StoreConfig, StoreError, SuperblockRole};
use serde::{Deserialize, Serialize};
use tokio::net::TcpListener;
use tokio::sync::{Notify, watch};

use crate::ha_lease::{
    BootstrapParams, CasOutcome, ConfigStore, FallbackTransitionOutcome, HaSyncMode,
    LeaseRenewalOutcome, LocalLeaseGuard, NodeEndpoint, PromotionOutcome, PromotionParams,
    VersionedClusterState, bootstrap_primary, renew_primary_lease, surrender_primary_lease,
    transition_to_s3_wal_fallback, try_promote_standby,
};
use crate::ha_wal_fallback::{
    S3WalFallbackHub, S3WalFallbackStore, S3WalTapRegistration, S3WalTermIndex, S3WalUploadOutcome,
    S3WalWatermark, spawn_s3_wal_uploader,
};
use crate::replication::{
    ReplicationClientTls, ReplicationPrimary, ReplicationServerTls, StandbyWatermark,
    WalStandbyFollower, WalStandbyHandle, WalStandbyReplica,
};
use crate::tiering::ObjectStore;

/// Current HA role of a coordinated KvistDB node.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum HaRole {
    Starting,
    Primary,
    Standby,
    Fenced,
    Stopped,
}

/// Desired startup role for [`HaCoordinator::start`].
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum HaInitialRole {
    /// Bootstrap a new cluster at `epoch = 1` as primary (fails if already bootstrapped).
    Primary,
    /// Join an existing cluster as a hot standby following the current primary.
    Standby,
    /// Bootstrap as primary if `ConfigStore` is empty; otherwise join as standby.
    Auto,
}

/// Live observability snapshot of a node's HA coordinator state.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct HaStatus {
    pub node_id: String,
    pub cluster_id: String,
    pub role: HaRole,
    pub term: u64,
    pub primary_id: Option<String>,
    pub primary_pg_addr: Option<String>,
    pub primary_repl_addr: Option<String>,
    pub local_lsn: u64,
    pub standby_caught_up_lsn: u64,
    pub s3_wal_durable_lsn: u64,
    pub degraded_s3_wal: bool,
    pub lease_remaining_ms: u64,
    pub last_error: Option<String>,
}

/// Configuration for [`HaCoordinator`].
#[derive(Clone)]
pub struct HaCoordinatorConfig {
    pub cluster_id: String,
    pub node: NodeEndpoint,
    /// Optional local bind address for `ReplicationPrimary` when it differs from `node.repl_addr`
    /// (e.g. bind `0.0.0.0:5433` while advertising `10.0.0.2:5433` in `ConfigStore`).
    pub repl_bind_addr: Option<String>,
    pub data_dir: PathBuf,
    pub replication_secret: String,
    pub replication_server_tls: Option<ReplicationServerTls>,
    pub replication_client_tls: Option<ReplicationClientTls>,
    pub sync_mode: HaSyncMode,
    pub initial_role: HaInitialRole,
    pub sync_standbys: Vec<String>,
    pub lease_ttl: Duration,
    pub lease_renew_interval: Duration,
    pub lease_safety_margin: Duration,
    pub poll_interval: Duration,
    pub ack_timeout: Duration,
    pub wal_fallback_prefix: String,
    pub auto_failover: bool,
    pub store_config: StoreConfig,
}

impl std::fmt::Debug for HaCoordinatorConfig {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("HaCoordinatorConfig")
            .field("cluster_id", &self.cluster_id)
            .field("node", &self.node)
            .field("data_dir", &self.data_dir)
            .field("sync_mode", &self.sync_mode)
            .field("initial_role", &self.initial_role)
            .field("sync_standbys", &self.sync_standbys)
            .field("lease_ttl", &self.lease_ttl)
            .field("lease_renew_interval", &self.lease_renew_interval)
            .field("lease_safety_margin", &self.lease_safety_margin)
            .field("poll_interval", &self.poll_interval)
            .field("ack_timeout", &self.ack_timeout)
            .field("wal_fallback_prefix", &self.wal_fallback_prefix)
            .field("auto_failover", &self.auto_failover)
            .finish_non_exhaustive()
    }
}

impl HaCoordinatorConfig {
    /// Construct a config with safe defaults (`lease_ttl = 10s`, `renew = 3s`, `safety_margin = 2.5s`,
    /// `poll = 500ms`, `ack_timeout = 2s`, `auto_failover = true`).
    pub fn new(
        cluster_id: impl Into<String>,
        node: NodeEndpoint,
        data_dir: impl Into<PathBuf>,
        initial_role: HaInitialRole,
    ) -> Self {
        let lease_ttl = Duration::from_secs(10);
        Self {
            cluster_id: cluster_id.into(),
            node,
            repl_bind_addr: None,
            data_dir: data_dir.into(),
            replication_secret: String::new(),
            replication_server_tls: None,
            replication_client_tls: None,
            sync_mode: HaSyncMode::S3WalFallback,
            initial_role,
            sync_standbys: Vec::new(),
            lease_ttl,
            lease_renew_interval: Duration::from_secs(3),
            lease_safety_margin: Duration::from_millis(2_500),
            poll_interval: Duration::from_millis(500),
            ack_timeout: Duration::from_secs(2),
            wal_fallback_prefix: String::new(),
            auto_failover: true,
            store_config: StoreConfig::default(),
        }
    }

    fn validate(&self, has_object_store: bool) -> io::Result<()> {
        if self.cluster_id.trim().is_empty() {
            return Err(invalid_input("cluster_id must not be empty"));
        }
        if self.node.node_id.trim().is_empty() {
            return Err(invalid_input("node.node_id must not be empty"));
        }
        if self.lease_ttl.is_zero() {
            return Err(invalid_input("lease_ttl must be > 0"));
        }
        if self.lease_safety_margin >= self.lease_ttl {
            return Err(invalid_input(
                "lease_safety_margin must be strictly less than lease_ttl",
            ));
        }
        let effective_ttl = self.lease_ttl - self.lease_safety_margin;
        if self.lease_renew_interval.is_zero() || self.lease_renew_interval >= effective_ttl {
            return Err(invalid_input(
                "lease_renew_interval must be > 0 and < (lease_ttl - lease_safety_margin)",
            ));
        }
        if self.poll_interval.is_zero() {
            return Err(invalid_input("poll_interval must be > 0"));
        }
        if self.ack_timeout.is_zero() {
            return Err(invalid_input("ack_timeout must be > 0"));
        }
        if self.sync_mode == HaSyncMode::S3WalFallback && !has_object_store {
            return Err(invalid_input(
                "HaSyncMode::S3WalFallback requires an ObjectStore",
            ));
        }
        Ok(())
    }

    fn lease_ttl_ms(&self) -> u64 {
        self.lease_ttl.as_millis().clamp(1, u64::MAX as u128) as u64
    }
}

struct PrimaryResources {
    repl_stop_tx: watch::Sender<bool>,
    repl_task: tokio::task::JoinHandle<()>,
    _s3_tap: Option<S3WalTapRegistration>,
    uploader_stop_tx: Option<watch::Sender<bool>>,
    uploader_task: Option<tokio::task::JoinHandle<()>>,
}

struct StandbyResources {
    stop_tx: watch::Sender<bool>,
    follower: WalStandbyFollower,
    following_primary_id: String,
    following_repl_addr: String,
}

#[derive(Default)]
struct ActiveResources {
    primary: Option<PrimaryResources>,
    standby: Option<StandbyResources>,
}

struct CoordinatorState {
    role: HaRole,
    term: u64,
    cluster_state: Option<VersionedClusterState>,
    lease_guard: Option<LocalLeaseGuard>,
    /// Held ONLY in `Primary` and `Fenced` roles so `WalStandbyFollower` owns `DirLock` in `Standby`.
    primary_store: Option<KvistStore>,
    standby_handle: Option<WalStandbyHandle>,
    standby_watermark: Option<StandbyWatermark>,
    s3_watermark: Option<S3WalWatermark>,
    s3_tap_hub: Option<Arc<S3WalFallbackHub>>,
    /// Non-blocking stop handles so emergency self-fencing stops servers without awaiting locks.
    fast_stop_senders: Vec<watch::Sender<bool>>,
    bound_repl_addr: String,
    degraded_s3_wal: bool,
    last_error: Option<String>,
}

struct InFlightFallback {
    done_rx: watch::Receiver<Option<Result<u64, (io::ErrorKind, String)>>>,
    task: tokio::task::JoinHandle<()>,
}

struct HaCoordinatorInner {
    config: HaCoordinatorConfig,
    config_store: Arc<dyn ConfigStore>,
    fallback_store: Option<S3WalFallbackStore>,
    /// Fast in-memory state lock; NEVER held across `.await` or blocking I/O.
    state: parking_lot::RwLock<CoordinatorState>,
    /// Serializes `ConfigStore` primary CAS mutations (`renew`, `fallback`, `surrender`).
    primary_cas_lock: tokio::sync::Mutex<()>,
    /// Serializes major lifecycle transitions (`promote`, `step_down`, `rejoin`, `shutdown`).
    transition_lock: tokio::sync::Mutex<()>,
    /// Owns spawned replication/standby/uploader tasks.
    resources: tokio::sync::Mutex<ActiveResources>,
    /// Coordinator-owned in-flight `s3-wal-fallback` transition so cancelling a caller's
    /// `wait_commit_durable` future (e.g. PG cancel / `statement_timeout`) never aborts a
    /// `ConfigStore` CAS or pre-fallback drain mid-flight.
    fallback_transition: parking_lot::Mutex<Option<InFlightFallback>>,
    /// Tracks emergency fence tasks spawned by callbacks so `shutdown()`/`crash()` awaits them
    /// and never leaks a `DirLock`.
    emergency_fence_tasks: parking_lot::Mutex<Vec<tokio::task::JoinHandle<()>>>,
    role_notify: Notify,
    status_tx: watch::Sender<HaStatus>,
    shutdown_tx: watch::Sender<bool>,
}

/// Automatic PacificA HA Failover Coordinator for a single KvistDB node.
pub struct HaCoordinator {
    inner: Arc<HaCoordinatorInner>,
    loop_task: parking_lot::Mutex<Option<tokio::task::JoinHandle<()>>>,
}

impl std::fmt::Debug for HaCoordinator {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("HaCoordinator")
            .field("status", &self.status())
            .finish()
    }
}

impl HaCoordinator {
    /// Start an HA coordinator node in the requested [`HaInitialRole`].
    ///
    /// Pass `object_store: Some(...)` to enable `s3-wal-fallback` zero-RPO degraded writes and
    /// failover WAL recovery from S3.
    pub async fn start(
        config: HaCoordinatorConfig,
        config_store: Arc<dyn ConfigStore>,
        object_store: Option<Arc<dyn ObjectStore>>,
    ) -> io::Result<Self> {
        config.validate(object_store.is_some())?;
        let fallback_store = object_store
            .map(|os| S3WalFallbackStore::new(os, &config.wal_fallback_prefix, &config.cluster_id));

        let initial_status = HaStatus {
            node_id: config.node.node_id.clone(),
            cluster_id: config.cluster_id.clone(),
            role: HaRole::Starting,
            term: 0,
            primary_id: None,
            primary_pg_addr: None,
            primary_repl_addr: None,
            local_lsn: 0,
            standby_caught_up_lsn: 0,
            s3_wal_durable_lsn: 0,
            degraded_s3_wal: false,
            lease_remaining_ms: 0,
            last_error: None,
        };
        let (status_tx, _status_rx) = watch::channel(initial_status);
        let (shutdown_tx, shutdown_rx) = watch::channel(false);

        let inner = Arc::new(HaCoordinatorInner {
            config: config.clone(),
            config_store,
            fallback_store,
            state: parking_lot::RwLock::new(CoordinatorState {
                role: HaRole::Starting,
                term: 0,
                cluster_state: None,
                lease_guard: None,
                primary_store: None,
                standby_handle: None,
                standby_watermark: None,
                s3_watermark: None,
                s3_tap_hub: None,
                fast_stop_senders: Vec::new(),
                bound_repl_addr: config.node.repl_addr.clone(),
                degraded_s3_wal: false,
                last_error: None,
            }),
            primary_cas_lock: tokio::sync::Mutex::new(()),
            transition_lock: tokio::sync::Mutex::new(()),
            resources: tokio::sync::Mutex::new(ActiveResources::default()),
            fallback_transition: parking_lot::Mutex::new(None),
            emergency_fence_tasks: parking_lot::Mutex::new(Vec::new()),
            role_notify: Notify::new(),
            status_tx,
            shutdown_tx,
        });

        match config.initial_role {
            HaInitialRole::Primary => {
                inner.bootstrap_as_primary().await?;
            }
            HaInitialRole::Standby => {
                inner.enter_standby_initial().await?;
            }
            HaInitialRole::Auto => {
                let cs = Arc::clone(&inner.config_store);
                let existing = tokio::task::spawn_blocking(move || cs.get_state())
                    .await
                    .map_err(io::Error::other)??;
                if existing.is_none() {
                    match inner.bootstrap_as_primary().await {
                        Ok(()) => {}
                        Err(e) if e.kind() == io::ErrorKind::AlreadyExists => {
                            inner.enter_standby_initial().await?;
                        }
                        Err(e) => return Err(e),
                    }
                } else {
                    inner.enter_standby_initial().await?;
                }
            }
        }

        let loop_inner = Arc::clone(&inner);
        let loop_task = tokio::spawn(async move {
            loop_inner.run_loop(shutdown_rx).await;
        });

        Ok(Self {
            inner,
            loop_task: parking_lot::Mutex::new(Some(loop_task)),
        })
    }

    /// Snapshot the current [`HaStatus`] (with live `lease_remaining_ms` and LSN watermarks).
    pub fn status(&self) -> HaStatus {
        self.inner.snapshot_status()
    }

    /// Subscribe to reactive [`HaStatus`] updates for role, term, and degradation changes.
    pub fn subscribe_status(&self) -> watch::Receiver<HaStatus> {
        self.inner.status_tx.subscribe()
    }

    /// Active [`KvistStore`] handle for this node, if currently initialized.
    ///
    /// Note: callers holding a cloned `KvistStore` keep its `DirLock` alive; release stale
    /// handles after fencing so a rejoining node can perform `KREP` page catch-up cleanly.
    pub fn store(&self) -> Option<KvistStore> {
        let st = self.inner.state.read();
        if let Some(store) = &st.primary_store {
            return Some(store.clone());
        }
        st.standby_handle
            .as_ref()
            .and_then(|h| h.store())
            .map(|arc| (*arc).clone())
    }

    /// Concrete replication listener address bound by this node when serving as primary.
    pub fn repl_addr(&self) -> String {
        self.inner.state.read().bound_repl_addr.clone()
    }

    /// Standby WAL/page durability watermark when this node is serving as primary.
    pub fn standby_watermark(&self) -> Option<StandbyWatermark> {
        self.inner.state.read().standby_watermark.clone()
    }

    /// S3 WAL fallback durability watermark when this node is serving as primary.
    pub fn s3_wal_watermark(&self) -> Option<S3WalWatermark> {
        self.inner.state.read().s3_watermark.clone()
    }

    /// Default end-to-end commit durability timeout used when [`HaCoordinator`] is wired into
    /// [`kvist_wire::CommitDurabilityHook`].
    ///
    /// - In [`HaSyncMode::Strict`], [`Self::wait_commit_durable`] caps the wait at `ack_timeout`.
    /// - In [`HaSyncMode::S3WalFallback`], this leaves headroom beyond `ack_timeout` for the
    ///   atomic `ConfigStore` fallback transition and durable S3 WAL segment upload.
    pub fn commit_durability_timeout(&self) -> Duration {
        let cfg = &self.inner.config;
        cfg.ack_timeout
            .saturating_mul(3)
            .max(cfg.lease_ttl)
            .max(Duration::from_secs(5))
    }

    /// Wait until a locally committed WAL LSN on the primary is durably replicated according to
    /// the active [`HaSyncMode`]:
    /// - `Async`: returns immediately once lease validity is verified.
    /// - `Strict`: waits for standby `KACK` up to `timeout`.
    /// - `S3WalFallback`: waits for standby `KACK` up to `ack_timeout`; on standby outage,
    ///   atomically transitions `ConfigStore` to `epoch + 1` in `S3WalFallback` mode, uploads
    ///   all un-acked WAL frames durably to S3, and waits on [`S3WalWatermark`].
    ///
    /// Never holds any `KvistStore` lock. Fails immediately with [`io::ErrorKind::PermissionDenied`]
    /// if the primary is fenced or its monotonic local lease has expired.
    pub async fn wait_commit_durable(&self, target_lsn: u64, timeout: Duration) -> io::Result<u64> {
        self.inner.wait_commit_durable(target_lsn, timeout).await
    }

    /// Planned zero-downtime primary handoff:
    /// 1. Waits for the standby (or S3 fallback if degraded) to catch up to `store.current_lsn()`.
    /// 2. Demotes the local store to `Standby` so no new writes can commit.
    /// 3. Flushes any last-millisecond concurrent frames to S3 if fallback is configured.
    /// 4. Stops replication serving, fences the local lease guard, and CAS-surrenders the lease
    ///    (`lease_until_ms = 0`) in `ConfigStore` so the standby promotes immediately.
    ///
    /// Returns the final durable LSN handed off by this primary.
    pub async fn step_down(&self, timeout: Duration) -> io::Result<u64> {
        self.inner.step_down(timeout).await
    }

    /// Explicitly promote a standby node to primary at `epoch + 1`.
    ///
    /// When `force == false`, requires the current primary's lease to be expired or surrendered
    /// (`step_down`). When `force == true`, performs an immediate operator promotion.
    /// Returns the new PacificA `term`.
    pub async fn promote(&self, force: bool) -> io::Result<u64> {
        self.inner.try_promote(force).await
    }

    /// Cleanly stop the coordinator loop and all background tasks WITHOUT surrendering the lease.
    /// Safe to call through a shared `Arc<HaCoordinator>` (idempotent).
    pub async fn stop(&self) -> io::Result<()> {
        let _ = self.inner.shutdown_tx.send(true);
        self.inner.role_notify.notify_waiters();
        let task = self.loop_task.lock().take();
        if let Some(task) = task {
            let _ = task.await;
        }
        self.inner.drain_fallback_transition(false).await;
        self.inner.drain_emergency_fence_tasks().await;
        self.inner.stop_all_resources().await;
        {
            let mut st = self.inner.state.write();
            st.role = HaRole::Stopped;
            st.primary_store = None;
            st.standby_handle = None;
            st.standby_watermark = None;
            st.s3_watermark = None;
            st.s3_tap_hub = None;
            st.lease_guard = None;
        }
        self.inner.publish_status();
        Ok(())
    }

    /// Cleanly stop the coordinator loop and all background tasks WITHOUT surrendering the lease.
    pub async fn shutdown(self) -> io::Result<()> {
        self.stop().await
    }

    /// Simulate an abrupt crash (`SIGKILL`): stops all networking/background tasks immediately
    /// without surrendering the primary lease in `ConfigStore`, releasing local handles cleanly.
    pub async fn crash(self) {
        let _ = self.inner.shutdown_tx.send(true);
        self.inner.role_notify.notify_waiters();
        {
            let st = self.inner.state.read();
            for tx in &st.fast_stop_senders {
                let _ = tx.send(true);
            }
        }
        let task = self.loop_task.lock().take();
        if let Some(task) = task {
            task.abort();
            let _ = task.await;
        }
        self.inner.drain_fallback_transition(true).await;
        self.inner.drain_emergency_fence_tasks().await;
        self.inner.stop_all_resources().await;
        {
            let mut st = self.inner.state.write();
            st.role = HaRole::Stopped;
            st.primary_store = None;
            st.standby_handle = None;
            st.standby_watermark = None;
            st.s3_watermark = None;
            st.s3_tap_hub = None;
            st.lease_guard = None;
        }
        self.inner.publish_status();
    }
}

impl Drop for HaCoordinator {
    fn drop(&mut self) {
        let _ = self.inner.shutdown_tx.send(true);
        self.inner.role_notify.notify_waiters();
        {
            let st = self.inner.state.read();
            for tx in &st.fast_stop_senders {
                let _ = tx.send(true);
            }
        }
        if let Some(task) = self.loop_task.get_mut().take() {
            task.abort();
        }
        if let Some(in_flight) = self.inner.fallback_transition.lock().take() {
            in_flight.task.abort();
        }
    }
}

fn ha_durability_err_to_wire(err: io::Error) -> kvist_wire::CommitDurabilityError {
    let sqlstate = match err.kind() {
        io::ErrorKind::PermissionDenied => "25006",
        io::ErrorKind::TimedOut => "57014",
        _ => "58030",
    };
    kvist_wire::CommitDurabilityError::new(sqlstate, err.to_string())
}

impl kvist_wire::CommitDurabilityHook for HaCoordinator {
    fn wait_commit_durable(&self, lsn: u64) -> kvist_wire::CommitDurabilityFuture<'_> {
        let timeout = self.commit_durability_timeout();
        Box::pin(async move {
            self.wait_commit_durable(lsn, timeout)
                .await
                .map(|_| ())
                .map_err(ha_durability_err_to_wire)
        })
    }
}

impl HaCoordinatorInner {
    fn snapshot_status(&self) -> HaStatus {
        let st = self.state.read();
        let (primary_id, primary_pg_addr, primary_repl_addr) = match &st.cluster_state {
            Some(vs) => (
                Some(vs.state.primary.node_id.clone()),
                Some(vs.state.primary.pg_addr.clone()),
                Some(vs.state.primary.repl_addr.clone()),
            ),
            None => (None, None, None),
        };
        let local_lsn = if let Some(store) = &st.primary_store {
            store.current_lsn()
        } else if let Some(h) = &st.standby_handle {
            h.latest_flush_lsn()
        } else {
            0
        };
        let standby_caught_up_lsn = match st.role {
            HaRole::Primary => st
                .standby_watermark
                .as_ref()
                .map_or(0, StandbyWatermark::durable_flush_lsn),
            HaRole::Standby => st
                .standby_handle
                .as_ref()
                .map_or(0, WalStandbyHandle::latest_flush_lsn),
            _ => 0,
        };
        let s3_wal_durable_lsn = st
            .s3_watermark
            .as_ref()
            .map_or(0, S3WalWatermark::durable_lsn);
        let lease_remaining_ms = if st.role == HaRole::Primary {
            st.lease_guard.map_or(0, |g| {
                g.remaining_safe_duration(Instant::now())
                    .as_millis()
                    .min(u64::MAX as u128) as u64
            })
        } else {
            0
        };
        HaStatus {
            node_id: self.config.node.node_id.clone(),
            cluster_id: self.config.cluster_id.clone(),
            role: st.role,
            term: st.term,
            primary_id,
            primary_pg_addr,
            primary_repl_addr,
            local_lsn,
            standby_caught_up_lsn,
            s3_wal_durable_lsn,
            degraded_s3_wal: st.degraded_s3_wal,
            lease_remaining_ms,
            last_error: st.last_error.clone(),
        }
    }

    fn publish_status(&self) {
        let snap = self.snapshot_status();
        self.status_tx.send_if_modified(|cur| {
            if *cur != snap {
                *cur = snap;
                true
            } else {
                false
            }
        });
    }

    fn is_primary_lease_valid(&self, expected_term: u64) -> bool {
        let st = self.state.read();
        st.role == HaRole::Primary
            && st.term == expected_term
            && st
                .lease_guard
                .is_some_and(|g| g.is_lease_valid(Instant::now()))
    }

    fn local_fence_deadline(&self) -> Option<Instant> {
        let st = self.state.read();
        if st.role != HaRole::Primary {
            return None;
        }
        let guard = st.lease_guard?;
        if guard.is_fenced() {
            return Some(Instant::now());
        }
        let effective = guard.lease_ttl().saturating_sub(guard.safety_margin());
        Some(guard.last_renewed_mono() + effective)
    }

    async fn bind_repl_listener(&self) -> io::Result<(TcpListener, String)> {
        let bind_addr = self
            .config
            .repl_bind_addr
            .as_deref()
            .unwrap_or(&self.config.node.repl_addr);
        let listener = TcpListener::bind(bind_addr).await?;
        let local = listener.local_addr()?;
        if self.config.replication_secret.is_empty() && !local.ip().is_loopback() {
            return Err(io::Error::new(
                io::ErrorKind::PermissionDenied,
                "non-loopback HA replication listener requires a non-empty replication_secret",
            ));
        }
        let advertised = if self.config.repl_bind_addr.is_some()
            && !self.config.node.repl_addr.trim().is_empty()
            && !self.config.node.repl_addr.ends_with(":0")
        {
            self.config.node.repl_addr.clone()
        } else if let Some(host) = self.config.node.repl_addr.strip_suffix(":0")
            && self.config.repl_bind_addr.is_some()
            && !host.is_empty()
        {
            format!("{host}:{}", local.port())
        } else if local.ip().is_unspecified() {
            let ip: std::net::IpAddr = match local.ip() {
                std::net::IpAddr::V4(_) => std::net::Ipv4Addr::LOCALHOST.into(),
                std::net::IpAddr::V6(_) => std::net::Ipv6Addr::LOCALHOST.into(),
            };
            std::net::SocketAddr::new(ip, local.port()).to_string()
        } else {
            local.to_string()
        };
        Ok((listener, advertised))
    }

    async fn bootstrap_as_primary(self: &Arc<Self>) -> io::Result<()> {
        let data_dir = self.config.data_dir.clone();
        let store_cfg = self.config.store_config.clone();
        let store = tokio::task::spawn_blocking(move || {
            std::fs::create_dir_all(&data_dir)?;
            KvistStore::open(&data_dir, store_cfg).map_err(store_err_to_io)
        })
        .await
        .map_err(io::Error::other)??;

        let (listener, bound_repl_addr) = self.bind_repl_listener().await?;
        let mut primary_ep = self.config.node.clone();
        primary_ep.repl_addr = bound_repl_addr.clone();

        let start_lsn = store.current_lsn();
        let attempt_mono = Instant::now();
        let params = BootstrapParams {
            cluster_id: self.config.cluster_id.clone(),
            primary: primary_ep,
            sync_standbys: self.config.sync_standbys.clone(),
            mode: self.config.sync_mode,
            start_lsn,
            now_ms: unix_now_ms(),
            lease_ttl_ms: self.config.lease_ttl_ms(),
        };
        let cs = Arc::clone(&self.config_store);
        let outcome = tokio::task::spawn_blocking(move || bootstrap_primary(&*cs, params))
            .await
            .map_err(io::Error::other)??;

        let versioned = match outcome {
            CasOutcome::Committed(v) => v,
            CasOutcome::Conflict => {
                return Err(io::Error::new(
                    io::ErrorKind::AlreadyExists,
                    "cluster already bootstrapped in ConfigStore",
                ));
            }
        };

        let epoch = versioned.state.epoch;
        let candidate_guard = LocalLeaseGuard::new(
            attempt_mono,
            self.config.lease_ttl,
            self.config.lease_safety_margin,
        );
        if !candidate_guard.is_lease_valid(Instant::now()) {
            let cs_sur = Arc::clone(&self.config_store);
            let nid = self.config.node.node_id.clone();
            let ver = versioned.clone();
            let _ =
                tokio::task::spawn_blocking(move || surrender_primary_lease(&*cs_sur, &ver, &nid))
                    .await;
            let _ =
                tokio::task::spawn_blocking(move || fence_store_until_fenced(store, epoch)).await;
            return Err(denied(
                "bootstrap lease expired locally before promoting primary",
            ));
        }

        let promote_store = store.clone();
        tokio::task::spawn_blocking(move || promote_store.promote_to_primary(epoch))
            .await
            .map_err(io::Error::other)?
            .map_err(store_err_to_io)?;

        self.activate_primary_state(store, listener, bound_repl_addr, versioned, attempt_mono)
            .await
    }

    async fn activate_primary_state(
        self: &Arc<Self>,
        store: KvistStore,
        listener: TcpListener,
        bound_repl_addr: String,
        versioned: VersionedClusterState,
        lease_started_mono: Instant,
    ) -> io::Result<()> {
        let epoch = versioned.state.epoch;
        let lease_guard = LocalLeaseGuard::new(
            lease_started_mono,
            self.config.lease_ttl,
            self.config.lease_safety_margin,
        );
        if !lease_guard.is_lease_valid(Instant::now()) {
            let _ = self
                .fail_promotion_after_cas(
                    store,
                    &versioned,
                    "primary lease expired locally before activation".into(),
                )
                .await;
            return Err(denied("primary lease expired locally before activation"));
        }

        let degraded = versioned.state.mode == HaSyncMode::S3WalFallback
            && versioned.state.sync_standbys.is_empty();

        // Build ReplicationPrimary and tap before spawning.
        let mut repl_srv = ReplicationPrimary::new(store.clone())
            .with_secret(&self.config.replication_secret)
            .with_ack_timeout(self.config.ack_timeout);
        if let Some(tls) = &self.config.replication_server_tls {
            repl_srv = repl_srv.with_tls(tls)?;
        }
        let standby_wm = repl_srv.standby_watermark();
        let (repl_stop_tx, repl_stop_rx) = watch::channel(false);
        let repl_task = tokio::spawn(async move {
            if let Err(e) = repl_srv.serve(listener, repl_stop_rx).await {
                tracing::warn!(error = %e, "HA ReplicationPrimary exited with error");
            }
        });

        let s3_wm = S3WalWatermark::new();
        let s3_tap = self
            .fallback_store
            .as_ref()
            .map(|_| S3WalTapRegistration::register(store.clone()));
        let s3_tap_hub = s3_tap.as_ref().map(S3WalTapRegistration::hub);

        let initial_lsn = store.current_lsn();
        if degraded {
            // Commits already present on this newly promoted/bootstrapped primary at `initial_lsn`
            // are already durable; seed the baseline so `step_down()` or waiters at `<= initial_lsn`
            // do not stall waiting for an upload that will never occur.
            s3_wm.seed_durable(epoch, initial_lsn);
        }

        let mut fast_stops = vec![repl_stop_tx.clone()];
        let (uploader_stop_tx, uploader_task) = if degraded {
            if let (Some(fb), Some(hub)) = (&self.fallback_store, &s3_tap_hub) {
                let (up_tx, up_rx) = watch::channel(false);
                fast_stops.push(up_tx.clone());
                let up_task = self.spawn_uploader_for_term(
                    store.clone(),
                    Arc::clone(hub),
                    fb.clone(),
                    epoch,
                    initial_lsn,
                    None,
                    s3_wm.clone(),
                    up_rx,
                );
                (Some(up_tx), Some(up_task))
            } else {
                (None, None)
            }
        } else {
            (None, None)
        };

        {
            let mut res = self.resources.lock().await;
            res.primary = Some(PrimaryResources {
                repl_stop_tx,
                repl_task,
                _s3_tap: s3_tap,
                uploader_stop_tx,
                uploader_task,
            });
        }

        {
            let mut st = self.state.write();
            st.role = HaRole::Primary;
            st.term = epoch;
            st.cluster_state = Some(versioned);
            st.lease_guard = Some(lease_guard);
            st.primary_store = Some(store);
            st.standby_handle = None;
            st.standby_watermark = Some(standby_wm);
            st.s3_watermark = Some(s3_wm);
            st.s3_tap_hub = s3_tap_hub;
            st.fast_stop_senders = fast_stops;
            st.bound_repl_addr = bound_repl_addr;
            st.degraded_s3_wal = degraded;
            st.last_error = None;
        }
        self.publish_status();
        self.role_notify.notify_waiters();
        Ok(())
    }

    #[allow(clippy::too_many_arguments)]
    fn spawn_uploader_for_term(
        self: &Arc<Self>,
        store: KvistStore,
        hub: Arc<S3WalFallbackHub>,
        fb: S3WalFallbackStore,
        upload_term: u64,
        start_after_lsn: u64,
        initial_cached_index: Option<(S3WalTermIndex, String)>,
        watermark: S3WalWatermark,
        shutdown: watch::Receiver<bool>,
    ) -> tokio::task::JoinHandle<()> {
        let inner_check = Arc::clone(self);
        let inner_fence = Arc::clone(self);
        spawn_s3_wal_uploader(
            store,
            hub,
            fb,
            upload_term,
            start_after_lsn,
            initial_cached_index,
            watermark,
            move || inner_check.is_primary_lease_valid(upload_term),
            move |fenced_term| {
                inner_fence.trigger_emergency_fence(fenced_term);
            },
            shutdown,
        )
    }

    /// Synchronously fences in-memory lease guards, watermarks, and replication/uploader stop
    /// flags, then spawns a tracked task to run `store.fence(fenced_term)` before publishing
    /// `HaRole::Fenced`.
    ///
    /// Safe to call from any context without risking deadlock with `transition_lock` or `primary_cas_lock`.
    fn trigger_emergency_fence(self: &Arc<Self>, fenced_term: u64) {
        {
            let mut st = self.state.write();
            let ft = st.term.max(fenced_term);
            if let Some(g) = st.lease_guard.as_mut() {
                g.mark_fenced();
            }
            if let Some(wm) = &st.standby_watermark {
                wm.mark_fenced(ft);
            }
            if let Some(s3_wm) = &st.s3_watermark {
                s3_wm.mark_fenced(ft);
            }
            for tx in &st.fast_stop_senders {
                let _ = tx.send(true);
            }
            st.term = ft;
        }
        let inner = Arc::clone(self);
        let handle = tokio::spawn(async move {
            inner.fence_primary_and_drain(fenced_term).await;
        });
        let mut tasks = self.emergency_fence_tasks.lock();
        tasks.retain(|h| !h.is_finished());
        tasks.push(handle);
    }

    async fn drain_emergency_fence_tasks(&self) {
        let handles: Vec<_> = std::mem::take(&mut *self.emergency_fence_tasks.lock());
        for h in handles {
            let _ = h.await;
        }
    }

    /// Fence the primary, durably persist `store.fence(...)` (retrying if a concurrent term bump
    /// advanced `store.term()` so `store` is NEVER left writable) BEFORE publishing `HaRole::Fenced`,
    /// and stop replication/uploader servers.
    async fn fence_primary_and_drain(self: &Arc<Self>, fenced_term: u64) {
        let (store_opt, ft) = {
            let mut st = self.state.write();
            let ft = st.term.max(fenced_term);
            if let Some(g) = st.lease_guard.as_mut() {
                g.mark_fenced();
            }
            if let Some(wm) = &st.standby_watermark {
                wm.mark_fenced(ft);
            }
            if let Some(s3_wm) = &st.s3_watermark {
                s3_wm.mark_fenced(ft);
            }
            for tx in &st.fast_stop_senders {
                let _ = tx.send(true);
            }
            st.term = ft;
            (st.primary_store.clone(), ft)
        };

        let final_ft = if let Some(store) = store_opt {
            tokio::task::spawn_blocking(move || fence_store_until_fenced(store, ft))
                .await
                .unwrap_or(ft)
        } else {
            ft
        };

        {
            let mut st = self.state.write();
            if st.role != HaRole::Stopped {
                st.role = HaRole::Fenced;
            }
            st.term = st.term.max(final_ft);
        }
        self.publish_status();
        self.role_notify.notify_waiters();
        self.stop_primary_resources().await;
    }

    async fn fail_promotion_after_cas(
        self: &Arc<Self>,
        store: KvistStore,
        promoted_state: &VersionedClusterState,
        reason: String,
    ) {
        let new_epoch = promoted_state.state.epoch;
        let fence_store = store.clone();
        let final_ft =
            tokio::task::spawn_blocking(move || fence_store_until_fenced(fence_store, new_epoch))
                .await
                .unwrap_or(new_epoch);
        let cs = Arc::clone(&self.config_store);
        let nid = self.config.node.node_id.clone();
        let ver = promoted_state.clone();
        let _ =
            tokio::task::spawn_blocking(move || surrender_primary_lease(&*cs, &ver, &nid)).await;
        {
            let mut st = self.state.write();
            if st.role != HaRole::Stopped {
                st.role = HaRole::Fenced;
            }
            st.term = st.term.max(final_ft);
            st.primary_store = Some(store);
            st.last_error = Some(reason);
        }
        self.publish_status();
        self.role_notify.notify_waiters();
    }

    async fn stop_primary_resources(&self) {
        let prim = self.resources.lock().await.primary.take();
        if let Some(p) = prim {
            let _ = p.repl_stop_tx.send(true);
            if let Some(tx) = p.uploader_stop_tx {
                let _ = tx.send(true);
            }
            let _ = p.repl_task.await;
            if let Some(task) = p.uploader_task {
                let _ = task.await;
            }
            drop(p._s3_tap);
        }
    }

    async fn stop_standby_resources(&self) -> Option<KvistStore> {
        let s = self.resources.lock().await.standby.take()?;
        let _ = s.stop_tx.send(true);
        let _ = s.follower.join().await;
        // Take the open store from standby_handle (if any) AFTER follower task has exited so only
        // one handle owns `DirLock` if we promote in place!
        let handle = self.state.write().standby_handle.take();
        handle.and_then(|h| h.store().map(|arc| (*arc).clone()))
    }

    async fn stop_all_resources(&self) {
        self.stop_primary_resources().await;
        let _ = self.stop_standby_resources().await;
    }

    async fn enter_standby_initial(self: &Arc<Self>) -> io::Result<()> {
        let _tx_guard = self.transition_lock.lock().await;
        let cs = Arc::clone(&self.config_store);
        let state_opt = tokio::task::spawn_blocking(move || cs.get_state())
            .await
            .map_err(io::Error::other)??;

        {
            let mut st = self.state.write();
            st.role = HaRole::Standby;
            if let Some(v) = &state_opt {
                st.term = v.state.epoch;
                st.degraded_s3_wal =
                    v.state.mode == HaSyncMode::S3WalFallback && v.state.sync_standbys.is_empty();
                st.cluster_state = Some(v.clone());
            }
        }

        if let Some(versioned) = state_opt
            && versioned.state.primary.node_id != self.config.node.node_id
        {
            self.start_or_retarget_standby_locked(&versioned, false, &[HaRole::Standby])
                .await?;
        }
        self.publish_status();
        Ok(())
    }

    /// Caller MUST hold `self.transition_lock`.
    async fn start_or_retarget_standby_locked(
        self: &Arc<Self>,
        versioned: &VersionedClusterState,
        force_initial_page_sync: bool,
        allowed_roles: &[HaRole],
    ) -> io::Result<()> {
        // Verify role and monotonicity under `transition_lock` so a stale ConfigStore poll in
        // `run_standby_tick` can NEVER overwrite a freshly promoted `Primary` back to `Standby`.
        {
            let st = self.state.read();
            if !allowed_roles.contains(&st.role) {
                return Ok(());
            }
            if st.role == HaRole::Standby && versioned.state.epoch < st.term {
                return Ok(());
            }
        }

        let target_id = versioned.state.primary.node_id.clone();
        let target_addr = versioned.state.primary.repl_addr.clone();

        // Already following this exact primary endpoint?
        {
            let res = self.resources.lock().await;
            if let Some(s) = &res.standby
                && !force_initial_page_sync
                && s.following_primary_id == target_id
                && s.following_repl_addr == target_addr
            {
                return Ok(());
            }
        }

        // Stop any existing follower before touching `data_dir`.
        let prev_store = self.stop_standby_resources().await;
        drop(prev_store);

        // Inspect on-disk superblock (when `kvist.data` exists) to detect a crashed old primary
        // restarting with `HaInitialRole::Auto`/`Standby` or a diverged local tail: those MUST
        // force an authoritative `KREP` 4KB page sync rather than streaming `KWAL` on top of
        // diverged local WAL records!
        let mut effective_force = force_initial_page_sync;
        let data_path = self.config.data_dir.join("kvist.data");
        if !effective_force && data_path.exists() {
            let check_dir = self.config.data_dir.clone();
            let check_cfg = self.config.store_config.clone();
            let target_epoch = versioned.state.epoch;
            let term_start_lsn = versioned.state.current_term_start_lsn();
            let needs_page_sync = tokio::task::spawn_blocking(move || -> bool {
                let sb_opt = OsFileIo::open_read_only(check_dir.join("kvist.data"))
                    .ok()
                    .and_then(|io| Superblock::load_latest(&io).ok().flatten());
                match sb_opt {
                    Some(sb) if sb.role != SuperblockRole::Standby => true,
                    Some(sb) if sb.term < target_epoch => {
                        match KvistStore::open(&check_dir, check_cfg) {
                            Ok(s) => !s.role().is_standby() || s.current_lsn() > term_start_lsn,
                            Err(_) => true,
                        }
                    }
                    _ => false,
                }
            })
            .await
            .unwrap_or(true);
            if needs_page_sync {
                effective_force = true;
            }
        }

        // On standby startup/reconnect in `s3-wal-fallback` mode (when NOT forcing page sync),
        // replay any already-published S3 WAL fallback segments before resuming `KWAL` streaming!
        if !effective_force
            && versioned.state.mode == HaSyncMode::S3WalFallback
            && let Some(fb) = self.fallback_store.clone()
            && data_path.exists()
        {
            let data_dir = self.config.data_dir.clone();
            let store_cfg = self.config.store_config.clone();
            let history_terms: Vec<u64> = versioned
                .state
                .term_history
                .iter()
                .map(|e| e.epoch)
                .collect();
            let replay_res = tokio::task::spawn_blocking(move || -> io::Result<()> {
                let store = KvistStore::open(&data_dir, store_cfg).map_err(store_err_to_io)?;
                if store.role().is_standby() {
                    let min_t = store.term().max(1);
                    let terms: Vec<u64> =
                        history_terms.into_iter().filter(|&t| t >= min_t).collect();
                    let _ = fb.replay_terms(&store, &terms, None)?;
                }
                Ok(())
            })
            .await;
            if let Ok(Err(e)) = replay_res {
                tracing::debug!(
                    error = %e,
                    "unsealed S3 WAL catch-up on standby reconnect skipped; falling back to replication"
                );
            }
        }

        let mut replica = WalStandbyReplica::from_url(&target_addr, &self.config.data_dir)?
            .with_secret(&self.config.replication_secret)
            .with_store_config(self.config.store_config.clone())
            .with_force_initial_page_sync(effective_force);
        if effective_force {
            replica = replica.with_min_term(versioned.state.epoch);
        }
        if let Some(tls) = &self.config.replication_client_tls {
            replica = replica.with_tls(tls)?;
        }

        let (stop_tx, stop_rx) = watch::channel(false);
        let follower = replica.spawn_follower(self.config.poll_interval, stop_rx);
        let handle = follower.handle();

        {
            let mut res = self.resources.lock().await;
            res.standby = Some(StandbyResources {
                stop_tx: stop_tx.clone(),
                follower,
                following_primary_id: target_id,
                following_repl_addr: target_addr,
            });
        }
        {
            let mut st = self.state.write();
            st.role = HaRole::Standby;
            st.term = versioned.state.epoch;
            st.cluster_state = Some(versioned.clone());
            st.standby_handle = Some(handle);
            st.fast_stop_senders = vec![stop_tx];
            st.degraded_s3_wal = versioned.state.mode == HaSyncMode::S3WalFallback
                && versioned.state.sync_standbys.is_empty();
            st.last_error = None;
        }
        self.publish_status();
        Ok(())
    }

    async fn wait_commit_durable(
        self: &Arc<Self>,
        target_lsn: u64,
        timeout: Duration,
    ) -> io::Result<u64> {
        let started = Instant::now();
        let (term, mode, degraded, standby_wm, s3_wm) = {
            let st = self.state.read();
            if st.role != HaRole::Primary {
                return Err(denied("node is not primary"));
            }
            if !st
                .lease_guard
                .is_some_and(|g| g.is_lease_valid(Instant::now()))
            {
                drop(st);
                let cur_term = self.state.read().term;
                self.trigger_emergency_fence(cur_term);
                return Err(denied("primary local lease expired; self-fenced"));
            }
            let mode = st
                .cluster_state
                .as_ref()
                .map_or(self.config.sync_mode, |v| v.state.mode);
            (
                st.term,
                mode,
                st.degraded_s3_wal,
                st.standby_watermark.clone(),
                st.s3_watermark.clone(),
            )
        };

        match mode {
            HaSyncMode::Async => Ok(target_lsn),
            HaSyncMode::Strict => {
                let wm = standby_wm.ok_or_else(|| denied("standby watermark unavailable"))?;
                wm.wait_for_lsn(term, target_lsn, timeout.min(self.config.ack_timeout))
                    .await
            }
            HaSyncMode::S3WalFallback => {
                if degraded {
                    let s3 = s3_wm.ok_or_else(|| denied("S3 WAL watermark unavailable"))?;
                    return s3.wait_for_lsn(term, target_lsn, timeout).await;
                }

                // Happy path: wait for synchronous standby `KACK` up to `ack_timeout`, but wake
                // immediately if a concurrent writer activates `s3-wal-fallback` or the primary is
                // fenced so concurrent connections never stall for an extra `ack_timeout`.
                let wm = standby_wm.ok_or_else(|| denied("standby watermark unavailable"))?;
                let first_wait = self.config.ack_timeout.min(timeout);
                let first_deadline = started + first_wait;
                let mut transitioned_elsewhere = false;
                loop {
                    let role_changed = self.role_notify.notified();
                    tokio::pin!(role_changed);
                    role_changed.as_mut().enable();
                    {
                        let st = self.state.read();
                        if st.role != HaRole::Primary {
                            return Err(denied("node is not primary"));
                        }
                        if st.degraded_s3_wal {
                            transitioned_elsewhere = true;
                            break;
                        }
                    }
                    let rem = first_deadline.saturating_duration_since(Instant::now());
                    if rem.is_zero() {
                        break;
                    }
                    tokio::select! {
                        res = wm.wait_for_lsn(term, target_lsn, rem) => {
                            match res {
                                Ok(lsn) => return Ok(lsn),
                                Err(e) if e.kind() == io::ErrorKind::TimedOut => break,
                                Err(e) => return Err(e),
                            }
                        }
                        () = &mut role_changed => continue,
                    }
                }

                // Standby missed `ack_timeout` (or another writer already triggered fallback) ->
                // run the transition in a cancel-safe coordinator-owned task so client cancels or
                // `statement_timeout` never abort a `ConfigStore` CAS mid-flight!
                let new_term = if transitioned_elsewhere {
                    let st = self.state.read();
                    if st.role != HaRole::Primary {
                        return Err(denied("node is not primary"));
                    }
                    st.term
                } else {
                    self.enter_s3_wal_fallback_cancel_safe().await?
                };
                let remaining = timeout.saturating_sub(started.elapsed());
                if remaining.is_zero() {
                    return Err(io::Error::new(
                        io::ErrorKind::TimedOut,
                        "timed out waiting for S3 WAL fallback durability after transition",
                    ));
                }
                let s3 = self
                    .state
                    .read()
                    .s3_watermark
                    .clone()
                    .ok_or_else(|| denied("S3 WAL watermark unavailable"))?;
                s3.wait_for_lsn(new_term, target_lsn, remaining).await
            }
        }
    }

    async fn drain_fallback_transition(&self, abort: bool) {
        let in_flight = self.fallback_transition.lock().take();
        if let Some(f) = in_flight {
            if abort {
                f.task.abort();
            }
            let _ = f.task.await;
        }
    }

    /// Cancel-safe wrapper around [`Self::enter_s3_wal_fallback`]: executes the transition on a
    /// coordinator-owned task so dropping a caller's `wait_commit_durable` future (e.g. PG cancel
    /// or `statement_timeout`) never leaves `ConfigStore` at `epoch + 1` with stale local state.
    async fn enter_s3_wal_fallback_cancel_safe(self: &Arc<Self>) -> io::Result<u64> {
        {
            let st = self.state.read();
            if st.role != HaRole::Primary {
                return Err(denied("cannot transition to s3-wal-fallback: not primary"));
            }
            if st.degraded_s3_wal {
                return Ok(st.term);
            }
        }
        let mut done_rx = {
            let mut slot = self.fallback_transition.lock();
            if let Some(in_flight) = slot.as_ref()
                && !in_flight.task.is_finished()
            {
                in_flight.done_rx.clone()
            } else {
                // Re-check under `fallback_transition` lock in case the previous task just finished.
                {
                    let st = self.state.read();
                    if st.role != HaRole::Primary {
                        return Err(denied("cannot transition to s3-wal-fallback: not primary"));
                    }
                    if st.degraded_s3_wal {
                        return Ok(st.term);
                    }
                }
                let (done_tx, done_rx) = watch::channel(None);
                let inner = Arc::clone(self);
                let task = tokio::spawn(async move {
                    let outcome = match inner.enter_s3_wal_fallback().await {
                        Ok(epoch) => Ok(epoch),
                        Err(e) => Err((e.kind(), e.to_string())),
                    };
                    let _ = done_tx.send(Some(outcome));
                });
                *slot = Some(InFlightFallback {
                    done_rx: done_rx.clone(),
                    task,
                });
                done_rx
            }
        };
        loop {
            if let Some(res) = done_rx.borrow_and_update().clone() {
                return res.map_err(|(kind, msg)| io::Error::new(kind, msg));
            }
            if done_rx.changed().await.is_err() {
                return Err(denied("s3-wal-fallback transition aborted"));
            }
        }
    }

    async fn enter_s3_wal_fallback(self: &Arc<Self>) -> io::Result<u64> {
        let _cas_guard = self.primary_cas_lock.lock().await;

        let (current_state, store, standby_wm, s3_wm, s3_hub, deadline) = {
            let st = self.state.read();
            if st.role != HaRole::Primary {
                return Err(denied("cannot transition to s3-wal-fallback: not primary"));
            }
            if st.degraded_s3_wal {
                return Ok(st.term);
            }
            let guard = st
                .lease_guard
                .ok_or_else(|| denied("primary missing local lease guard"))?;
            if !guard.is_lease_valid(Instant::now()) {
                let ft = st.term;
                drop(st);
                self.trigger_emergency_fence(ft);
                return Err(denied("primary local lease expired before s3-wal-fallback"));
            }
            let effective = guard.lease_ttl().saturating_sub(guard.safety_margin());
            let deadline = guard.last_renewed_mono() + effective;
            let cs = st
                .cluster_state
                .clone()
                .ok_or_else(|| denied("missing cluster state"))?;
            let store = st
                .primary_store
                .clone()
                .ok_or_else(|| denied("missing primary store"))?;
            let standby_wm = st
                .standby_watermark
                .clone()
                .ok_or_else(|| denied("missing standby watermark"))?;
            let s3_wm = st
                .s3_watermark
                .clone()
                .ok_or_else(|| denied("missing S3 watermark"))?;
            let s3_hub = st
                .s3_tap_hub
                .clone()
                .ok_or_else(|| denied("missing S3 WAL tap hub"))?;
            (cs, store, standby_wm, s3_wm, s3_hub, deadline)
        };

        let fb = self
            .fallback_store
            .clone()
            .ok_or_else(|| invalid_input("s3-wal-fallback requires ObjectStore"))?;

        // Snapshot the highest LSN already durably confirmed on the standby BEFORE bumping epoch
        // so the S3 uploader ships EVERY subsequent WAL frame (including pre-transition frames!).
        let start_after_lsn = standby_wm.durable_flush_lsn();
        let history_start_lsn = start_after_lsn.max(current_state.state.current_term_start_lsn());

        let attempt_mono = Instant::now();
        let cs = Arc::clone(&self.config_store);
        let node_id = self.config.node.node_id.clone();
        let lease_ttl_ms = self.config.lease_ttl_ms();
        let cas_current = current_state.clone();
        let mut cas_task = tokio::task::spawn_blocking(move || {
            transition_to_s3_wal_fallback(
                &*cs,
                &cas_current,
                &node_id,
                history_start_lsn,
                unix_now_ms(),
                lease_ttl_ms,
            )
        });

        let cas_res = tokio::select! {
            biased;
            _ = tokio::time::sleep_until(tokio::time::Instant::from_std(deadline)) => {
                self.fence_primary_and_drain(current_state.state.epoch).await;
                return Err(denied("primary lease expired while transitioning to s3-wal-fallback"));
            }
            res = &mut cas_task => res.map_err(io::Error::other)??,
        };

        let updated = match cas_res {
            FallbackTransitionOutcome::Transitioned(v) => v,
            FallbackTransitionOutcome::Fenced => {
                self.fence_primary_and_drain(current_state.state.epoch)
                    .await;
                return Err(denied(
                    "CAS conflict transitioning to s3-wal-fallback; primary self-fenced",
                ));
            }
        };

        // Guard against emergency fencing that fired while the CAS RPC was in flight.
        {
            let st = self.state.read();
            if st.role != HaRole::Primary || st.lease_guard.is_none_or(|g| g.is_fenced()) {
                return Err(denied(
                    "primary was fenced during s3-wal-fallback transition",
                ));
            }
        }

        let new_epoch = updated.state.epoch;
        let prev_lease_until_ms = current_state.state.lease_until_ms;
        let new_lease_until_ms = updated.state.lease_until_ms;

        struct PreFallbackDrain {
            cursor_lsn: u64,
            max_commit_id: u64,
            total_frames: u64,
            cached_index: Option<(S3WalTermIndex, String)>,
            was_fenced: bool,
        }

        // Drain & upload ALL un-acked WAL frames (`start_after_lsn + 1 ..= current_lsn`) to S3
        // BEFORE calling `store.promote_to_primary(new_epoch)` (which checkpoints and truncates
        // `kvist.wal`), so even a burst exceeding the in-memory ring buffer can never lose frames!
        let drain_store = store.clone();
        let drain_hub = Arc::clone(&s3_hub);
        let drain_fb = fb.clone();
        let mut drain_task = tokio::task::spawn_blocking(
            move || -> io::Result<PreFallbackDrain> {
                let mut cursor = start_after_lsn;
                let mut cached_idx: Option<(S3WalTermIndex, String)> = None;
                let mut total_frames = 0u64;
                let mut max_cid = 0u64;
                loop {
                    let Some(batch) = drain_hub.frames_after(&drain_store, cursor)? else {
                        return Err(io::Error::new(
                            io::ErrorKind::InvalidData,
                            format!(
                                "s3-wal-fallback cannot read contiguous WAL frames after lsn {cursor}"
                            ),
                        ));
                    };
                    if batch.is_empty() {
                        break;
                    }
                    match drain_fb.upload_batch(new_epoch, &batch, &mut cached_idx)? {
                        S3WalUploadOutcome::Uploaded {
                            end_lsn,
                            max_commit_id,
                            frame_count,
                            ..
                        } => {
                            cursor = end_lsn;
                            max_cid = max_cid.max(max_commit_id);
                            total_frames += frame_count;
                        }
                        S3WalUploadOutcome::Fenced { .. } => {
                            return Ok(PreFallbackDrain {
                                cursor_lsn: cursor,
                                max_commit_id: max_cid,
                                total_frames,
                                cached_index: cached_idx,
                                was_fenced: true,
                            });
                        }
                    }
                }
                Ok(PreFallbackDrain {
                    cursor_lsn: cursor,
                    max_commit_id: max_cid,
                    total_frames,
                    cached_index: cached_idx,
                    was_fenced: false,
                })
            },
        );

        let drain_outcome = tokio::select! {
            biased;
            _ = tokio::time::sleep_until(tokio::time::Instant::from_std(deadline)) => {
                self.fence_primary_and_drain(new_epoch).await;
                return Err(denied("primary lease expired while draining pre-fallback WAL frames to S3"));
            }
            res = &mut drain_task => res.map_err(io::Error::other)?,
        };

        let PreFallbackDrain {
            cursor_lsn: drained_lsn,
            max_commit_id: drained_cid,
            total_frames: drained_frames,
            cached_index,
            was_fenced,
        } = match drain_outcome {
            Ok(d) => d,
            Err(e) => {
                self.fence_primary_and_drain(new_epoch).await;
                return Err(e);
            }
        };
        if was_fenced {
            self.fence_primary_and_drain(new_epoch).await;
            return Err(denied(
                "s3-wal-fallback index sealed/conflicted during pre-transition drain",
            ));
        }

        // Advance KvistStore term so all subsequent WAL records carry `new_epoch`.
        let promote_store = store.clone();
        let promote_res =
            tokio::task::spawn_blocking(move || promote_store.promote_to_primary(new_epoch))
                .await
                .map_err(io::Error::other)?
                .map_err(store_err_to_io);
        if let Err(e) = promote_res {
            self.fence_primary_and_drain(new_epoch).await;
            return Err(e);
        }

        // Update lease & state BEFORE spawning the uploader. If emergency fencing fired while
        // `promote_to_primary` ran, re-fence `store` at `new_epoch` immediately so `KvistStore`
        // can NEVER remain writable while `HaCoordinator` is `Fenced`!
        let (up_tx, up_rx) = watch::channel(false);
        let fenced_during_promote = {
            let mut st = self.state.write();
            if st.role != HaRole::Primary || st.lease_guard.is_none_or(|g| g.is_fenced()) {
                true
            } else {
                if let Some(g) = st.lease_guard.as_mut() {
                    g.record_bounded_renewal(attempt_mono, prev_lease_until_ms, new_lease_until_ms);
                    if !g.is_lease_valid(Instant::now()) {
                        true
                    } else {
                        st.term = new_epoch;
                        st.cluster_state = Some(updated);
                        st.degraded_s3_wal = true;
                        st.fast_stop_senders.push(up_tx.clone());
                        st.last_error = None;
                        false
                    }
                } else {
                    true
                }
            }
        };
        if fenced_during_promote {
            self.fence_primary_and_drain(new_epoch).await;
            return Err(denied("primary fenced during s3-wal-fallback activation"));
        }

        // Seed watermark with already-durable baseline and record drained frames.
        s3_wm.seed_durable(new_epoch, start_after_lsn);
        if drained_frames > 0 {
            s3_wm.record_uploaded(new_epoch, drained_lsn, drained_cid, drained_frames);
        }

        let up_task = self.spawn_uploader_for_term(
            store,
            s3_hub,
            fb,
            new_epoch,
            drained_lsn,
            cached_index,
            s3_wm,
            up_rx,
        );
        {
            let mut res = self.resources.lock().await;
            if let Some(p) = res.primary.as_mut() {
                p.uploader_stop_tx = Some(up_tx);
                p.uploader_task = Some(up_task);
            } else {
                let _ = up_tx.send(true);
                up_task.abort();
                self.fence_primary_and_drain(new_epoch).await;
                return Err(denied(
                    "primary resources stopped during fallback transition",
                ));
            }
        }

        self.publish_status();
        self.role_notify.notify_waiters();
        Ok(new_epoch)
    }

    async fn step_down(self: &Arc<Self>, timeout: Duration) -> io::Result<u64> {
        let _tx_guard = self.transition_lock.lock().await;

        let (initial_term, initial_mode, initial_degraded, store, standby_wm, s3_wm) = {
            let st = self.state.read();
            if st.role != HaRole::Primary {
                return Err(denied("cannot step_down: node is not primary"));
            }
            let cs = st
                .cluster_state
                .clone()
                .ok_or_else(|| denied("missing cluster state"))?;
            let store = st
                .primary_store
                .clone()
                .ok_or_else(|| denied("missing primary store"))?;
            (
                cs.state.epoch,
                cs.state.mode,
                st.degraded_s3_wal,
                store,
                st.standby_watermark.clone(),
                st.s3_watermark.clone(),
            )
        };

        let pre_demote_lsn = store.current_lsn();

        // 1. Wait for standby (or S3 fallback if degraded) to catch up to `pre_demote_lsn` WITHOUT
        //    holding `primary_cas_lock` so lease renewals continue normally during the wait.
        let mut replicated_lsn = if initial_degraded {
            if let Some(s3) = &s3_wm {
                s3.wait_for_lsn(initial_term, pre_demote_lsn, timeout)
                    .await?
            } else {
                pre_demote_lsn
            }
        } else if initial_mode != HaSyncMode::Async {
            if let Some(wm) = &standby_wm {
                wm.wait_for_lsn(initial_term, pre_demote_lsn, timeout)
                    .await?
            } else {
                pre_demote_lsn
            }
        } else {
            pre_demote_lsn
        };

        // Acquire `primary_cas_lock` AFTER Step 1's catch-up wait finishes.
        let _cas_guard = self.primary_cas_lock.lock().await;

        let (term, mode, s3_hub, standby_wm, s3_wm) = {
            let st = self.state.read();
            if st.role != HaRole::Primary
                || st
                    .lease_guard
                    .is_none_or(|g| !g.is_lease_valid(Instant::now()))
            {
                return Err(denied(
                    "cannot step_down: primary lost lease or role during catch-up",
                ));
            }
            let cs = st
                .cluster_state
                .clone()
                .ok_or_else(|| denied("missing cluster state"))?;
            (
                cs.state.epoch,
                cs.state.mode,
                st.s3_tap_hub.clone(),
                st.standby_watermark.clone(),
                st.s3_watermark.clone(),
            )
        };

        // 2. Stop the background S3 uploader (if running) BEFORE draining any final concurrent
        //    tail frames so we never race with `uploader_task` on `index.json`.
        {
            let mut res = self.resources.lock().await;
            if let Some(p) = res.primary.as_mut() {
                if let Some(tx) = p.uploader_stop_tx.take() {
                    let _ = tx.send(true);
                }
                if let Some(task) = p.uploader_task.take() {
                    let _ = task.await;
                }
            }
        }

        // 3. Demote local store to Standby in the SAME term so all new writes fail closed
        //    immediately while draining any already-in-flight WAL records cleanly.
        let demote_store = store.clone();
        tokio::task::spawn_blocking(move || demote_store.demote_to_standby(term))
            .await
            .map_err(io::Error::other)?
            .map_err(store_err_to_io)?;

        let final_lsn = store.current_lsn();
        if let Some(wm) = &standby_wm {
            replicated_lsn = replicated_lsn.max(wm.durable_flush_lsn());
        }
        if let Some(s3) = &s3_wm {
            replicated_lsn = replicated_lsn.max(s3.durable_lsn());
        }

        // 4. If concurrent writes landed between Step 1 and Step 3, ship EVERY remaining batch up
        //    to `final_lsn` to S3 fallback (failing closed if unavailable or fenced!).
        let tail_result: io::Result<()> = if final_lsn > replicated_lsn && mode != HaSyncMode::Async
        {
            match (self.fallback_store.clone(), s3_hub) {
                (Some(fb), Some(hub)) => {
                    let store_for_tail = store.clone();
                    tokio::task::spawn_blocking(move || -> io::Result<()> {
                        let mut cursor = replicated_lsn;
                        let mut cached: Option<(S3WalTermIndex, String)> = None;
                        while cursor < final_lsn {
                            let Some(frames) = hub.frames_after(&store_for_tail, cursor)? else {
                                return Err(io::Error::new(
                                    io::ErrorKind::InvalidData,
                                    format!(
                                        "step_down could not read tail WAL frames after lsn {cursor}"
                                    ),
                                ));
                            };
                            if frames.is_empty() {
                                break;
                            }
                            match fb.upload_batch(term, &frames, &mut cached)? {
                                S3WalUploadOutcome::Uploaded { end_lsn, .. } => {
                                    cursor = end_lsn;
                                }
                                S3WalUploadOutcome::Fenced { .. } => {
                                    return Err(denied(
                                        "step_down tail upload fenced by higher term",
                                    ));
                                }
                            }
                        }
                        if cursor < final_lsn {
                            return Err(io::Error::new(
                                io::ErrorKind::InvalidData,
                                format!(
                                    "step_down tail upload incomplete: uploaded {cursor} < final {final_lsn}"
                                ),
                            ));
                        }
                        Ok(())
                    })
                    .await
                    .map_err(io::Error::other)?
                }
                _ => Err(io::Error::new(
                    io::ErrorKind::WouldBlock,
                    format!(
                        "concurrent writes committed during step_down ({replicated_lsn} -> {final_lsn}) \
                         without S3 WAL fallback configured"
                    ),
                )),
            }
        } else {
            Ok(())
        };

        // 5. Fence local lease guard & stop ReplicationPrimary.
        {
            let mut st = self.state.write();
            if let Some(g) = st.lease_guard.as_mut() {
                g.mark_fenced();
            }
            if let Some(wm) = &st.standby_watermark {
                wm.mark_fenced(term);
            }
            if let Some(s3) = &st.s3_watermark {
                s3.mark_fenced(term);
            }
            for tx in &st.fast_stop_senders {
                let _ = tx.send(true);
            }
            st.role = HaRole::Fenced;
            st.degraded_s3_wal = false;
        }
        self.stop_primary_resources().await;

        tail_result?;

        // 6. Atomically surrender the primary lease in `ConfigStore` (`lease_until_ms = 0`) so
        //    the standby promotes immediately without waiting for `lease_ttl`.
        let cs = Arc::clone(&self.config_store);
        let node_id = self.config.node.node_id.clone();
        let latest = tokio::task::spawn_blocking(move || cs.get_state())
            .await
            .map_err(io::Error::other)??;
        if let Some(ver) = latest
            && ver.state.epoch == term
            && ver.state.primary.node_id == node_id
        {
            let cs2 = Arc::clone(&self.config_store);
            let nid = node_id.clone();
            let _ = tokio::task::spawn_blocking(move || surrender_primary_lease(&*cs2, &ver, &nid))
                .await
                .map_err(io::Error::other)?;
        }

        self.publish_status();
        self.role_notify.notify_waiters();
        Ok(final_lsn)
    }

    async fn try_promote(self: &Arc<Self>, force: bool) -> io::Result<u64> {
        let _tx_guard = self.transition_lock.lock().await;

        {
            let st = self.state.read();
            if st.role == HaRole::Primary {
                return Ok(st.term);
            }
            if st.role != HaRole::Standby {
                return Err(denied(&format!(
                    "cannot promote node from role {:?}",
                    st.role
                )));
            }
        }

        // 1. Read fresh cluster state from ConfigStore before stopping the standby follower so a
        //    non-expired lease never disrupts active WAL streaming.
        let cs = Arc::clone(&self.config_store);
        let Some(prev_state) = tokio::task::spawn_blocking(move || cs.get_state())
            .await
            .map_err(io::Error::other)??
        else {
            return Err(io::Error::new(
                io::ErrorKind::NotFound,
                "ConfigStore is uninitialized; cannot promote standby",
            ));
        };

        if prev_state.state.primary.node_id == self.config.node.node_id {
            return Err(denied("node is already listed as primary in ConfigStore"));
        }
        let now_ms = unix_now_ms();
        if !force && now_ms < prev_state.state.lease_until_ms {
            return Err(io::Error::new(
                io::ErrorKind::WouldBlock,
                format!(
                    "primary lease has not expired ({} ms remaining)",
                    prev_state.state.lease_until_ms - now_ms
                ),
            ));
        }

        // 2. Bind replication listener BEFORE CAS-promoting so we publish a real concrete port.
        let (listener, bound_repl_addr) = self.bind_repl_listener().await?;

        // 3. Quiesce `WalStandbyFollower` cleanly and acquire the open standby `KvistStore`
        //    (preserving the SAME handle in place so live SQL/PG connections see
        //    `pg_is_in_recovery()` flip `true -> false` without reconnecting!).
        let maybe_store = self.stop_standby_resources().await;
        let store = match maybe_store {
            Some(s) => s,
            None => {
                if !self.config.data_dir.join("kvist.data").exists() {
                    return Err(io::Error::new(
                        io::ErrorKind::NotFound,
                        "standby has not bootstrapped local data; refusing promotion",
                    ));
                }
                let dir = self.config.data_dir.clone();
                let cfg = self.config.store_config.clone();
                tokio::task::spawn_blocking(move || KvistStore::open(&dir, cfg))
                    .await
                    .map_err(io::Error::other)?
                    .map_err(store_err_to_io)?
            }
        };

        // 4. Re-read `ConfigStore` after quiescing follower and perform pre-CAS unsealed S3 WAL
        //    catch-up so any large backlog is replayed BEFORE the promotion lease clock starts!
        let cs2 = Arc::clone(&self.config_store);
        let Some(fresh_state) = tokio::task::spawn_blocking(move || cs2.get_state())
            .await
            .map_err(io::Error::other)??
        else {
            drop(store);
            return Err(io::Error::new(
                io::ErrorKind::NotFound,
                "ConfigStore disappeared during promotion",
            ));
        };

        if let Some(fb) = self.fallback_store.clone() {
            let min_term = store.term().max(1);
            let pre_terms: Vec<u64> = fresh_state
                .state
                .term_history
                .iter()
                .map(|e| e.epoch)
                .filter(|&e| e >= min_term && e <= fresh_state.state.epoch)
                .collect();
            let pre_store = store.clone();
            let pre_res =
                tokio::task::spawn_blocking(move || fb.replay_terms(&pre_store, &pre_terms, None))
                    .await
                    .map_err(io::Error::other)?;
            if let Err(e) = pre_res {
                drop(store);
                return Err(e);
            }
        }

        // Refuse promoting a lagging standby BEFORE touching `ConfigStore` unless `force == true`.
        let required_min_lsn = fresh_state.state.current_term_start_lsn();
        if !force {
            if fresh_state.state.mode == HaSyncMode::Strict
                && !fresh_state.state.sync_standbys.is_empty()
                && !fresh_state
                    .state
                    .sync_standbys
                    .contains(&self.config.node.node_id)
            {
                drop(store);
                return Err(denied(
                    "standby is not in sync_standbys for Strict mode; refusing promotion",
                ));
            }
            let cur_lsn = store.current_lsn();
            if cur_lsn < required_min_lsn {
                drop(store);
                return Err(io::Error::new(
                    io::ErrorKind::InvalidData,
                    format!(
                        "standby LSN {cur_lsn} lags current term start_lsn {required_min_lsn}; refusing promotion"
                    ),
                ));
            }
        }

        let mut candidate = self.config.node.clone();
        candidate.repl_addr = bound_repl_addr.clone();

        // Choose standby membership for the new epoch:
        // - In `S3WalFallback` mode with an ObjectStore, start with empty `sync_standbys` when
        //   promoting after an outage so new writes remain zero-RPO durable immediately even while
        //   the old primary is offline.
        let new_sync_standbys = if self.config.sync_mode == HaSyncMode::S3WalFallback
            && self.fallback_store.is_some()
        {
            Vec::new()
        } else {
            self.config
                .sync_standbys
                .iter()
                .filter(|id| id.as_str() != self.config.node.node_id)
                .cloned()
                .collect()
        };

        let standby_flush_lsn = if force {
            store.current_lsn().max(required_min_lsn)
        } else {
            store.current_lsn()
        };
        let attempt_mono = Instant::now();
        let params = PromotionParams {
            candidate,
            sync_standbys: new_sync_standbys,
            mode: self.config.sync_mode,
            standby_flush_lsn,
            now_ms: unix_now_ms(),
            lease_ttl_ms: self.config.lease_ttl_ms(),
            force,
        };
        let cs3 = Arc::clone(&self.config_store);
        let fresh_for_cas = fresh_state.clone();
        let outcome =
            tokio::task::spawn_blocking(move || try_promote_standby(&*cs3, &fresh_for_cas, params))
                .await
                .map_err(io::Error::other)??;

        let promoted_state = match outcome {
            PromotionOutcome::Promoted(v) => v,
            PromotionOutcome::LeaseNotExpired { remaining_ms, .. } => {
                drop(store);
                return Err(io::Error::new(
                    io::ErrorKind::WouldBlock,
                    format!("primary lease not expired ({remaining_ms} ms remaining)"),
                ));
            }
            PromotionOutcome::Conflict => {
                drop(store);
                return Err(io::Error::new(
                    io::ErrorKind::ResourceBusy,
                    "lost promotion CAS race in ConfigStore",
                ));
            }
        };

        let new_epoch = promoted_state.state.epoch;

        // 5. Seal ALL prior terms' `s3-wal-fallback` indexes with `sealed_by_term = new_epoch`
        //    and replay any final S3 WAL delta segments in strict LSN order BEFORE promoting!
        if let Some(fb) = self.fallback_store.clone() {
            let min_term = store.term().max(1);
            let terms_to_replay: Vec<u64> = fresh_state
                .state
                .term_history
                .iter()
                .map(|e| e.epoch)
                .filter(|&e| e >= min_term && e <= fresh_state.state.epoch)
                .collect();
            let replay_store = store.clone();
            let replay_res = tokio::task::spawn_blocking(move || {
                fb.replay_terms(&replay_store, &terms_to_replay, Some(new_epoch))
            })
            .await
            .map_err(io::Error::other)?;

            if let Err(err) = replay_res {
                self.fail_promotion_after_cas(
                    store,
                    &promoted_state,
                    format!("s3-wal-fallback replay failed: {err}"),
                )
                .await;
                return Err(err);
            }
        }

        // Verify post-replay LSN satisfies `required_min_lsn` when `!force`.
        if !force && store.current_lsn() < required_min_lsn {
            let msg = format!(
                "post-replay standby LSN {} still lags term start_lsn {required_min_lsn}",
                store.current_lsn()
            );
            self.fail_promotion_after_cas(store, &promoted_state, msg.clone())
                .await;
            return Err(io::Error::new(io::ErrorKind::InvalidData, msg));
        }

        // Verify our monotonic local lease has NOT already expired during CAS + sealed S3 replay
        // BEFORE calling `store.promote_to_primary(new_epoch)`!
        let candidate_guard = LocalLeaseGuard::new(
            attempt_mono,
            self.config.lease_ttl,
            self.config.lease_safety_margin,
        );
        if !candidate_guard.is_lease_valid(Instant::now()) {
            self.fail_promotion_after_cas(
                store,
                &promoted_state,
                "promotion lease expired locally during S3 WAL replay".into(),
            )
            .await;
            return Err(denied(
                "promotion lease expired locally during S3 WAL replay",
            ));
        }

        // 6. Promote local `KvistStore` in place (`pg_is_in_recovery()` flips `true -> false`!)
        //    and start `ReplicationPrimary` + primary lease loop!
        let promote_store = store.clone();
        let promote_res =
            tokio::task::spawn_blocking(move || promote_store.promote_to_primary(new_epoch))
                .await
                .map_err(io::Error::other)?
                .map_err(store_err_to_io);
        if let Err(err) = promote_res {
            self.fail_promotion_after_cas(
                store,
                &promoted_state,
                format!("promote_to_primary({new_epoch}) failed: {err}"),
            )
            .await;
            return Err(err);
        }

        self.activate_primary_state(
            store,
            listener,
            bound_repl_addr,
            promoted_state,
            attempt_mono,
        )
        .await?;
        Ok(new_epoch)
    }

    async fn run_loop(self: Arc<Self>, mut shutdown: watch::Receiver<bool>) {
        loop {
            if *shutdown.borrow() {
                break;
            }
            let role = self.state.read().role;
            match role {
                HaRole::Primary => {
                    self.run_primary_tick(&mut shutdown).await;
                }
                HaRole::Standby => {
                    self.run_standby_tick(&mut shutdown).await;
                }
                HaRole::Fenced => {
                    self.run_fenced_tick(&mut shutdown).await;
                }
                HaRole::Starting | HaRole::Stopped => {
                    if wait_or_notify(self.config.poll_interval, &self.role_notify, &mut shutdown)
                        .await
                    {
                        break;
                    }
                }
            }
        }
    }

    async fn run_primary_tick(self: &Arc<Self>, shutdown: &mut watch::Receiver<bool>) {
        let primary_info = {
            let st = self.state.read();
            if st.role != HaRole::Primary {
                return;
            }
            match st.lease_guard {
                Some(guard) if guard.is_lease_valid(Instant::now()) => {
                    let effective = guard.lease_ttl().saturating_sub(guard.safety_margin());
                    let fence_deadline = guard.last_renewed_mono() + effective;
                    let next_renew = (guard.last_renewed_mono() + self.config.lease_renew_interval)
                        .min(fence_deadline);
                    Ok((
                        st.term,
                        guard.last_renewed_mono(),
                        fence_deadline,
                        next_renew,
                    ))
                }
                _ => Err(st.term),
            }
        };
        let (term, last_renewed, fence_deadline, next_renew_at) = match primary_info {
            Ok(info) => info,
            Err(t) => {
                self.fence_primary_and_drain(t).await;
                return;
            }
        };

        let now = Instant::now();
        if now >= fence_deadline {
            self.fence_primary_and_drain(term).await;
            return;
        }

        // Wait until either `next_renew_at`, `fence_deadline`, a role notification, or shutdown.
        if now < next_renew_at {
            let notified = self.role_notify.notified();
            tokio::pin!(notified);
            notified.as_mut().enable();
            if self.state.read().role != HaRole::Primary {
                return;
            }
            tokio::select! {
                biased;
                _ = wait_shutdown(shutdown) => return,
                _ = notified => return,
                _ = tokio::time::sleep_until(tokio::time::Instant::from_std(fence_deadline)) => {
                    self.fence_primary_and_drain(term).await;
                    return;
                }
                _ = tokio::time::sleep_until(tokio::time::Instant::from_std(next_renew_at)) => {}
            }
        }

        // Attempt lease renewal serialized with `primary_cas_lock`, always raced against
        // `fence_deadline` so a hung RPC or lock wait can NEVER postpone self-fencing!
        let _cas_guard = tokio::select! {
            biased;
            _ = wait_shutdown(shutdown) => return,
            _ = tokio::time::sleep_until(tokio::time::Instant::from_std(fence_deadline)) => {
                self.fence_primary_and_drain(term).await;
                return;
            }
            g = self.primary_cas_lock.lock() => g,
        };

        let Some(current_state) = ({
            let st = self.state.read();
            if st.role != HaRole::Primary || st.lease_guard.is_none_or(|g| g.is_fenced()) {
                return;
            }
            // If `enter_s3_wal_fallback` already refreshed the lease while we waited, skip this tick.
            if st
                .lease_guard
                .is_some_and(|g| g.last_renewed_mono() > last_renewed)
            {
                return;
            }
            st.cluster_state.clone()
        }) else {
            self.fence_primary_and_drain(term).await;
            return;
        };

        let attempt_mono = Instant::now();
        let cs = Arc::clone(&self.config_store);
        let node_id = self.config.node.node_id.clone();
        let lease_ttl_ms = self.config.lease_ttl_ms();
        let current_epoch = current_state.state.epoch;
        let prev_lease_until_ms = current_state.state.lease_until_ms;
        let renew_current = current_state.clone();

        let mut renew_task = tokio::task::spawn_blocking(move || {
            renew_primary_lease(&*cs, &renew_current, &node_id, unix_now_ms(), lease_ttl_ms)
        });

        let outcome = tokio::select! {
            biased;
            _ = wait_shutdown(shutdown) => return,
            _ = tokio::time::sleep_until(tokio::time::Instant::from_std(fence_deadline)) => {
                self.fence_primary_and_drain(current_epoch).await;
                return;
            }
            res = &mut renew_task => res,
        };

        match outcome {
            Ok(Ok(LeaseRenewalOutcome::Renewed(updated))) => {
                let new_lease_until_ms = updated.state.lease_until_ms;
                let still_valid = {
                    let mut st = self.state.write();
                    if st.role != HaRole::Primary
                        || st.term != current_epoch
                        || st.lease_guard.is_none_or(|g| g.is_fenced())
                    {
                        return;
                    }
                    if let Some(g) = st.lease_guard.as_mut() {
                        // Bound monotonic advance by actual S3 lease extension so a backward
                        // wall-clock jump can never extend `fence_deadline` past S3's lease!
                        g.record_bounded_renewal(
                            attempt_mono,
                            prev_lease_until_ms,
                            new_lease_until_ms,
                        );
                    }
                    st.cluster_state = Some(updated);
                    st.last_error = None;
                    st.lease_guard
                        .is_some_and(|g| g.is_lease_valid(Instant::now()))
                };
                self.publish_status();
                if !still_valid {
                    self.fence_primary_and_drain(current_epoch).await;
                }
            }
            Ok(Ok(LeaseRenewalOutcome::Fenced)) => {
                // CAS conflict: superseded by a higher term -> immediately self-fence without
                // issuing another blocking ConfigStore RPC! `run_fenced_tick` will discover the
                // higher epoch asynchronously.
                self.fence_primary_and_drain(current_epoch).await;
            }
            Ok(Err(e)) => {
                {
                    let mut st = self.state.write();
                    st.last_error = Some(format!("lease renewal failed: {e}"));
                }
                self.publish_status();
                // Retry quickly while lease still has safe headroom, still bounded by `fence_deadline`.
                let retry_delay = self.config.poll_interval.min(
                    self.local_fence_deadline()
                        .map_or(Duration::ZERO, |d| {
                            d.saturating_duration_since(Instant::now()) / 2
                        })
                        .max(Duration::from_millis(10)),
                );
                let retry_at = (Instant::now() + retry_delay).min(fence_deadline);
                tokio::select! {
                    biased;
                    _ = wait_shutdown(shutdown) => {}
                    _ = tokio::time::sleep_until(tokio::time::Instant::from_std(fence_deadline)) => {
                        self.fence_primary_and_drain(current_epoch).await;
                    }
                    _ = tokio::time::sleep_until(tokio::time::Instant::from_std(retry_at)) => {}
                }
            }
            Err(join_err) => {
                tracing::error!(error = %join_err, "lease renewal task panicked; fencing primary");
                self.fence_primary_and_drain(current_epoch).await;
            }
        }
    }

    async fn run_standby_tick(self: &Arc<Self>, shutdown: &mut watch::Receiver<bool>) {
        let cs = Arc::clone(&self.config_store);
        let state_res = tokio::task::spawn_blocking(move || cs.get_state()).await;

        match state_res {
            Ok(Ok(Some(versioned))) => {
                let is_other_primary = versioned.state.primary.node_id != self.config.node.node_id;
                if is_other_primary {
                    {
                        let _tx_guard = self.transition_lock.lock().await;
                        if let Err(e) = self
                            .start_or_retarget_standby_locked(&versioned, false, &[HaRole::Standby])
                            .await
                        {
                            let mut st = self.state.write();
                            st.last_error = Some(format!("failed to target standby follower: {e}"));
                            drop(st);
                            self.publish_status();
                        }
                    }

                    // Skip auto-promotion if an explicit `promote()` already made us Primary.
                    if self.state.read().role != HaRole::Standby {
                        return;
                    }

                    // Check automatic failover eligibility when primary's lease has expired.
                    let now_ms = unix_now_ms();
                    if self.config.auto_failover && now_ms >= versioned.state.lease_until_ms {
                        let has_local_data = self
                            .state
                            .read()
                            .standby_handle
                            .as_ref()
                            .is_some_and(|h| h.store().is_some())
                            || self.config.data_dir.join("kvist.data").exists();
                        let eligible = has_local_data
                            && (versioned
                                .state
                                .sync_standbys
                                .contains(&self.config.node.node_id)
                                || versioned.state.sync_standbys.is_empty()
                                || versioned.state.mode != HaSyncMode::Strict);
                        if eligible {
                            match self.try_promote(false).await {
                                Ok(new_term) => {
                                    tracing::info!(
                                        node_id = %self.config.node.node_id,
                                        new_term,
                                        "standby automatically promoted to primary"
                                    );
                                    return;
                                }
                                Err(e) => {
                                    let mut st = self.state.write();
                                    st.last_error = Some(format!("auto-promotion attempt: {e}"));
                                    drop(st);
                                    self.publish_status();
                                }
                            }
                        }
                    }
                }
            }
            Ok(Ok(None)) => {}
            Ok(Err(e)) => {
                let mut st = self.state.write();
                st.last_error = Some(format!("ConfigStore poll failed: {e}"));
                drop(st);
                self.publish_status();
            }
            Err(join_err) => {
                tracing::error!(error = %join_err, "standby ConfigStore poll panicked");
            }
        }

        let _ = wait_or_notify(self.config.poll_interval, &self.role_notify, shutdown).await;
    }

    async fn run_fenced_tick(self: &Arc<Self>, shutdown: &mut watch::Receiver<bool>) {
        // Ensure all primary servers/uploaders are fully stopped.
        self.stop_primary_resources().await;

        let cs = Arc::clone(&self.config_store);
        let state_res = tokio::task::spawn_blocking(move || cs.get_state()).await;

        if let Ok(Ok(Some(versioned))) = state_res {
            let fenced_term = self.state.read().term;
            let new_primary_elected = versioned.state.primary.node_id != self.config.node.node_id
                && versioned.state.epoch >= fenced_term;
            if new_primary_elected {
                let _tx_guard = self.transition_lock.lock().await;
                // Re-check role under transition lock.
                let old_store = {
                    let mut st = self.state.write();
                    if st.role != HaRole::Fenced {
                        return;
                    }
                    st.primary_store.take()
                };
                if let Some(store) = old_store {
                    let target_epoch = versioned.state.epoch;
                    let _ = tokio::task::spawn_blocking(move || {
                        if let Err(e) = store.demote_to_standby(target_epoch) {
                            tracing::debug!(
                                error = %e,
                                target_epoch,
                                "old primary demote_to_standby before KREP rejoin"
                            );
                        }
                        // Drop `store` here so `DirLock` is released before `WalStandbyFollower`
                        // executes authoritative `KREP` 4KB page catch-up!
                        drop(store);
                    })
                    .await;
                }

                // Rejoin as standby with `force_initial_page_sync = true` to roll back any
                // diverged local pages or uncommitted WAL tail via `KREP` 4KB CoW page sync!
                match self
                    .start_or_retarget_standby_locked(&versioned, true, &[HaRole::Fenced])
                    .await
                {
                    Ok(()) => {
                        tracing::info!(
                            node_id = %self.config.node.node_id,
                            new_primary = %versioned.state.primary.node_id,
                            epoch = versioned.state.epoch,
                            "fenced old primary rejoined cluster as standby"
                        );
                        return;
                    }
                    Err(e) => {
                        let mut st = self.state.write();
                        st.last_error = Some(format!("standby rejoin failed: {e}"));
                        drop(st);
                        self.publish_status();
                    }
                }
            }
        }

        let _ = wait_or_notify(self.config.poll_interval, &self.role_notify, shutdown).await;
    }
}

/// Fence `store` at `>= min_term`, retrying if a concurrent `promote_to_primary` bumped
/// `store.term()` so `store` is guaranteed to leave `Primary` role.
fn fence_store_until_fenced(store: KvistStore, min_term: u64) -> u64 {
    let mut target = min_term.max(store.term()).max(store.fenced_term());
    for _ in 0..8 {
        match store.fence(target) {
            Ok(()) => return target,
            Err(StoreError::Fenced { fenced_term, .. }) => {
                target = target.max(fenced_term).max(store.term());
                if !store.role().is_primary() {
                    return target;
                }
            }
            Err(e) => {
                tracing::debug!(error = %e, fenced_term = target, "store.fence ended with note");
                return target;
            }
        }
    }
    target
}

fn unix_now_ms() -> u64 {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .unwrap_or_default()
        .as_millis()
        .min(u64::MAX as u128) as u64
}

async fn wait_shutdown(shutdown: &mut watch::Receiver<bool>) {
    loop {
        if *shutdown.borrow() {
            return;
        }
        if shutdown.changed().await.is_err() {
            return;
        }
    }
}

async fn wait_or_notify(
    delay: Duration,
    notify: &Notify,
    shutdown: &mut watch::Receiver<bool>,
) -> bool {
    if *shutdown.borrow() {
        return true;
    }
    let notified = notify.notified();
    tokio::pin!(notified);
    notified.as_mut().enable();
    tokio::select! {
        biased;
        _ = wait_shutdown(shutdown) => true,
        _ = notified => *shutdown.borrow(),
        _ = tokio::time::sleep(delay) => *shutdown.borrow(),
    }
}

fn invalid_input(msg: impl Into<String>) -> io::Error {
    io::Error::new(io::ErrorKind::InvalidInput, msg.into())
}

fn denied(msg: &str) -> io::Error {
    io::Error::new(io::ErrorKind::PermissionDenied, msg)
}

fn store_err_to_io(err: StoreError) -> io::Error {
    match err {
        StoreError::Fenced { .. } | StoreError::ReadOnly => denied(&err.to_string()),
        StoreError::Io(e) => e,
        other => io::Error::other(other.to_string()),
    }
}
