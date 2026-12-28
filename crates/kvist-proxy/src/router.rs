use std::net::{IpAddr, SocketAddr};
use std::sync::Arc;
use std::sync::atomic::{AtomicU32, AtomicU64, Ordering};
use std::time::Duration;

use chrono::{DateTime, Utc};
use dashmap::{DashMap, Entry};
use kvist_core::{BranchLifecycleState, KvistError, Result};
use serde::{Deserialize, Serialize};
use tokio::sync::Mutex;

/// Remote primary endpoint for HA failover forwarding.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct RemotePrimaryTarget {
    /// Upstream TCP address (`host:port` or `[ipv6]:port`).
    pub pg_addr: String,
    /// Whether to negotiate PostgreSQL `SSLRequest` + TLS with the remote primary.
    #[serde(default)]
    pub use_tls: bool,
    /// Optional TLS SNI hostname override (defaults to the host part of `pg_addr`).
    #[serde(default)]
    pub tls_server_name: Option<String>,
    /// Optional branch name to re-inject as `-c kvist.branch=<branch>` into the replayed
    /// `StartupMessage` when forwarding to a multi-branch remote `kvistdb` primary.
    /// Leave `None` (default) for standard PostgreSQL or single-branch backends.
    #[serde(default)]
    pub forward_branch: Option<String>,
}

impl RemotePrimaryTarget {
    /// Target a remote primary over plain TCP (`host:port`).
    pub fn plain(pg_addr: impl Into<String>) -> Self {
        Self {
            pg_addr: pg_addr.into(),
            use_tls: false,
            tls_server_name: None,
            forward_branch: None,
        }
    }

    /// Target a remote primary over PostgreSQL `SSLRequest` + verified TLS.
    pub fn tls(pg_addr: impl Into<String>, tls_server_name: Option<String>) -> Self {
        Self {
            pg_addr: pg_addr.into(),
            use_tls: true,
            tls_server_name,
            forward_branch: None,
        }
    }

    /// Re-inject `-c kvist.branch=<branch>` when forwarding to a multi-branch remote `kvistdb`.
    pub fn with_forward_branch(mut self, branch: impl Into<String>) -> Self {
        self.forward_branch = Some(branch.into());
        self
    }
}

/// Target backend for a resolved branch route.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum RouteTarget {
    /// Connect to the in-process branch via [`crate::BranchLifecycleController`].
    Local,
    /// Forward the PostgreSQL v3 wire session to a remote primary endpoint.
    RemotePrimary(RemotePrimaryTarget),
}

/// Pluggable dynamic primary resolver (e.g. backed by `HaCoordinator` or a cached `ConfigStore`).
///
/// Implementations are called directly on Tokio worker threads during connection routing and
/// idle-reaper ticks, so [`Self::resolve_target`] MUST be fast and non-blocking (read from an
/// in-memory cache or `watch::Receiver`, never perform synchronous network/S3 I/O directly).
pub trait PrimaryResolver: Send + Sync {
    /// Return `Some(target)` to override routing for `branch_id`, or `None` to fall back
    /// to the route table's stored remote primary (or [`RouteTarget::Local`]).
    fn resolve_target(&self, branch_id: &str) -> Option<RouteTarget>;
}

/// Parse and strictly validate a remote primary `host:port` address.
///
/// Returns `(host, port)`. Rejects empty hosts, port `0`, whitespace, control characters,
/// URL delimiters (`@`, `/`, `?`, `#`, `\`), and unspecified/multicast IP literals.
pub fn validate_remote_pg_addr(addr: &str) -> Result<(String, u16)> {
    if addr.is_empty()
        || addr.bytes().any(|b| {
            b.is_ascii_control()
                || b.is_ascii_whitespace()
                || matches!(b, b'@' | b'/' | b'?' | b'#' | b'\\')
        })
    {
        return Err(KvistError::Proxy(format!(
            "invalid remote primary address: '{addr}'"
        )));
    }

    if let Ok(sock) = addr.parse::<SocketAddr>() {
        validate_ip(sock.ip(), addr)?;
        if sock.port() == 0 {
            return Err(KvistError::Proxy(format!(
                "remote primary port must be non-zero: '{addr}'"
            )));
        }
        return Ok((sock.ip().to_string(), sock.port()));
    }

    let (host, port_str) = if let Some(rest) = addr.strip_prefix('[') {
        let (h, after) = rest
            .split_once(']')
            .ok_or_else(|| KvistError::Proxy(format!("invalid IPv6 address: '{addr}'")))?;
        let p = after
            .strip_prefix(':')
            .ok_or_else(|| KvistError::Proxy(format!("missing port in address: '{addr}'")))?;
        (h, p)
    } else {
        addr.rsplit_once(':')
            .ok_or_else(|| KvistError::Proxy(format!("missing port in address: '{addr}'")))?
    };

    let port: u16 = port_str
        .parse()
        .map_err(|_| KvistError::Proxy(format!("invalid port in address: '{addr}'")))?;
    if port == 0 {
        return Err(KvistError::Proxy(format!(
            "remote primary port must be non-zero: '{addr}'"
        )));
    }

    if host.is_empty() {
        return Err(KvistError::Proxy(format!(
            "missing host in address: '{addr}'"
        )));
    }
    if let Ok(ip) = host.parse::<IpAddr>() {
        validate_ip(ip, addr)?;
        return Ok((ip.to_string(), port));
    }

    if host.len() > 253
        || host.starts_with('.')
        || host.ends_with('.')
        || host.split('.').any(|label| {
            label.is_empty()
                || label.len() > 63
                || label.starts_with('-')
                || label.ends_with('-')
                || !label
                    .bytes()
                    .all(|b| b.is_ascii_alphanumeric() || b == b'-')
        })
    {
        return Err(KvistError::Proxy(format!(
            "invalid remote primary hostname: '{addr}'"
        )));
    }

    Ok((host.to_ascii_lowercase(), port))
}

pub(crate) fn validate_ip(ip: IpAddr, raw: &str) -> Result<()> {
    let canonical = ip.to_canonical();
    let disallowed = canonical.is_unspecified()
        || canonical.is_multicast()
        || match canonical {
            IpAddr::V4(v4) => v4.is_link_local() || v4.is_broadcast(),
            IpAddr::V6(v6) => v6.is_unicast_link_local(),
        };
    if disallowed {
        return Err(KvistError::Proxy(format!(
            "remote primary IP is not permitted: '{raw}'"
        )));
    }
    Ok(())
}

/// In-memory route entry for a branch served by Kvist's single-port Postgres proxy.
#[derive(Debug, Clone)]
pub struct BranchRoute {
    pub branch_id: String,
    pub project_slug: String,
    pub branch_slug: String,
    /// Canonical route keys that map to this branch (e.g. `project/branch`, `project.branch`,
    /// and if it belongs to the default project, also bare `branch`).
    pub route_keys: Vec<String>,
    pub state: BranchLifecycleState,
    pub is_root: bool,
    pub auto_scale_to_zero: bool,
    pub last_active_at: DateTime<Utc>,
    pub last_wake_ms: Option<f64>,
}

struct BranchRuntimeSlot {
    route: std::sync::RwLock<BranchRoute>,
    remote_primary: std::sync::RwLock<Option<RemotePrimaryTarget>>,
    active_connections: AtomicU32,
    total_connections: AtomicU64,
    wake_count: AtomicU64,
    wake_lock: Arc<Mutex<()>>,
}

impl BranchRuntimeSlot {
    fn route_snapshot(&self) -> BranchRoute {
        self.route.read().unwrap_or_else(|e| e.into_inner()).clone()
    }

    fn touch(&self) {
        let mut route = self.route.write().unwrap_or_else(|e| e.into_inner());
        route.last_active_at = Utc::now();
    }

    fn stats(&self) -> ProxyStats {
        let route = self.route_snapshot();
        ProxyStats {
            branch_id: route.branch_id,
            active_connections: self.active_connections.load(Ordering::Relaxed),
            total_connections: self.total_connections.load(Ordering::Relaxed),
            wake_count: self.wake_count.load(Ordering::Relaxed),
            last_wake_ms: route.last_wake_ms,
            last_active_at: route.last_active_at,
            state: route.state,
        }
    }
}

/// A connection to a branch. It counts until this is dropped, also if the route is replaced.
pub struct ConnGuard(Option<Arc<BranchRuntimeSlot>>);

impl Drop for ConnGuard {
    fn drop(&mut self) {
        if let Some(slot) = &self.0 {
            // First, or the branch looks idle since its last connection *started*.
            slot.touch();
            slot.active_connections.fetch_sub(1, Ordering::SeqCst);
        }
    }
}

pub enum ConnStart {
    Counted(ConnGuard),
    LimitReached,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct ProxyStats {
    pub branch_id: String,
    pub active_connections: u32,
    pub total_connections: u64,
    pub wake_count: u64,
    pub last_wake_ms: Option<f64>,
    pub last_active_at: DateTime<Utc>,
    pub state: BranchLifecycleState,
}

/// Lock-free in-memory branch routing table shared directly between the control plane
/// and the Tokio Postgres proxy listener (zero HTTP polling!).
#[derive(Default)]
pub struct BranchRouteTable {
    /// `branch_id -> slot`
    slots: DashMap<String, Arc<BranchRuntimeSlot>>,
    /// `route_key -> branch_id` (multiple aliases point to the same branch slot)
    keys: DashMap<String, String>,
    /// Optional default branch ID when client connects without a routing token
    default_branch_id: parking_lot_or_std::DefaultSlot,
    /// Optional dynamic resolver for HA primary forwarding (overrides slot `remote_primary`).
    primary_resolver: std::sync::RwLock<Option<Arc<dyn PrimaryResolver>>>,
}

mod parking_lot_or_std {
    use std::sync::RwLock;

    #[derive(Default)]
    pub struct DefaultSlot(RwLock<Option<String>>);

    impl DefaultSlot {
        pub fn get(&self) -> Option<String> {
            self.0.read().ok().and_then(|g| g.clone())
        }

        pub fn set(&self, val: Option<String>) {
            if let Ok(mut g) = self.0.write() {
                *g = val;
            }
        }
    }
}

impl BranchRouteTable {
    pub fn new() -> Self {
        Self::default()
    }

    pub fn set_default_branch(&self, branch_id: Option<String>) {
        self.default_branch_id.set(branch_id);
    }

    pub fn default_branch(&self) -> Option<String> {
        self.default_branch_id.get()
    }

    /// Insert or atomically update a branch route in-place (preserving atomic connection counters).
    pub fn upsert(&self, route: BranchRoute) {
        let branch_id = route.branch_id.clone();
        let route_keys = route.route_keys.clone();
        let mut old_keys = Vec::new();

        // One step, or two callers could each add a slot, and connections count in the lost one.
        match self.slots.entry(branch_id.clone()) {
            Entry::Occupied(existing) => {
                if let Ok(mut w) = existing.get().route.write() {
                    old_keys = std::mem::replace(&mut *w, route).route_keys;
                }
            }
            Entry::Vacant(free) => {
                free.insert(Arc::new(BranchRuntimeSlot {
                    route: std::sync::RwLock::new(route),
                    remote_primary: std::sync::RwLock::new(None),
                    active_connections: AtomicU32::new(0),
                    total_connections: AtomicU64::new(0),
                    wake_count: AtomicU64::new(0),
                    wake_lock: Arc::new(Mutex::new(())),
                }));
            }
        }

        self.move_keys(&branch_id, old_keys, route_keys);
    }

    /// Change which names lead to a branch, and nothing else about its route.
    pub fn set_route_keys(&self, branch_id: &str, route_keys: Vec<String>) {
        let mut old_keys = Vec::new();
        {
            let Some(slot) = self.slots.get(branch_id) else {
                return;
            };
            if let Ok(mut w) = slot.route.write() {
                old_keys = std::mem::replace(&mut w.route_keys, route_keys.clone());
            }
        }
        self.move_keys(branch_id, old_keys, route_keys);
    }

    fn move_keys(&self, branch_id: &str, old: Vec<String>, new: Vec<String>) {
        for k in old.iter().filter(|k| !new.contains(k)) {
            self.keys
                .remove_if(&k.to_ascii_lowercase(), |_, v| v == branch_id);
        }
        for k in new {
            self.keys
                .insert(k.to_ascii_lowercase(), branch_id.to_string());
        }
    }

    /// Mark a branch as running. `wake_ms` is how long it took to start, if it was not already.
    pub fn mark_running(&self, branch_id: &str, wake_ms: Option<f64>) {
        if let Some(existing) = self.slots.get(branch_id) {
            if let Ok(mut w) = existing.route.write() {
                w.state = BranchLifecycleState::Running;
                w.last_active_at = Utc::now();
                if let Some(ms) = wake_ms {
                    w.last_wake_ms = Some(ms);
                }
            }
            if wake_ms.is_some() {
                existing.wake_count.fetch_add(1, Ordering::Relaxed);
            }
        }
    }

    pub fn update_state(&self, branch_id: &str, state: BranchLifecycleState) {
        if let Some(existing) = self.slots.get(branch_id)
            && let Ok(mut w) = existing.route.write()
        {
            w.state = state;
        }
    }

    pub fn remove(&self, branch_id: &str) {
        if let Some((_, slot)) = self.slots.remove(branch_id) {
            let route = slot.route_snapshot();
            for k in &route.route_keys {
                let key = k.to_ascii_lowercase();
                self.keys.remove_if(&key, |_, v| v == branch_id);
            }
        }
        if self.default_branch_id.get().as_deref() == Some(branch_id) {
            self.default_branch_id.set(None);
        }
    }

    /// Resolve a route token (`acme/pr-42`, `acme.pr-42`, `pr-42`) or default branch.
    pub fn resolve(&self, token: Option<&str>) -> Option<BranchRoute> {
        let branch_id = match token {
            Some(raw) => {
                let norm = raw.trim().to_ascii_lowercase();
                if let Some(id) = self.keys.get(&norm) {
                    id.value().clone()
                } else {
                    // Also normalize `.` <-> `/` transparently
                    let alt = if norm.contains('.') {
                        norm.replacen('.', "/", 1)
                    } else {
                        norm.replacen('/', ".", 1)
                    };
                    self.keys.get(&alt).map(|v| v.value().clone())?
                }
            }
            None => self.default_branch_id.get()?,
        };
        self.slots.get(&branch_id).map(|s| s.route_snapshot())
    }

    pub fn get_by_id(&self, branch_id: &str) -> Option<BranchRoute> {
        self.slots.get(branch_id).map(|s| s.route_snapshot())
    }

    /// Point `branch_id` at a remote primary endpoint for HA failover forwarding, or pass `None`
    /// to clear forwarding and route back to the local in-process backend.
    ///
    /// Returns `true` if `branch_id` exists in the route table.
    pub fn set_remote_primary(&self, branch_id: &str, target: Option<RemotePrimaryTarget>) -> bool {
        let Some(slot) = self.slots.get(branch_id) else {
            return false;
        };
        let mut guard = slot
            .remote_primary
            .write()
            .unwrap_or_else(|e| e.into_inner());
        *guard = target;
        true
    }

    /// Return the static/dynamic remote primary explicitly stored on `branch_id`, if any.
    pub fn remote_primary(&self, branch_id: &str) -> Option<RemotePrimaryTarget> {
        self.slots.get(branch_id).and_then(|slot| {
            slot.remote_primary
                .read()
                .unwrap_or_else(|e| e.into_inner())
                .clone()
        })
    }

    /// Install or clear a pluggable [`PrimaryResolver`] queried dynamically on incoming
    /// connections (for example, backed by `HaCoordinator` or `ConfigStore`).
    pub fn set_primary_resolver(&self, resolver: Option<Arc<dyn PrimaryResolver>>) {
        let mut guard = self
            .primary_resolver
            .write()
            .unwrap_or_else(|e| e.into_inner());
        *guard = resolver;
    }

    /// Resolve whether `branch_id` should be served locally or forwarded to a remote primary.
    pub fn resolve_target(&self, branch_id: &str) -> RouteTarget {
        let resolver = self
            .primary_resolver
            .read()
            .unwrap_or_else(|e| e.into_inner())
            .clone();
        if let Some(resolver) = resolver
            && let Some(target) = resolver.resolve_target(branch_id)
        {
            return target;
        }
        match self.remote_primary(branch_id) {
            Some(target) => RouteTarget::RemotePrimary(target),
            None => RouteTarget::Local,
        }
    }

    pub fn active_connections(&self, branch_id: &str) -> u32 {
        self.slots
            .get(branch_id)
            .map(|s| s.active_connections.load(Ordering::SeqCst))
            .unwrap_or(0)
    }

    pub fn wake_lock(&self, branch_id: &str) -> Option<Arc<Mutex<()>>> {
        self.slots.get(branch_id).map(|s| Arc::clone(&s.wake_lock))
    }

    /// Count a new connection, unless the branch has `limit` of them already.
    pub fn try_conn_start(&self, branch_id: &str, limit: usize) -> ConnStart {
        let Some(slot) = self.slots.get(branch_id).map(|s| Arc::clone(&s)) else {
            return ConnStart::Counted(ConnGuard(None));
        };
        // Checked and counted in one step: connections arrive at the same time.
        let counted = slot
            .active_connections
            .try_update(Ordering::SeqCst, Ordering::SeqCst, |n| {
                ((n as usize) < limit).then_some(n + 1)
            });
        if counted.is_err() {
            return ConnStart::LimitReached;
        }
        slot.total_connections.fetch_add(1, Ordering::Relaxed);
        slot.touch();
        ConnStart::Counted(ConnGuard(Some(slot)))
    }

    pub fn touch(&self, branch_id: &str) {
        if let Some(existing) = self.slots.get(branch_id) {
            existing.touch();
        }
    }

    /// Say that a branch is `parked` (frozen or stopped) before it is, if nobody used it for
    /// `idle_for`. Returns the state it had. The caller holds the wake lock.
    ///
    /// A connection counts first and looks at the state second. So either it is seen here, or it
    /// sees that it has to wait for the wake lock and start the branch again.
    pub(crate) fn park_if_idle(
        &self,
        branch_id: &str,
        idle_for: Duration,
        parked: BranchLifecycleState,
    ) -> Option<BranchLifecycleState> {
        use BranchLifecycleState::{Frozen, Running};
        let slot = self.slots.get(branch_id).map(|s| Arc::clone(&s))?;
        let before = {
            let mut route = slot.route.write().unwrap_or_else(|e| e.into_inner());
            let idle = (Utc::now() - route.last_active_at).to_std();
            let from = route.state;
            let can_park = from == Running || (from == Frozen && parked != Frozen);
            if !can_park || !idle.is_ok_and(|idle| idle >= idle_for) {
                return None;
            }
            route.state = parked;
            from
        };
        if slot.active_connections.load(Ordering::SeqCst) > 0 {
            self.unpark(branch_id, parked, before);
            return None;
        }
        Some(before)
    }

    /// Undo [`Self::park_if_idle`], unless somebody else changed the state since.
    pub(crate) fn unpark(
        &self,
        branch_id: &str,
        parked: BranchLifecycleState,
        before: BranchLifecycleState,
    ) {
        if let Some(slot) = self.slots.get(branch_id) {
            let mut route = slot.route.write().unwrap_or_else(|e| e.into_inner());
            if route.state == parked {
                route.state = before;
            }
        }
    }

    /// Stats for one branch: an O(1) lookup, unlike [`Self::all_stats`].
    pub fn stats(&self, branch_id: &str) -> Option<ProxyStats> {
        self.slots.get(branch_id).map(|s| s.stats())
    }

    /// Stats for every branch. Copies every route, so use [`Self::stats`] to look up one branch.
    pub fn all_stats(&self) -> Vec<ProxyStats> {
        self.slots.iter().map(|s| s.stats()).collect()
    }

    pub fn idle_candidates(&self) -> Vec<(BranchRoute, u32)> {
        self.slots
            .iter()
            .map(|entry| {
                let s = entry.value();
                (
                    s.route_snapshot(),
                    s.active_connections.load(Ordering::SeqCst),
                )
            })
            .collect()
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn route(id: &str, keys: &[&str]) -> BranchRoute {
        BranchRoute {
            branch_id: id.into(),
            project_slug: "p".into(),
            branch_slug: "b".into(),
            route_keys: keys.iter().map(|k| k.to_string()).collect(),
            state: BranchLifecycleState::Running,
            is_root: false,
            auto_scale_to_zero: false,
            last_active_at: Utc::now(),
            last_wake_ms: None,
        }
    }

    #[test]
    fn names_that_a_branch_loses_do_not_lead_to_it() {
        let table = BranchRouteTable::new();
        let owner = |name: &str| table.resolve(Some(name)).map(|r| r.branch_id);
        table.upsert(route("1", &["p/b", "b"]));
        table.upsert(route("1", &["p/b"]));
        assert_eq!((owner("p/b"), owner("b")), (Some("1".into()), None));
        table.set_route_keys("1", vec!["p/b".into(), "b".into()]);
        assert_eq!(owner("B"), Some("1".into()));

        // A name that another branch took over stays with that one.
        table.upsert(route("2", &["b"]));
        table.set_route_keys("1", vec!["p/b".into()]);
        assert_eq!(owner("b"), Some("2".into()));
        table.remove("1");
        table.set_route_keys("1", vec!["p/b".into()]);
        assert_eq!((owner("p/b"), owner("b")), (None, Some("2".into())));
        table.remove("2");
        assert!(table.keys.is_empty() && table.slots.is_empty());
    }

    #[test]
    fn a_burst_of_connections_stays_below_the_limit() {
        let table = BranchRouteTable::new();
        table.upsert(route("1", &["b"]));
        for _ in 0..50 {
            let barrier = std::sync::Barrier::new(4);
            let started: Vec<ConnGuard> = std::thread::scope(|s| {
                let burst: Vec<_> = (0..4)
                    .map(|_| {
                        s.spawn(|| {
                            barrier.wait();
                            (0..5).filter_map(|_| start(&table, 7)).collect::<Vec<_>>()
                        })
                    })
                    .collect();
                burst.into_iter().flat_map(|t| t.join().unwrap()).collect()
            });
            assert_eq!(started.len(), 7);
            assert_eq!(table.active_connections("1"), 7);
            drop(started);
        }
        assert_eq!(table.active_connections("1"), 0);
    }
    fn start(table: &BranchRouteTable, limit: usize) -> Option<ConnGuard> {
        match table.try_conn_start("1", limit) {
            ConnStart::Counted(guard) => Some(guard),
            ConnStart::LimitReached => None,
        }
    }

    #[test]
    fn adding_a_route_twice_at_once_loses_no_connection() {
        for _ in 0..200 {
            let table = BranchRouteTable::new();
            let barrier = std::sync::Barrier::new(4);
            let started: Vec<_> = std::thread::scope(|s| {
                let all: Vec<_> = (0..4)
                    .map(|_| {
                        s.spawn(|| {
                            barrier.wait();
                            table.upsert(route("1", &["b"]));
                            start(&table, 9)
                        })
                    })
                    .collect();
                all.into_iter().map(|t| t.join().unwrap()).collect()
            });
            assert_eq!(table.active_connections("1"), 4);
            drop(started);
            assert_eq!(table.active_connections("1"), 0);
        }
    }

    #[test]
    fn only_an_idle_branch_is_parked() {
        use BranchLifecycleState::{Frozen, Running, Stopped};
        let table = BranchRouteTable::new();
        table.upsert(route("1", &["b"]));
        let state = || table.get_by_id("1").unwrap().state;
        let hour = Duration::from_secs(3600);
        assert_eq!(table.park_if_idle("1", hour, Stopped), None);

        let used = start(&table, 1).unwrap();
        assert_eq!(table.park_if_idle("1", Duration::ZERO, Stopped), None);
        assert_eq!(state(), Running, "as it was");
        drop(used);

        let zero = Duration::ZERO;
        assert_eq!(table.park_if_idle("1", zero, Frozen), Some(Running));
        assert_eq!(table.park_if_idle("1", zero, Frozen), None);
        assert_eq!(table.park_if_idle("1", zero, Stopped), Some(Frozen));
        assert_eq!(table.park_if_idle("1", zero, Stopped), None);
        table.unpark("1", Stopped, Frozen);
        assert_eq!(state(), Frozen);
        // Somebody started it in the meantime.
        table.mark_running("1", None);
        table.unpark("1", Stopped, Frozen);
        assert_eq!(state(), Running);
        assert_eq!(table.park_if_idle("2", zero, Stopped), None);
    }

    #[test]
    fn stats_matches_the_all_stats_entry() {
        let table = BranchRouteTable::new();
        for id in ["a", "b", "c"] {
            table.upsert(route(id, &[id]));
        }
        let _open = table.try_conn_start("b", 2);
        drop(table.try_conn_start("b", 2));
        table.mark_running("b", Some(1.5));
        table.update_state("c", BranchLifecycleState::Stopped);

        let all = table.all_stats();
        assert_eq!(all.len(), 3);
        for entry in all {
            let one = table.stats(&entry.branch_id).unwrap();
            assert_eq!(format!("{one:?}"), format!("{entry:?}"));
        }
        let b = table.stats("b").unwrap();
        assert_eq!(
            (b.active_connections, b.total_connections, b.wake_count),
            (1, 2, 1)
        );

        assert!(table.stats("missing").is_none());
        table.remove("b");
        assert!(table.stats("b").is_none());
    }
}
