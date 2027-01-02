use std::borrow::Cow;
use std::collections::{HashMap, HashSet};
use std::net::SocketAddr;
use std::ops::Range;
use std::pin::Pin;
use std::sync::atomic::{AtomicBool, AtomicU8, Ordering};
use std::sync::{Arc, LazyLock, Mutex};
use std::task::{Context, Poll};
use std::time::{Duration, Instant};

use bytes::{Buf, BytesMut};
use kvist_sql::ast::{
    BinaryOp, ColumnDef, CopyHeader, CteBody, Expr, InsertSource, InsertStmt, Query, SelectItem,
    SetExpr, Statement, TableFactor, UpdateStmt,
};
use kvist_sql::catalog::{
    PREFIX_CAT_COMPOSITE, PREFIX_CAT_ENUM, PREFIX_CAT_FUNCTION, PREFIX_CAT_SEQUENCE,
    PREFIX_CAT_TABLE, PREFIX_CAT_VIEW, PREFIX_ROW, RowKeyBuf, TableNameLookup,
    encode_row_key_i64_stack, encode_row_key_uuid_stack,
};
use kvist_sql::copy::write_record;
use kvist_sql::extensions::PREFIX_CAT_EXTENSION;
use kvist_sql::time_zone::{SessionZone, use_zone};
use kvist_sql::types::{check_int_range, encode_value};
use kvist_sql::{
    BranchTier, ChannelAction, ClientWait, ColumnInfo, CompiledFor, DataType, FastMultiPlan,
    FastParams, GlobalMemoryBudget, Interrupt, PkUpdate, QueryResult, RowDecoder, RowStream,
    SESSION_TERMINATED, Session, SessionInlineMark, SessionLimits, SqlError, SqlResult,
    StatementCheckCache, TRANSACTION_TIMEOUT_MESSAGE, TableSchema, Value, parse_one,
};
use kvist_store::{BailReason, CommitEvent, KvistStore, LOCK_POLL};
use tokio::io::{AsyncRead, AsyncReadExt, AsyncWrite, AsyncWriteExt, DuplexStream, ReadBuf};
use tokio::net::{TcpListener, TcpStream};
use tokio::sync::{OwnedSemaphorePermit, Semaphore, broadcast, watch};
use tokio_rustls::TlsAcceptor;
use tracing::{debug, warn};

use crate::admission::{AdmissionError, FastPermit, QueryAdmission};
use crate::auth::{
    AuthMode, MAX_SASL_MESSAGE_LEN, ScramServerState, random_password, write_auth_sasl,
    write_auth_sasl_continue, write_auth_sasl_final,
};
use crate::client_stream::ClientStream;
use crate::codec::*;
use crate::drain::{Drain, DrainWatch, NEW_CLIENT_GRACE};
use crate::fingerprint::{COPY_FAILED, normalize, normalize_all};
use crate::offload::{OffloadPool, OffloadPriority, inline_exec_enabled};
use crate::startup::StartupParams;
use crate::telemetry::{Affected, BranchTelemetry, Running, TrackedQuery, Tracker};

const SSL_REQUEST_CODE: u32 = 80877103;
const GSS_REQUEST_CODE: u32 = 80877104;
const CANCEL_REQUEST_CODE: u32 = 80877102;
const BRANCH_DELETED: &str = "this branch was deleted";
const CREDENTIALS_ROTATED: &str = "branch password was rotated";
const LISTENER_STOPPED: &str = "terminating connection: branch listener stopped";
const MAX_MESSAGE_LEN: usize = 16 * 1024 * 1024;
/// Initial capacity for per-connection wire buffers.
const WIRE_BUF_INIT_CAP: usize = 16 * 1024;
/// Shrink an empty per-connection wire buffer back to [`WIRE_BUF_INIT_CAP`] once it exceeds this.
const WIRE_BUF_MAX_IDLE_CAP: usize = 64 * 1024;
/// Shrink empty reusable per-connection `Vec`s / maps once their capacity exceeds this.
const PORTAL_VEC_MAX_IDLE_CAP: usize = 64;

/// Maximum SQL text bytes allowed on a Tokio worker before offloading parse/execution.
const INLINE_MAX_SQL_BYTES: usize = 8 * 1024;
/// Maximum total bound parameter payload bytes allowed for an inline execution attempt.
const INLINE_MAX_PARAM_BYTES: usize = 32 * 1024;
/// Maximum estimated row payload bytes encoded directly on a Tokio worker before offloading.
const INLINE_MAX_ENCODE_BYTES: usize = 64 * 1024;
/// Cooperative yield interval while draining pipelined buffered frames inline on a Tokio worker.
const INLINE_YIELD_INTERVAL: Duration = Duration::from_micros(500);
/// Weighted frame stride between monotonic clock checks in `maybe_yield_inline`. Normal frames
/// (`Bind`, `FastPlan::PkSelect`, `FastPlan::MultiSelect`) count as 1 so a standard
/// `Bind + Execute + Sync` round-trip performs zero clock reads; general inline queries count as
/// [`INLINE_GENERAL_QUERY_FRAME_WEIGHT`] so two of them always trigger a clock check.
const INLINE_YIELD_FRAME_STRIDE: u16 = 16;
const INLINE_GENERAL_QUERY_FRAME_WEIGHT: u16 = 8;

/// Future wrapper that enables `WorkerBlockMode::PanicOnBlock` on every `poll` in debug/test
/// builds, so even `#[tokio::test]` suites (which don't use `server_runtime`) immediately panic
/// if any connection path blocks on a Tokio worker outside an inline or offload guard.
#[cfg(any(debug_assertions, test))]
struct PanicOnBlockFuture(Pin<Box<dyn std::future::Future<Output = ()> + Send>>);

#[cfg(any(debug_assertions, test))]
impl std::future::Future for PanicOnBlockFuture {
    type Output = ();

    fn poll(self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<Self::Output> {
        let _guard = kvist_store::enter_panic_on_block();
        self.get_mut().0.as_mut().poll(cx)
    }
}

/// RAII cleanup for an inline-to-offload `Interrupt` handoff: if admission wait, cancellation, or
/// task drop aborts before the offloaded re-run consumes the handoff, `Drop` clears `running`.
struct HandoffGuard {
    interrupt: Option<Arc<Interrupt>>,
}

impl HandoffGuard {
    fn inactive() -> Self {
        Self { interrupt: None }
    }

    fn arm(&mut self, interrupt: Arc<Interrupt>) {
        self.interrupt = Some(interrupt);
    }

    fn disarm(&mut self) {
        self.interrupt = None;
    }
}

impl Drop for HandoffGuard {
    fn drop(&mut self) {
        if let Some(interrupt) = self.interrupt.take() {
            interrupt.cancel_handoff();
        }
    }
}

/// Bounded estimator returning `false` once `values` exceed `budget` estimated bytes/nodes.
fn values_fit_budget(values: &[Value], budget: &mut usize) -> bool {
    for v in values {
        if !value_fits_budget(v, budget) {
            return false;
        }
    }
    true
}

fn value_fits_budget(v: &Value, budget: &mut usize) -> bool {
    let cost = match v {
        Value::Text(s) => s.len(),
        Value::Bytea(b) => b.len(),
        Value::Vector(v) => v.len().saturating_mul(4),
        Value::Array(items) => {
            if *budget <= items.len() {
                return false;
            }
            *budget -= items.len();
            return values_fit_budget(items, budget);
        }
        Value::Jsonb(j) => return json_fits_budget(j, budget),
        Value::Row(r) => return values_fit_budget(r.values(), budget),
        _ => 16,
    };
    if cost > *budget {
        return false;
    }
    *budget -= cost;
    true
}

fn json_fits_budget(j: &serde_json::Value, budget: &mut usize) -> bool {
    match j {
        serde_json::Value::Null | serde_json::Value::Bool(_) | serde_json::Value::Number(_) => {
            if *budget < 8 {
                return false;
            }
            *budget -= 8;
            true
        }
        serde_json::Value::String(s) => {
            let cost = s.len().saturating_add(4);
            if cost > *budget {
                return false;
            }
            *budget -= cost;
            true
        }
        serde_json::Value::Array(arr) => {
            if *budget < 8 {
                return false;
            }
            *budget -= 8;
            arr.iter().all(|v| json_fits_budget(v, budget))
        }
        serde_json::Value::Object(map) => {
            if *budget < 8 {
                return false;
            }
            *budget -= 8;
            map.iter().all(|(k, v)| {
                let kc = k.len().saturating_add(4);
                if kc > *budget {
                    return false;
                }
                *budget -= kc;
                json_fits_budget(v, budget)
            })
        }
    }
}

#[inline]
fn row_exceeds_inline_encode(row: &[Value]) -> bool {
    let mut budget = INLINE_MAX_ENCODE_BYTES;
    !values_fit_budget(row, &mut budget)
}

#[inline]
fn shrink_bytes_buf(buf: &mut BytesMut) {
    if buf.is_empty() && buf.capacity() > WIRE_BUF_MAX_IDLE_CAP {
        *buf = BytesMut::with_capacity(WIRE_BUF_INIT_CAP);
    }
}

#[inline]
fn shrink_read_bytes_buf(buf: &mut BytesMut, oversized: &mut bool) {
    if buf.is_empty() && (*oversized || buf.capacity() > WIRE_BUF_MAX_IDLE_CAP) {
        *buf = BytesMut::with_capacity(WIRE_BUF_INIT_CAP);
        *oversized = false;
    }
}
/// Maximum concurrent client connections per `PgWireServer` instance (prevents task/FD exhaustion).
pub const DEFAULT_MAX_CONNECTIONS: usize = 1024;
/// Maximum named prepared statements kept per wire connection (unnamed `""` is always allowed).
pub const MAX_PREPARED_STATEMENTS_PER_CONN: usize = 1_024;
/// Maximum named portals kept per wire connection (unnamed `""` is always allowed).
pub const MAX_PORTALS_PER_CONN: usize = 256;
/// How much either side of a connection within the process can send before the other one reads it.
const LOCAL_BUFFER_BYTES: usize = 64 * 1024;
/// Flush `COPY ... FROM STDIN` lines in 2 MiB chunks, and
/// enforce a default 256 MiB total staged limit (overridable via `KVIST_MAX_COPY_BYTES`) so
/// one client cannot exhaust process memory across projects.
const COPY_CHUNK_BYTES: usize = 2 * 1024 * 1024;
const DEFAULT_MAX_COPY_BYTES: usize = 256 * 1024 * 1024;

fn max_copy_bytes() -> usize {
    std::env::var("KVIST_MAX_COPY_BYTES")
        .ok()
        .and_then(|v| v.parse::<usize>().ok())
        .filter(|&n| n > 0)
        .unwrap_or(DEFAULT_MAX_COPY_BYTES)
}

const MAX_ACTIVITY_SQL_BYTES: usize = 4096;

fn truncate_activity_sql(sql: &str) -> Arc<str> {
    if sql.len() <= MAX_ACTIVITY_SQL_BYTES {
        return Arc::from(sql);
    }
    let mut end = MAX_ACTIVITY_SQL_BYTES;
    while end > 0 && !sql.is_char_boundary(end) {
        end -= 1;
    }
    Arc::from(&sql[..end])
}

fn parse_client_addr_port(addr: Option<&str>) -> (Option<String>, Option<i32>) {
    let Some(raw) = addr.map(str::trim).filter(|s| !s.is_empty()) else {
        return (None, None);
    };
    if let Ok(sa) = raw.parse::<SocketAddr>() {
        return (Some(sa.ip().to_string()), Some(i32::from(sa.port())));
    }
    if let Ok(ip) = raw.parse::<std::net::IpAddr>() {
        return (Some(ip.to_string()), None);
    }
    (None, None)
}

/// Prefix for internal fail-closed post-clone masking staging branches.
/// External PG-wire clients and normal branch commands must never see or connect to these.
pub const MASK_STAGE_BRANCH_PREFIX: &str = "__kvist_mask_";

/// Returns `true` if `branch` is an internal post-clone masking staging branch.
#[inline]
pub fn is_internal_mask_branch(branch: &str) -> bool {
    branch
        .trim()
        .get(..MASK_STAGE_BRANCH_PREFIX.len())
        .is_some_and(|prefix| prefix.eq_ignore_ascii_case(MASK_STAGE_BRANCH_PREFIX))
}

/// Pluggable route resolver so either a single `KvistStore` or multi-project Kvist server
/// can serve PostgreSQL wire connections directly without an external Postgres process.
pub trait StoreResolver: Send + Sync + 'static {
    /// Given connection startup metadata `(database, user, route_token)`, return `(KvistStore, branch_name)`.
    fn resolve(
        &self,
        database: &str,
        user: &str,
        route_token: Option<&str>,
    ) -> Result<(KvistStore, String), String>;

    /// Optional per-branch [`SessionLimits`] override for the resolved `(store, branch)`.
    ///
    /// Returning `None` (the default) falls back to the server-level limits configured on
    /// [`PgWireServer`].
    fn session_limits_for(&self, _store: &KvistStore, _branch: &str) -> Option<SessionLimits> {
        None
    }
}

/// Default single-store resolver: routes `@branch` / `options=endpoint=<branch>` directly to that branch.
pub struct SingleStoreResolver {
    pub store: KvistStore,
    pub default_branch: String,
}

impl StoreResolver for SingleStoreResolver {
    fn resolve(
        &self,
        _database: &str,
        _user: &str,
        route_token: Option<&str>,
    ) -> Result<(KvistStore, String), String> {
        let branch = route_token
            .filter(|s| !s.is_empty())
            .unwrap_or(&self.default_branch)
            .to_string();
        if is_internal_mask_branch(&branch) {
            return Err(format!("branch \"{branch}\" not found"));
        }
        // Verify branch exists
        self.store
            .branch_head(&branch)
            .map_err(|e| format!("branch \"{branch}\" not found: {e}"))?;
        Ok((self.store.clone(), branch))
    }
}

/// Resolver pinned to one branch and its permanent store branch ID.
///
/// Unlike [`SingleStoreResolver`], startup route tokens cannot redirect the connection to
/// another branch, and a branch deleted and recreated with the same name no longer matches
/// `expected_branch_id`.
pub struct PinnedBranchResolver {
    pub store: KvistStore,
    pub branch: String,
    pub expected_branch_id: u64,
}

impl StoreResolver for PinnedBranchResolver {
    fn resolve(
        &self,
        _database: &str,
        _user: &str,
        route_token: Option<&str>,
    ) -> Result<(KvistStore, String), String> {
        if let Some(tok) = route_token.filter(|s| !s.is_empty())
            && !tok.eq_ignore_ascii_case(&self.branch)
        {
            return Err(format!("branch \"{tok}\" not permitted on this listener"));
        }
        if is_internal_mask_branch(&self.branch) {
            return Err(format!("branch \"{}\" not found", self.branch));
        }
        match self.store.branch_id(&self.branch) {
            Some(id) if id == self.expected_branch_id => {
                Ok((self.store.clone(), self.branch.clone()))
            }
            _ => Err(format!("branch \"{}\" not found", self.branch)),
        }
    }
}

/// Plaintext or `rustls` TLS 1.3 connection stream, or one from within this process.
enum WireStream {
    Local(DuplexStream),
    Plain(TcpStream),
    Tls(Box<tokio_rustls::server::TlsStream<TcpStream>>),
}

impl AsyncRead for WireStream {
    fn poll_read(
        self: Pin<&mut Self>,
        cx: &mut Context<'_>,
        buf: &mut ReadBuf<'_>,
    ) -> Poll<std::io::Result<()>> {
        match self.get_mut() {
            WireStream::Local(s) => Pin::new(s).poll_read(cx, buf),
            WireStream::Plain(s) => Pin::new(s).poll_read(cx, buf),
            WireStream::Tls(s) => Pin::new(s).poll_read(cx, buf),
        }
    }
}

impl AsyncWrite for WireStream {
    fn poll_write(
        self: Pin<&mut Self>,
        cx: &mut Context<'_>,
        buf: &[u8],
    ) -> Poll<std::io::Result<usize>> {
        match self.get_mut() {
            WireStream::Local(s) => Pin::new(s).poll_write(cx, buf),
            WireStream::Plain(s) => Pin::new(s).poll_write(cx, buf),
            WireStream::Tls(s) => Pin::new(s).poll_write(cx, buf),
        }
    }

    fn poll_flush(self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<std::io::Result<()>> {
        match self.get_mut() {
            WireStream::Local(s) => Pin::new(s).poll_flush(cx),
            WireStream::Plain(s) => Pin::new(s).poll_flush(cx),
            WireStream::Tls(s) => Pin::new(s).poll_flush(cx),
        }
    }

    fn poll_shutdown(self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<std::io::Result<()>> {
        match self.get_mut() {
            WireStream::Local(s) => Pin::new(s).poll_shutdown(cx),
            WireStream::Plain(s) => Pin::new(s).poll_shutdown(cx),
            WireStream::Tls(s) => Pin::new(s).poll_shutdown(cx),
        }
    }
}

/// Shared pub/sub notification event `(channel_lowercase, payload, sender_pid)`.
#[derive(Clone, Debug)]
struct NotifyMsg {
    channel: String,
    payload: String,
    pid: i32,
}

const NOTIFY_QUEUE_LEN: usize = 4096;

/// Delivers notifications to the clients listening on a branch. Shared by all servers of a store.
///
/// Every branch has its own queue: notifications never cross branches, and a busy branch cannot
/// make clients of another one lose events. Queues exist only while someone listens.
#[derive(Clone, Default)]
pub struct NotifyHub {
    queues: Arc<Mutex<HashMap<String, Arc<BranchQueue>>>>,
}

struct BranchQueue {
    tx: broadcast::Sender<NotifyMsg>,
    commit_channels: Arc<CommitChannels>,
    table_names: Mutex<TableNameLookup>,
}

/// The channels that announce commits. Each connection that listens on one of them holds a clone
/// of its token, so that commits do no work for channels nobody listens on.
#[derive(Default)]
struct CommitChannels {
    branch: Arc<()>,
    reactive: Arc<()>,
}

/// A connection's place in the queue of its branch.
struct Subscription {
    rx: broadcast::Receiver<NotifyMsg>,
    commit_channels: Arc<CommitChannels>,
    /// Tokens of the commit channels it listens on.
    tokens: Vec<Arc<()>>,
}

impl Subscription {
    fn set_channels(&mut self, branch: &str, channels: &HashSet<String>) {
        let commits = &self.commit_channels;
        let mut tokens = Vec::new();
        if channels.contains(&branch_channel(branch)) {
            tokens.push(commits.branch.clone());
        }
        if channels.contains(REACTIVE_CHANNEL) {
            tokens.push(commits.reactive.clone());
        }
        self.tokens = tokens;
    }
}

impl NotifyHub {
    pub fn for_store(store: &KvistStore) -> Self {
        let hub = Self::default();
        attach_store_notifications(store, &hub);
        hub
    }

    fn subscribe(&self, branch: &str, channels: &HashSet<String>) -> Subscription {
        let mut queues = self.queues.lock().unwrap();
        queues.retain(|_, q| q.tx.receiver_count() > 0);
        let queue = queues.entry(branch.to_string()).or_insert_with(|| {
            Arc::new(BranchQueue {
                tx: broadcast::channel(NOTIFY_QUEUE_LEN).0,
                commit_channels: Arc::default(),
                table_names: Mutex::default(),
            })
        });
        let mut sub = Subscription {
            rx: queue.tx.subscribe(),
            commit_channels: queue.commit_channels.clone(),
            tokens: Vec::new(),
        };
        sub.set_channels(branch, channels);
        sub
    }

    fn queue(&self, branch: &str) -> Option<Arc<BranchQueue>> {
        let queues = self.queues.lock().unwrap();
        queues
            .get(branch)
            .filter(|q| q.tx.receiver_count() > 0)
            .cloned()
    }

    fn send(&self, branch: &str, msg: NotifyMsg) {
        if let Some(queue) = self.queue(branch) {
            let _ = queue.tx.send(msg);
        }
    }
}

fn extract_changed_tables_and_ddl(
    store: &KvistStore,
    ev: &CommitEvent,
    lookup: &Mutex<TableNameLookup>,
) -> (Vec<String>, bool) {
    if ev.full_branch_invalidation || (ev.written_keys.is_empty() && ev.deleted_ranges.is_empty()) {
        return (Vec::new(), false);
    }
    let mut table_ids_by_prefix: HashMap<Vec<u8>, HashSet<u32>> = HashMap::new();
    let mut table_names: HashSet<String> = HashSet::new();
    let mut ddl = false;
    for raw_key in &ev.written_keys {
        let inner = kvist_sql::catalog::strip_db_namespace(raw_key);
        let db_pref_len = raw_key.len() - inner.len();
        if inner.first() == Some(&PREFIX_ROW) && inner.len() >= 5 {
            let tid = u32::from_be_bytes(inner[1..5].try_into().unwrap());
            table_ids_by_prefix
                .entry(raw_key[..db_pref_len].to_vec())
                .or_default()
                .insert(tid);
        } else if inner.starts_with(PREFIX_CAT_TABLE) {
            ddl = true;
            let name = String::from_utf8_lossy(&inner[PREFIX_CAT_TABLE.len()..]).to_string();
            if !name.is_empty() {
                table_names.insert(name);
            }
        } else if inner.starts_with(PREFIX_CAT_VIEW)
            || inner.starts_with(PREFIX_CAT_ENUM)
            || inner.starts_with(PREFIX_CAT_COMPOSITE)
            || inner.starts_with(PREFIX_CAT_FUNCTION)
            || inner.starts_with(PREFIX_CAT_SEQUENCE)
            || inner.starts_with(PREFIX_CAT_EXTENSION)
        {
            ddl = true;
        }
    }
    for range in &ev.deleted_ranges {
        let Some(raw_start) = range.start.as_deref() else {
            continue;
        };
        let inner = kvist_sql::catalog::strip_db_namespace(raw_start);
        let db_pref_len = raw_start.len() - inner.len();
        if inner.first() == Some(&PREFIX_ROW) && inner.len() >= 5 {
            let tid = u32::from_be_bytes(inner[1..5].try_into().unwrap());
            table_ids_by_prefix
                .entry(raw_start[..db_pref_len].to_vec())
                .or_default()
                .insert(tid);
        } else if inner.first().is_none_or(|&b| b <= 0x01) {
            ddl = true;
        }
    }
    if !table_ids_by_prefix.is_empty()
        && let Ok(snap) = store.read_commit(ev.commit_id)
    {
        let mut lookup = lookup.lock().unwrap();
        for (pref, tids) in table_ids_by_prefix {
            table_names.extend(lookup.names(&snap, &pref, &tids).unwrap_or_default());
        }
    }
    let mut out: Vec<String> = table_names.into_iter().collect();
    out.sort();
    (out, ddl)
}

/// Read-set invalidations for the connection's own branch.
const REACTIVE_CHANNEL: &str = "kvist_reactive";

/// Every commit on `branch`.
fn branch_channel(branch: &str) -> String {
    format!("kvist_branch_{}", branch.to_ascii_lowercase())
}

fn attach_store_notifications(store: &KvistStore, hub: &NotifyHub) {
    // Closing the queue wakes idle listeners, which then see that their branch is gone.
    let queues = hub.queues.clone();
    store.on_branch_delete(move |branch| {
        queues.lock().unwrap().remove(branch);
    });
    let hub = hub.clone();
    // Uses `on_commit_event_with_store` so the closure never captures `KvistStore` (zero `Arc` cycle!).
    store.on_commit_event_with_store(move |store_ref, ev| {
        // Skip the catalog and read-set work unless someone gets to see the result.
        let Some(queue) = hub.queue(&ev.branch) else {
            return;
        };
        let listened = |token| Arc::strong_count(token) > 1;
        let to_branch = listened(&queue.commit_channels.branch);
        let mut to_reactive = listened(&queue.commit_channels.reactive);
        let mut invalidated = Vec::new();
        if to_reactive {
            invalidated = store_ref.reactive().match_commit(ev);
            to_reactive = !invalidated.is_empty() || ev.full_branch_invalidation;
        }
        if !to_branch && !to_reactive {
            return;
        }

        let (tables, ddl) = extract_changed_tables_and_ddl(store_ref, ev, &queue.table_names);

        // 1. Branch-level enriched commit notification (`kvist_branch_<branch>`).
        if to_branch {
            let mut branch_payload = serde_json::json!({
                "branch": ev.branch,
                "commit": ev.commit_id.0,
                "commitId": ev.commit_id.0,
                "timestampMs": ev.timestamp_ms,
                "tables": tables,
                "ddl": ddl,
                "resync": ev.full_branch_invalidation,
            });
            if ev.rewound {
                branch_payload["rewound"] = serde_json::Value::Bool(true);
            }
            let _ = queue.tx.send(NotifyMsg {
                channel: branch_channel(&ev.branch),
                payload: branch_payload.to_string(),
                pid: 0,
            });
        }

        // 2. Convex-grade ReadSet reactive invalidation (`kvist_reactive`).
        if to_reactive {
            let mut reactive_payload = serde_json::json!({
                "branch": ev.branch,
                "commit": ev.commit_id.0,
                "commitId": ev.commit_id.0,
                "timestampMs": ev.timestamp_ms,
                "invalidated": invalidated,
                "tables": tables,
                "ddl": ddl,
                "resync": ev.full_branch_invalidation,
            });
            if ev.rewound {
                reactive_payload["rewound"] = serde_json::Value::Bool(true);
            }
            let _ = queue.tx.send(NotifyMsg {
                channel: REACTIVE_CHANNEL.into(),
                payload: reactive_payload.to_string(),
                pid: 0,
            });
        }
    });
}

/// Error returned by [`CommitDurabilityHook::wait_commit_durable`] when a locally committed WAL
/// LSN could not be confirmed durable (e.g., primary self-fenced, strict sync standby timeout,
/// or S3 WAL fallback I/O failure).
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct CommitDurabilityError {
    /// Five-character PostgreSQL SQLSTATE (e.g. `"25006"`, `"57014"`, `"58030"`).
    pub sqlstate: &'static str,
    /// Human-readable diagnostic message emitted in the PG `ErrorResponse`.
    pub message: String,
}

impl CommitDurabilityError {
    pub fn new(sqlstate: &'static str, message: impl Into<String>) -> Self {
        Self {
            sqlstate,
            message: message.into(),
        }
    }
}

impl std::fmt::Display for CommitDurabilityError {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(f, "{} ({})", self.message, self.sqlstate)
    }
}

impl std::error::Error for CommitDurabilityError {}

/// Boxed future returned by [`CommitDurabilityHook::wait_commit_durable`].
pub type CommitDurabilityFuture<'a> =
    Pin<Box<dyn std::future::Future<Output = Result<(), CommitDurabilityError>> + Send + 'a>>;

/// Opt-in async durability barrier invoked after a SQL statement or transaction commits locally
/// to WAL and before `CommandComplete` / `ReadyForQuery` are flushed to the PostgreSQL client.
///
/// Used by HA clusters (`HaCoordinator`) to wait asynchronously on synchronous standby `KACK`
/// or `s3-wal-fallback` durability without blocking Tokio worker threads or offload pool slots.
/// Read-only queries that do not commit WAL never invoke this hook.
pub trait CommitDurabilityHook: Send + Sync + 'static {
    /// Wait until WAL LSN `lsn` is durably replicated, or return a PostgreSQL SQLSTATE error.
    fn wait_commit_durable(&self, lsn: u64) -> CommitDurabilityFuture<'_>;
}

impl<T: CommitDurabilityHook + ?Sized> CommitDurabilityHook for Arc<T> {
    fn wait_commit_durable(&self, lsn: u64) -> CommitDurabilityFuture<'_> {
        (**self).wait_commit_durable(lsn)
    }
}

/// Native async Tokio PostgreSQL Wire Protocol v3 server.
/// Supports Simple Query, Extended Query (`Parse`/`Bind`/`Describe`/`Execute`/`Close`/`Sync`),
/// Text & Binary codecs, `COPY ... FROM STDIN`, `LISTEN`/`NOTIFY` + reactive branch commit notifications,
/// `SCRAM-SHA-256` auth, and `rustls` TLS (`SSLRequest`)!
pub struct PgWireServer {
    resolver: Arc<dyn StoreResolver>,
    auth: AuthMode,
    tls: Option<TlsAcceptor>,
    login_timeout: Duration,
    permits: Arc<Semaphore>,
    hub: NotifyHub,
    session_epoch: Option<watch::Receiver<u64>>,
    session_limits: SessionLimits,
    session_limits_rx: Option<watch::Receiver<SessionLimits>>,
    per_branch_standard_limits: Option<SessionLimits>,
    memory_budget: Option<Arc<GlobalMemoryBudget>>,
    admission: Option<Arc<QueryAdmission>>,
    admission_branch_id: Option<Arc<str>>,
    telemetry: Option<Arc<BranchTelemetry>>,
    commit_durability: Option<Arc<dyn CommitDurabilityHook>>,
    drain: Drain,
    fast_multi_enabled: bool,
    inline_exec: bool,
}

/// Same as PostgreSQL's default `authentication_timeout`.
const LOGIN_TIMEOUT: Duration = Duration::from_secs(60);

/// Running sessions by the key that lets a client cancel their statements.
static CANCEL_KEYS: LazyLock<Mutex<CancelKeys>> = LazyLock::new(Mutex::default);

type CancelKeys = HashMap<(i32, i32), Arc<Interrupt>>;

struct CancelKey(i32, i32);

impl CancelKey {
    fn register(session: &Session) -> Self {
        let pid = session.backend_pid();
        let key = Self(pid, rand::random());
        let mut keys = CANCEL_KEYS.lock().unwrap();
        keys.insert((key.0, key.1), session.interrupt());
        key
    }
}

impl Drop for CancelKey {
    fn drop(&mut self) {
        CANCEL_KEYS.lock().unwrap().remove(&(self.0, self.1));
    }
}

impl PgWireServer {
    pub fn new(store: KvistStore) -> Self {
        let hub = NotifyHub::for_store(&store);
        Self {
            resolver: Arc::new(SingleStoreResolver {
                store,
                default_branch: "main".into(),
            }),
            auth: AuthMode::Trust,
            tls: None,
            login_timeout: LOGIN_TIMEOUT,
            permits: Arc::new(Semaphore::new(DEFAULT_MAX_CONNECTIONS)),
            hub,
            session_epoch: None,
            session_limits: SessionLimits::unlimited(),
            session_limits_rx: None,
            per_branch_standard_limits: None,
            memory_budget: None,
            admission: None,
            admission_branch_id: None,
            telemetry: None,
            commit_durability: None,
            drain: Drain::default(),
            fast_multi_enabled: true,
            inline_exec: inline_exec_enabled(),
        }
    }

    pub fn with_resolver(resolver: Arc<dyn StoreResolver>) -> Self {
        let hub = NotifyHub::default();
        Self {
            resolver,
            auth: AuthMode::Trust,
            tls: None,
            login_timeout: LOGIN_TIMEOUT,
            permits: Arc::new(Semaphore::new(DEFAULT_MAX_CONNECTIONS)),
            hub,
            session_epoch: None,
            session_limits: SessionLimits::unlimited(),
            session_limits_rx: None,
            per_branch_standard_limits: None,
            memory_budget: None,
            admission: None,
            admission_branch_id: None,
            telemetry: None,
            commit_durability: None,
            drain: Drain::default(),
            fast_multi_enabled: true,
            inline_exec: inline_exec_enabled(),
        }
    }

    /// Enable or disable multi-row `FastMultiPlan` shortcuts (used by differential tests).
    #[doc(hidden)]
    pub fn with_fast_multi(mut self, enabled: bool) -> Self {
        self.fast_multi_enabled = enabled;
        self
    }

    /// Override whether inline execution on Tokio workers is enabled for this server
    /// (defaults to `KVIST_INLINE_EXEC`, which is `true`).
    pub fn with_inline_exec(mut self, enabled: bool) -> Self {
        self.inline_exec = enabled;
        self
    }

    /// Wire a shared per-store `NotifyHub` onto this server (avoids duplicate listeners per branch).
    pub fn with_notify_hub(mut self, hub: &NotifyHub) -> Self {
        self.hub = hub.clone();
        self
    }

    /// Wire durable CoW commit & reactive ReadSet invalidation notifications from `store`
    /// onto this server's `LISTEN`/`NOTIFY` hub (`kvist_branch_<branch>` and `kvist_reactive`).
    pub fn with_store_notifications(self, store: &KvistStore) -> Self {
        attach_store_notifications(store, &self.hub);
        self
    }

    /// Enable PostgreSQL `SCRAM-SHA-256` challenge-response password authentication.
    pub fn with_auth(mut self, auth: AuthMode) -> Self {
        self.auth = auth;
        self
    }

    /// Enable TLS (`SSLRequest` -> `'S'` -> `rustls` TLS 1.3 handshake) on PostgreSQL wire connections.
    pub fn with_tls(mut self, acceptor: TlsAcceptor) -> Self {
        self.tls = Some(acceptor);
        self
    }

    /// How long a client may take to log in before it is disconnected.
    pub fn with_login_timeout(mut self, timeout: Duration) -> Self {
        self.login_timeout = timeout;
        self
    }

    /// Maximum concurrent connections accepted by this server.
    pub fn with_max_connections(mut self, max_connections: usize) -> Self {
        self.permits = Arc::new(Semaphore::new(max_connections.max(1)));
        self
    }

    /// Watch a monotonic credential epoch for this listener. Whenever the value changes,
    /// active sessions authenticated under an older epoch are terminated with SQLSTATE `57P01`.
    pub fn with_session_epoch(mut self, epoch: watch::Receiver<u64>) -> Self {
        self.session_epoch = Some(epoch);
        self
    }

    /// Enforce branch-tier timeout defaults and non-overridable upper ceilings on every new
    /// session accepted by this server.
    pub fn with_session_limits(mut self, limits: SessionLimits) -> Self {
        self.session_limits = limits;
        self.session_limits_rx = None;
        self.per_branch_standard_limits = None;
        self
    }

    /// Configure server-enforced timeout limits for a [`BranchTier`].
    pub fn with_branch_tier(self, tier: BranchTier, standard_limits: SessionLimits) -> Self {
        self.with_session_limits(SessionLimits::resolve_for_tier(tier, standard_limits))
    }

    /// Watch live [`SessionLimits`] updates (e.g. when branch protection is toggled dynamically).
    pub fn with_session_limits_watch(mut self, limits: watch::Receiver<SessionLimits>) -> Self {
        self.session_limits = *limits.borrow();
        self.session_limits_rx = Some(limits);
        self.per_branch_standard_limits = None;
        self
    }

    /// Classify each resolved branch per connection on a multi-branch listener: `main` runs as
    /// [`BranchTier::Protected`] (`SessionLimits::unlimited()`) and every other branch runs as
    /// [`BranchTier::Standard`] with `standard_limits`.
    ///
    /// A custom [`StoreResolver::session_limits_for`] implementation takes precedence when it
    /// returns `Some(...)`.
    pub fn with_per_branch_limits(mut self, standard_limits: SessionLimits) -> Self {
        self.per_branch_standard_limits = Some(SessionLimits {
            tier: BranchTier::Standard,
            ..standard_limits
        });
        self
    }

    /// Share a [`GlobalMemoryBudget`] across branches to enforce global/tiered query memory
    /// caps and proactive `BranchTier::Standard` OOM shedding.
    pub fn with_memory_budget(mut self, budget: Arc<GlobalMemoryBudget>) -> Self {
        self.memory_budget = Some(budget);
        self
    }

    /// Share a [`QueryAdmission`] scheduler across branches to protect `BranchTier::Protected`
    /// traffic from noisy-neighbor `BranchTier::Standard` workloads.
    pub fn with_admission(mut self, admission: Arc<QueryAdmission>) -> Self {
        self.admission = Some(admission);
        self
    }

    /// Pin an explicit globally-unique branch key for per-branch admission accounting (e.g. the
    /// control-plane branch UUID when sharing one [`QueryAdmission`] across multiple projects).
    pub fn with_admission_branch_id(mut self, branch_id: impl Into<Arc<str>>) -> Self {
        self.admission_branch_id = Some(branch_id.into());
        self
    }

    /// Report sessions and queries to `telemetry`.
    pub fn with_telemetry(mut self, telemetry: Arc<BranchTelemetry>) -> Self {
        self.telemetry = Some(telemetry);
        self
    }

    /// Attach an opt-in async commit durability barrier (e.g. HA sync `KACK` / `s3-wal-fallback`)
    /// awaited after local WAL commit and before `CommandComplete` / `ReadyForQuery` are flushed.
    ///
    /// Standalone servers leave this unset (`None`) for zero overhead.
    pub fn with_commit_durability(mut self, hook: Arc<dyn CommitDurabilityHook>) -> Self {
        self.commit_durability = Some(hook);
        self
    }

    /// End the sessions of this server together with those of others.
    pub fn with_drain(mut self, drain: Drain) -> Self {
        self.drain = drain;
        self
    }

    pub fn drain(&self) -> Drain {
        self.drain.clone()
    }

    pub async fn bind_and_serve(
        &self,
        addr: SocketAddr,
        mut shutdown: watch::Receiver<bool>,
    ) -> std::io::Result<()> {
        let listener = TcpListener::bind(addr).await?;
        self.serve_listener(listener, &mut shutdown).await
    }

    /// Accept connections until `shutdown` changes, which ends their sessions at once, or until
    /// [`Self::drain`] starts.
    pub async fn serve_listener(
        &self,
        listener: TcpListener,
        shutdown: &mut watch::Receiver<bool>,
    ) -> std::io::Result<()> {
        let mut draining = std::pin::pin!(self.drain.started());
        loop {
            tokio::select! {
                () = &mut draining => break,
                changed = shutdown.changed() => {
                    // A dropped sender can never signal again; treat it as a shutdown.
                    if changed.is_err() || *shutdown.borrow() {
                        break;
                    }
                }
                accept_res = listener.accept() => {
                    let (mut stream, peer) = match accept_res {
                        Ok(conn) => conn,
                        // Transient (client reset, out of file descriptors): keep serving.
                        Err(e) => {
                            warn!(error = %e, "pgwire accept failed");
                            tokio::time::sleep(Duration::from_millis(50)).await;
                            continue;
                        }
                    };
                    let Ok(permit) = Arc::clone(&self.permits).try_acquire_owned() else {
                        let _ = stream.write_all(&too_many_clients()).await;
                        continue;
                    };
                    let _ = stream.set_nodelay(true);
                    self.spawn_session(
                        WireStream::Plain(stream),
                        Some(peer),
                        permit,
                        shutdown.clone(),
                        true,
                    );
                }
            }
        }
        Ok(())
    }

    /// Connect to this server from within the process, without a socket in between. Returns the
    /// client's end. The session ends when `shutdown` changes, like those of `serve_listener`.
    /// `drains` says if a drain ends it when it is idle, or only when time is up.
    ///
    /// Must be called on a Tokio runtime.
    pub fn connect(&self, shutdown: watch::Receiver<bool>, drains: bool) -> DuplexStream {
        let (client, mut server) = tokio::io::duplex(LOCAL_BUFFER_BYTES);
        match Arc::clone(&self.permits).try_acquire_owned() {
            Ok(permit) => {
                self.spawn_session(WireStream::Local(server), None, permit, shutdown, drains)
            }
            Err(_) => {
                tokio::spawn(async move {
                    // Let the client send its startup packet first. It does not expect to fail.
                    let _ = server.read(&mut [0u8; 1024]).await;
                    let _ = server.write_all(&too_many_clients()).await;
                });
            }
        }
        client
    }

    fn spawn_session(
        &self,
        stream: WireStream,
        peer: Option<SocketAddr>,
        permit: OwnedSemaphorePermit,
        shutdown_rx: watch::Receiver<bool>,
        drains: bool,
    ) {
        let resolver = Arc::clone(&self.resolver);
        let auth = self.auth.clone();
        let tls = self.tls.clone();
        let login_timeout = self.login_timeout;
        let hub = self.hub.clone();
        let epoch_rx = self.session_epoch.clone();
        let limits = self
            .session_limits_rx
            .as_ref()
            .map_or(self.session_limits, |rx| *rx.borrow());
        let per_branch_standard_limits = self.per_branch_standard_limits;
        let memory_budget = self.memory_budget.clone();
        let admission = self.admission.clone();
        let admission_branch_id = self.admission_branch_id.clone();
        let telemetry = self.telemetry.clone();
        let commit_durability = self.commit_durability.clone();
        let drain = self.drain.clone();
        let fast_multi_enabled = self.fast_multi_enabled;
        let inline_exec = self.inline_exec;
        // Not in the task, or a drain could miss a connection that was just accepted.
        let connected = drain.connection();
        let task = async move {
            let _permit = permit;
            let _connected = connected;
            let login = log_in(
                stream,
                peer,
                resolver,
                auth,
                tls,
                epoch_rx.clone(),
                limits,
                per_branch_standard_limits,
                memory_budget,
            );
            let login = tokio::select! {
                res = tokio::time::timeout(login_timeout, login) => {
                    res.unwrap_or_else(|_| Err(std::io::ErrorKind::TimedOut.into()))
                }
                () = drain.login_cut_off() => Err(std::io::ErrorKind::ConnectionAborted.into()),
            };
            let res = match login {
                Ok(Some(mut client)) => {
                    client.session.set_fast_multi_enabled(fast_multi_enabled);
                    let revocation = Revocation {
                        shutdown: shutdown_rx,
                        epoch: epoch_rx,
                        login_epoch: client.login_epoch,
                        drain: drain.watch(),
                        drains,
                    };
                    handle_connection(
                        client,
                        hub,
                        revocation,
                        telemetry,
                        admission,
                        admission_branch_id,
                        commit_durability,
                        inline_exec,
                    )
                    .await
                }
                Ok(None) => Ok(()),
                Err(e) => Err(e),
            };
            if let Err(e) = res {
                debug!(?peer, error = %e, "pgwire connection closed");
            }
        };
        #[cfg(any(debug_assertions, test))]
        tokio::spawn(PanicOnBlockFuture(Box::pin(task)));
        #[cfg(not(any(debug_assertions, test)))]
        tokio::spawn(task);
    }
}

fn too_many_clients() -> BytesMut {
    let mut err = BytesMut::new();
    write_error_response(&mut err, "53300", "sorry, too many clients already");
    err
}

enum WriteChunk {
    Done,
    Flush,
    LargeRow(Vec<Value>),
}

/// What a statement was compiled for: table ids and columns depend on the schema version, the
/// branch, and the search path.
struct PlanScope {
    catalog_ver: u64,
    branch: String,
    search_path: Option<String>,
}

impl PlanScope {
    /// Take this before looking up tables: a concurrent DDL statement then invalidates the plan
    /// instead of being missed. `None` if the session sees tables that no version describes.
    fn of(session: &Session) -> Option<Self> {
        if session.has_staged_ddl() || session.is_as_of_pinned() {
            return None;
        }
        Some(Self {
            catalog_ver: session.visible_catalog_version(),
            branch: session.branch().to_string(),
            search_path: session.setting("search_path").map(str::to_string),
        })
    }

    fn matches(&self, session: &Session) -> bool {
        self.catalog_ver == session.visible_catalog_version()
            && self.branch == session.branch()
            && self.search_path.as_deref() == session.setting("search_path")
            && !session.has_staged_ddl()
            && !session.is_as_of_pinned()
    }
}

/// An integer in a statement.
#[derive(Clone, Copy)]
enum IntArg {
    /// 0-based parameter index (`$1` => `0`).
    Param(usize),
    Literal(i64),
}

impl IntArg {
    fn of(expr: &Expr) -> Option<Self> {
        match expr {
            Expr::Param(n) if (1..=8).contains(n) => Some(Self::Param(*n - 1)),
            Expr::Literal(Value::Int64(v)) => Some(Self::Literal(*v)),
            _ => None,
        }
    }

    /// `None` if this is not an integer after all.
    fn get(self, portal: Option<&Portal>) -> Option<i64> {
        match self {
            Self::Param(i) => portal?.int_param(i)?,
            Self::Literal(v) => Some(v),
        }
    }

    /// `None` if not an integer; `Some(None)` if NULL.
    fn get_opt(self, portal: Option<&Portal>) -> Option<Option<i64>> {
        match self {
            Self::Param(i) => portal?.int_param(i),
            Self::Literal(v) => Some(Some(v)),
        }
    }

    fn is_null(self, portal: &Portal) -> bool {
        matches!(self, Self::Param(i) if portal.int_param(i) == Some(None))
    }
}

/// A `LIMIT` or `OFFSET` clause in a fast-path select.
#[derive(Clone, Copy)]
enum LimitArg {
    None,
    Null,
    Int(IntArg),
}

impl LimitArg {
    fn of(expr: Option<&Expr>) -> Option<Self> {
        match expr {
            None => Some(Self::None),
            Some(Expr::Literal(Value::Null)) => Some(Self::Null),
            Some(e) => IntArg::of(e).map(Self::Int),
        }
    }

    /// `None` means fall back to the general executor (negative or non-integer).
    /// `Some(None)` means unbounded `LIMIT` or `OFFSET 0`.
    fn eval(self, portal: &Portal) -> Option<Option<u64>> {
        match self {
            Self::None | Self::Null => Some(None),
            Self::Int(arg) => match arg.get_opt(Some(portal))? {
                None => Some(None),
                Some(n) if n >= 0 => Some(Some(n as u64)),
                Some(_) => None,
            },
        }
    }
}

/// A UUID in a fast-path key lookup.
#[derive(Clone, Copy)]
enum UuidArg {
    Param(usize),
    Literal(uuid::Uuid),
}

impl UuidArg {
    fn of(expr: &Expr) -> Option<Self> {
        match expr {
            Expr::Param(n) if *n >= 1 => Some(Self::Param(*n - 1)),
            Expr::Literal(Value::Uuid(u)) => Some(Self::Literal(*u)),
            Expr::Literal(Value::Text(s)) => uuid::Uuid::parse_str(s).ok().map(Self::Literal),
            Expr::Cast {
                expr,
                data_type: DataType::Uuid,
                ..
            } => Self::of(expr),
            _ => None,
        }
    }

    fn get(self, portal: &Portal) -> Option<uuid::Uuid> {
        match self {
            Self::Literal(u) => Some(u),
            Self::Param(i) => {
                if portal.fast_i64_valid || i >= portal.param_count {
                    return None;
                }
                match portal.params.get(i)? {
                    Value::Uuid(u) => Some(*u),
                    Value::Text(s) => uuid::Uuid::parse_str(s).ok(),
                    _ => None,
                }
            }
        }
    }
}

/// A plain `TEXT`/`VARCHAR` value in a fast-path key lookup.
#[derive(Clone)]
enum TextArg {
    Param(usize),
    Literal(String),
}

impl TextArg {
    fn of(expr: &Expr) -> Option<Self> {
        match expr {
            Expr::Param(n) if *n >= 1 => Some(Self::Param(*n - 1)),
            Expr::Literal(Value::Text(s)) => Some(Self::Literal(s.clone())),
            Expr::Cast {
                expr,
                data_type: DataType::Text,
                type_name: None,
                numeric_precision: None,
                ..
            } => Self::of(expr),
            _ => None,
        }
    }

    fn get<'a>(&'a self, portal: &'a Portal) -> Option<&'a str> {
        match self {
            Self::Literal(s) => Some(s.as_str()),
            Self::Param(i) => {
                if portal.fast_i64_valid || *i >= portal.param_count {
                    return None;
                }
                match portal.params.get(*i)? {
                    Value::Text(s) => Some(s.as_str()),
                    _ => None,
                }
            }
        }
    }
}

/// One column's key value in a composite primary key lookup.
enum KeyPart {
    Int(IntArg),
    Uuid(UuidArg),
    Text(TextArg),
}

/// Primary key lookup shape for `PkSelectPlan`.
enum PkKey {
    /// Single-column integer primary key (`INT2`/`INT4`/`INT8`): 14-byte stack key.
    Int(IntArg),
    /// Single-column `UUID` primary key: 22-byte stack key.
    Uuid(UuidArg),
    /// Single-column plain `TEXT`/`VARCHAR` primary key (excludes `ENUM`).
    Text(TextArg),
    /// Composite primary key (`>= 2` columns of int, uuid, or plain text).
    Composite(Vec<KeyPart>),
}

/// Projection mask stored inline for tables up to 64 columns and on the heap for wider tables.
enum ProjMask {
    Inline([bool; 64]),
    Heap(Vec<bool>),
}

impl ProjMask {
    fn new(proj_cols: &[usize], max_col: usize) -> Self {
        if max_col <= 64 {
            let mut m = [false; 64];
            for &ci in proj_cols {
                m[ci] = true;
            }
            Self::Inline(m)
        } else {
            let mut m = vec![false; max_col];
            for &ci in proj_cols {
                m[ci] = true;
            }
            Self::Heap(m)
        }
    }

    #[inline]
    fn as_slice(&self, max_col: usize) -> &[bool] {
        match self {
            Self::Inline(m) => &m[..max_col],
            Self::Heap(m) => m,
        }
    }
}

/// Projected columns for `PkSelectPlan`, avoiding heap allocations for single-column lookups.
enum PkProj {
    Single(usize),
    Many {
        cols: Vec<usize>,
        mask: ProjMask,
        max_col: usize,
    },
}

/// `SELECT columns FROM [schema.]t WHERE <pk lookup> [AND 1=1] [LIMIT ..] [OFFSET ..]`
struct PkSelectPlan {
    scope: PlanScope,
    table_id: u32,
    decoder: RowDecoder,
    pk: PkKey,
    limit: LimitArg,
    offset: LimitArg,
    proj: PkProj,
    /// `None` borrows `portal.ps.cols` (zero-copy `Parse`); `Some` is used when compiled without `described`.
    col_infos: Option<Vec<ColumnInfo>>,
}

/// `UPDATE t SET col = $1 WHERE pk = $2`, or `SET col = col +/- $1`
struct PkUpdatePlan {
    scope: PlanScope,
    catalog_key: Vec<u8>,
    table_id: u32,
    pk: IntArg,
    column: usize,
    data_type: DataType,
    value: IntArg,
    is_add: bool,
    negate: bool,
}

enum InsertCol {
    Int {
        arg: IntArg,
        nullable: bool,
        data_type: DataType,
    },
    /// `now()`, for a column with or without a time zone.
    Now {
        zoned: bool,
    },
    Null,
}

/// `INSERT INTO t VALUES (...)` into a table without a key (e.g. `pgbench_history`).
struct KeylessInsertPlan {
    scope: PlanScope,
    catalog_key: Vec<u8>,
    table_id: u32,
    cols: Vec<InsertCol>,
}

/// Prepared statements that need no planning. Anything unusual about the session or the
/// parameters makes them go through `Session::execute_stmt` instead.
// Keep `PkSelectPlan` inline to avoid a heap allocation on every unprepared `Parse`.
#[allow(clippy::large_enum_variant)]
enum FastPlan {
    PkSelect(PkSelectPlan),
    MultiSelect(Box<FastMultiPlan>),
    PkUpdate(PkUpdatePlan),
    KeylessInsert(KeylessInsertPlan),
}

/// Outcome of attempting a compiled [`FastPlan`].
enum FastRunOutcome {
    /// Fast plan handled the statement and wrote its response to `out`.
    Done(Affected),
    /// Fast plan did not apply (e.g. schema/limit/type mismatch); fall back to the general path.
    Fallback,
    /// Fast select bailed with `NeedsOffload` (cold page or oversized row); skip a redundant
    /// second inline attempt on the general path and go straight to offload.
    Offload(BailReason),
}

impl FastPlan {
    #[cfg(test)]
    fn compile(
        session: &Session,
        stmt: &Statement,
        described: Option<&[ColumnInfo]>,
    ) -> Option<Self> {
        Self::compile_with_params(session, stmt, described, &[])
    }

    fn compile_with_params(
        session: &Session,
        stmt: &Statement,
        described: Option<&[ColumnInfo]>,
        param_types: &[Option<DataType>],
    ) -> Option<Self> {
        match stmt {
            Statement::Query(q) => {
                if let Some(mut plan) = compile_pk_select(session, q, described) {
                    if let Some(cols) = plan.col_infos.as_mut() {
                        session.name_types(stmt, &[], cols);
                    }
                    Some(Self::PkSelect(plan))
                } else {
                    FastMultiPlan::compile(session, stmt, q, described, param_types)
                        .map(|p| Self::MultiSelect(Box::new(p)))
                }
            }
            Statement::Update(upd) => compile_pk_update(session, upd).map(Self::PkUpdate),
            Statement::Insert(ins) => compile_keyless_insert(session, ins).map(Self::KeylessInsert),
            _ => None,
        }
    }

    /// Writes the result to `out`, or returns [`FastRunOutcome::Fallback`] /
    /// [`FastRunOutcome::Offload`] if the general executor must run.
    async fn run<'a>(
        &self,
        session: &mut Session,
        portal: &Portal,
        out: &mut BytesMut,
        permit: &mut Option<FastPermit<'a>>,
        durability: Option<CommitDurabilityWait<'_>>,
    ) -> Result<FastRunOutcome, Stop> {
        if !session.allows_fast_path() {
            return Ok(FastRunOutcome::Fallback);
        }
        let written = match self {
            Self::PkSelect(plan) => {
                if !plan.scope.matches(session) {
                    return Ok(FastRunOutcome::Fallback);
                }
                let out_len = out.len();
                // O(1) single-key lookup: skip monotonic clock read, still guard cold pages/big rows.
                let inline = kvist_store::enter_inline_guard_no_clock();
                let res = plan.run(session, portal, out);
                let triggered = inline.offload_triggered();
                let reason = inline.bail_reason();
                drop(inline);
                if triggered && !res.as_ref().is_err_and(SqlError::is_needs_offload) {
                    debug_assert!(false, "NeedsOffload was swallowed inside PkSelectPlan::run");
                    out.truncate(out_len);
                    return Ok(FastRunOutcome::Offload(reason));
                }
                return match res {
                    Ok(Some(done)) => Ok(FastRunOutcome::Done(done)),
                    Ok(None) => Ok(FastRunOutcome::Fallback),
                    Err(e) if e.is_needs_offload() => {
                        debug_assert_eq!(
                            out.len(),
                            out_len,
                            "PkSelectPlan wrote bytes before NeedsOffload"
                        );
                        out.truncate(out_len);
                        Ok(FastRunOutcome::Offload(reason))
                    }
                    Err(e) => Err(Stop::Sql(e)),
                };
            }
            Self::MultiSelect(plan) => {
                let out_len = out.len();
                // MultiSelect can touch up to 128 rows: keep the single clock read and bail guard.
                let inline = kvist_store::enter_inline_guard();
                let res = run_multi_select(plan, session, portal, out);
                let triggered = inline.offload_triggered();
                let reason = inline.bail_reason();
                drop(inline);
                if triggered && !res.as_ref().is_err_and(SqlError::is_needs_offload) {
                    debug_assert!(false, "NeedsOffload was swallowed inside run_multi_select");
                    out.truncate(out_len);
                    return Ok(FastRunOutcome::Offload(reason));
                }
                return match res {
                    Ok(Some(done)) => Ok(FastRunOutcome::Done(done)),
                    Ok(None) => Ok(FastRunOutcome::Fallback),
                    Err(e) if e.is_needs_offload() => {
                        out.truncate(out_len);
                        Ok(FastRunOutcome::Offload(reason))
                    }
                    Err(e) => Err(Stop::Sql(e)),
                };
            }
            Self::PkUpdate(plan) if session.allows_fast_write() => {
                if !plan.scope.matches(session) {
                    return Ok(FastRunOutcome::Fallback);
                }
                (plan.run(session, Some(portal), permit, durability).await?).map(|n| ("UPDATE", n))
            }
            Self::KeylessInsert(plan) if session.allows_fast_write() => {
                if !plan.scope.matches(session) {
                    return Ok(FastRunOutcome::Fallback);
                }
                (plan.run(session, portal, permit, durability).await?).map(|n| ("INSERT 0", n))
            }
            Self::PkUpdate(_) | Self::KeylessInsert(_) => return Ok(FastRunOutcome::Fallback),
        };
        Ok(match written {
            Some((tag, n)) => FastRunOutcome::Done(complete(out, &format!("{tag} {n}"))),
            None => FastRunOutcome::Fallback,
        })
    }
}

#[inline(never)]
fn run_multi_select(
    plan: &FastMultiPlan,
    session: &mut Session,
    portal: &Portal,
    out: &mut BytesMut,
) -> SqlResult<Option<Affected>> {
    let col_infos = plan.col_infos().unwrap_or(&portal.ps.cols);
    let params = if portal.fast_i64_valid {
        FastParams::Ints(&portal.fast_i64_params[..portal.param_count])
    } else {
        FastParams::Values(&portal.params)
    };
    let saved_len = out.len();
    let _zone_guard = session.use_time_zone();
    let res = plan.run(session, params, &portal.ps.param_types, |row| {
        write_data_row(out, row, col_infos, &portal.result_formats)?;
        if out.len().saturating_sub(saved_len) > INLINE_MAX_ENCODE_BYTES {
            kvist_store::mark_offload_triggered();
            return Err(SqlError::needs_offload());
        }
        Ok(())
    });
    match res {
        Ok(Some(rows)) => {
            const SELECT_TAGS: [&str; 21] = [
                "SELECT 0",
                "SELECT 1",
                "SELECT 2",
                "SELECT 3",
                "SELECT 4",
                "SELECT 5",
                "SELECT 6",
                "SELECT 7",
                "SELECT 8",
                "SELECT 9",
                "SELECT 10",
                "SELECT 11",
                "SELECT 12",
                "SELECT 13",
                "SELECT 14",
                "SELECT 15",
                "SELECT 16",
                "SELECT 17",
                "SELECT 18",
                "SELECT 19",
                "SELECT 20",
            ];
            if let Some(tag) = SELECT_TAGS.get(rows as usize) {
                write_command_complete(out, tag);
            } else {
                write_command_complete(out, &format!("SELECT {rows}"));
            }
            Ok(Some(Affected::returned(rows)))
        }
        Ok(None) => {
            out.truncate(saved_len);
            Ok(None)
        }
        Err(e) => {
            out.truncate(saved_len);
            if !e.is_needs_offload() {
                session.fail_transaction();
            }
            Err(e)
        }
    }
}

impl PkSelectPlan {
    fn run(
        &self,
        session: &mut Session,
        portal: &Portal,
        out: &mut BytesMut,
    ) -> SqlResult<Option<Affected>> {
        let Some(limit) = self.limit.eval(portal) else {
            return Ok(None);
        };
        let Some(offset) = self.offset.eval(portal) else {
            return Ok(None);
        };
        let ver = self.scope.catalog_ver;
        let int_key;
        let uuid_key;
        let buf_key;
        let key: &[u8] = match &self.pk {
            PkKey::Int(arg) => {
                let Some(pk) = arg.get(Some(portal)) else {
                    return Ok(None);
                };
                int_key = encode_row_key_i64_stack(self.table_id, pk);
                &int_key
            }
            PkKey::Uuid(arg) => {
                let Some(pk) = arg.get(portal) else {
                    return Ok(None);
                };
                uuid_key = encode_row_key_uuid_stack(self.table_id, pk);
                &uuid_key
            }
            PkKey::Text(arg) => {
                let Some(pk) = arg.get(portal) else {
                    return Ok(None);
                };
                let mut b = RowKeyBuf::new(self.table_id);
                b.push_text(pk);
                buf_key = b;
                buf_key.as_slice()
            }
            PkKey::Composite(parts) => {
                let mut b = RowKeyBuf::new(self.table_id);
                for part in parts {
                    match part {
                        KeyPart::Int(arg) => {
                            let Some(v) = arg.get(Some(portal)) else {
                                return Ok(None);
                            };
                            b.push_i64(v);
                        }
                        KeyPart::Uuid(arg) => {
                            let Some(v) = arg.get(portal) else {
                                return Ok(None);
                            };
                            b.push_uuid(v);
                        }
                        KeyPart::Text(arg) => {
                            let Some(v) = arg.get(portal) else {
                                return Ok(None);
                            };
                            b.push_text(v);
                        }
                    }
                }
                buf_key = b;
                buf_key.as_slice()
            }
        };
        if limit == Some(0) || offset.is_some_and(|o| o > 0) {
            if !session.fast_no_rows(ver)? {
                return Ok(None);
            }
            write_command_complete(out, "SELECT 0");
            return Ok(Some(Affected::returned(0)));
        }
        self.read_and_write(session, key, ver, portal, out)
    }

    /// Single decode + wire-write path for all `PkSelectPlan` key shapes.
    fn read_and_write(
        &self,
        session: &mut Session,
        key: &[u8],
        ver: u64,
        portal: &Portal,
        out: &mut BytesMut,
    ) -> SqlResult<Option<Affected>> {
        let col_infos = self.col_infos.as_deref().unwrap_or(&portal.ps.cols);
        let _zone_guard = session.use_time_zone();
        let found = match &self.proj {
            PkProj::Single(col) => {
                let col = *col;
                let Some(row) =
                    session.fast_read(key, ver, |raw| self.decoder.decode_single(raw, col))?
                else {
                    return Ok(None);
                };
                row.map(|val| {
                    val.and_then(|val| {
                        let info = &col_infos[0];
                        let fmt = *portal.result_formats.first().unwrap_or(&0);
                        match info.own_oid {
                            None => write_single_col_data_row(out, &val, &info.data_type, fmt),
                            Some(_) => write_data_row(out, &[val], col_infos, &[fmt]),
                        }
                    })
                })
            }
            PkProj::Many {
                cols,
                mask,
                max_col,
            } => {
                let Some(row) = session
                    .fast_read(key, ver, |raw| self.decode_many(raw, cols, mask, *max_col))?
                else {
                    return Ok(None);
                };
                row.map(|row| {
                    row.and_then(|row| write_data_row(out, &row, col_infos, &portal.result_formats))
                })
            }
        };
        let (tag, rows) = match found {
            Some(Ok(())) => ("SELECT 1", 1),
            None => ("SELECT 0", 0),
            Some(Err(e)) => {
                if !e.is_needs_offload() {
                    session.fail_transaction();
                }
                return Err(e);
            }
        };
        write_command_complete(out, tag);
        Ok(Some(Affected::returned(rows)))
    }

    fn decode_many(
        &self,
        raw: &[u8],
        proj_cols: &[usize],
        mask: &ProjMask,
        max_col: usize,
    ) -> SqlResult<Vec<Value>> {
        let mut buf = vec![Value::Null; max_col];
        self.decoder
            .decode_into_mask(raw, mask.as_slice(max_col), max_col, &mut buf)?;
        Ok(proj_cols.iter().map(|&ci| buf[ci].clone()).collect())
    }
}

impl PkUpdatePlan {
    async fn run<'a>(
        &self,
        session: &mut Session,
        portal: Option<&Portal>,
        permit: &mut Option<FastPermit<'a>>,
        durability: Option<CommitDurabilityWait<'_>>,
    ) -> Result<Option<u64>, Stop> {
        let (Some(pk), Some(value)) = (self.pk.get(portal), self.value.get(portal)) else {
            return Ok(None);
        };
        // Before the row, as everywhere. The general executor waits for the table.
        if !session.try_lock_changed_table(self.table_id)? {
            return Ok(None);
        }
        let key = encode_row_key_i64_stack(self.table_id, pk);
        if let Err(e) = lock_row(session, &key, permit).await {
            session.fail_transaction();
            return Err(Stop::Sql(e));
        }
        let table = CompiledFor {
            catalog_key: &self.catalog_key,
            catalog_ver: self.scope.catalog_ver,
        };
        let update = PkUpdate {
            table_id: self.table_id,
            pk,
            column: self.column,
            data_type: &self.data_type,
            value,
            is_add: self.is_add,
            negate: self.negate,
        };
        let Some(n) = run_write_async_wal(session, permit, durability, |s| {
            s.fast_update(&table, &update)
        })
        .await?
        else {
            return Ok(None);
        };
        Ok(Some(n))
    }
}

impl KeylessInsertPlan {
    async fn run<'a>(
        &self,
        session: &mut Session,
        portal: &Portal,
        permit: &mut Option<FastPermit<'a>>,
        durability: Option<CommitDurabilityWait<'_>>,
    ) -> Result<Option<u64>, Stop> {
        let mut row = Vec::with_capacity(2 + self.cols.len() * 9);
        row.extend_from_slice(&(self.cols.len() as u16).to_le_bytes());
        let now = session.now_us();
        for col in &self.cols {
            let val = match col {
                InsertCol::Int {
                    arg,
                    nullable,
                    data_type,
                } => match arg.get(Some(portal)) {
                    Some(v) if check_int_range(v, data_type).is_ok() => Value::Int64(v),
                    None if *nullable && arg.is_null(portal) => Value::Null,
                    // The general executor has the right error for this.
                    _ => return Ok(None),
                },
                InsertCol::Now { zoned: true } => Value::Timestamp(now),
                InsertCol::Now { zoned: false } => {
                    let _zone_guard = session.use_time_zone();
                    Value::Timestamp(now).cast_to(&DataType::Timestamp)?
                }
                InsertCol::Null => Value::Null,
            };
            encode_value(&val, &mut row);
        }
        let table = CompiledFor {
            catalog_key: &self.catalog_key,
            catalog_ver: self.scope.catalog_ver,
        };
        let Some(n) = run_write_async_wal(session, permit, durability, |s| {
            s.fast_insert(&table, self.table_id, &row)
        })
        .await?
        else {
            return Ok(None);
        };
        Ok(Some(n))
    }
}

/// Lock a row for the next statement, without blocking the thread.
async fn lock_row<'a>(
    session: &mut Session,
    key: &[u8],
    permit: &mut Option<FastPermit<'a>>,
) -> SqlResult<()> {
    let Some(mut wait) = session.fast_lock(key)? else {
        return Ok(());
    };
    // Release a standard-tier admission slot while waiting asynchronously on another session's
    // row lock so other queries are not stalled behind lock waiters.
    if permit.as_ref().is_some_and(|p| !p.is_protected()) {
        let _ = permit.take();
    }
    let guard = loop {
        match tokio::time::timeout(LOCK_POLL, &mut wait.lock).await {
            Ok(guard) => break guard,
            Err(_) => wait.check()?,
        }
    };
    drop(wait);
    session.adopt_lock(key, guard);
    Ok(())
}

/// Boxed session slot owned by [`Connection`], enabling O(1) pointer move onto the low-priority
/// offload pool without cloning or locking on the inline fast path.
struct SessionSlot(Option<Box<Session>>);

impl SessionSlot {
    fn new(session: Session) -> Self {
        Self(Some(Box::new(session)))
    }

    fn take(&mut self) -> Box<Session> {
        self.0.take().expect("session missing during offload")
    }

    fn put(&mut self, session: Box<Session>) {
        self.0 = Some(session);
    }

    /// Drop the owned session, offloading to `OffloadPool::Normal` if `Session::drop` may write
    /// unsaved sequences to WAL.
    async fn finish(mut self) {
        if let Some(session) = self.0.take() {
            if session.has_unsaved_sequences() {
                OffloadPool::global()
                    .run_normal(move || drop(session))
                    .await;
            } else {
                drop(session);
            }
        }
    }
}

impl Drop for SessionSlot {
    fn drop(&mut self) {
        if let Some(session) = self.0.take() {
            if session.has_unsaved_sequences() {
                OffloadPool::global().spawn_drop(session);
            } else {
                drop(session);
            }
        }
    }
}

impl std::ops::Deref for SessionSlot {
    type Target = Session;

    #[inline]
    fn deref(&self) -> &Session {
        self.0.as_deref().expect("session missing during offload")
    }
}

impl std::ops::DerefMut for SessionSlot {
    #[inline]
    fn deref_mut(&mut self) -> &mut Session {
        self.0
            .as_deref_mut()
            .expect("session missing during offload")
    }
}

/// Determine the offload scheduling tier for a statement on `session`.
///
/// Writes, DML, DDL, `FOR UPDATE`, user-defined functions, advisory locks, sequences, and any
/// statement in a session currently holding locks always run at [`OffloadPriority::Normal`]
/// (`nice 0`, unbounded, never demoted). Pure read-only queries (`demotable_read == true`) start
/// at [`OffloadPriority::Demotable`] (`nice 0`, demoting in place after 5 ms CPU) or go directly
/// to [`OffloadPriority::Low`] while `was_heavy` is set.
fn offload_priority(session: &Session, demotable_read: bool, was_heavy: bool) -> OffloadPriority {
    if session.holds_locks() || !demotable_read {
        return OffloadPriority::Normal;
    }
    if was_heavy {
        OffloadPriority::Low
    } else {
        OffloadPriority::Demotable
    }
}

#[derive(Clone, Copy)]
enum DurabilityDeadlineKind {
    Statement,
    Transaction,
}

#[derive(Clone, Copy)]
struct DurabilityDeadline {
    at: Instant,
    kind: DurabilityDeadlineKind,
}

/// Snapshot the effective statement/transaction deadline BEFORE statement execution or
/// `stage_commit()` clears `self.tx`, `SET LOCAL statement_timeout`, and `interrupt.deadline`.
/// Only called when a [`CommitDurabilityHook`] is configured.
fn capture_durability_deadline(session: &Session) -> Option<DurabilityDeadline> {
    let stmt_deadline = session
        .interrupt()
        .remaining_statement_timeout()
        .or_else(|| session.statement_timeout())
        .and_then(|d| Instant::now().checked_add(d));
    let tx_deadline = session.transaction_deadline();
    match (stmt_deadline, tx_deadline) {
        (Some(s), Some(t)) if t <= s => Some(DurabilityDeadline {
            at: t,
            kind: DurabilityDeadlineKind::Transaction,
        }),
        (Some(s), _) => Some(DurabilityDeadline {
            at: s,
            kind: DurabilityDeadlineKind::Statement,
        }),
        (None, Some(t)) => Some(DurabilityDeadline {
            at: t,
            kind: DurabilityDeadlineKind::Transaction,
        }),
        (None, None) => None,
    }
}

/// Borrowed context for awaiting an opt-in [`CommitDurabilityHook`] without conflicting with
/// [`FastPermit`]'s immutable borrow of `Link::gate`.
struct CommitDurabilityWait<'a> {
    hook: &'a Arc<dyn CommitDurabilityHook>,
    revocation: &'a mut Revocation,
    tracker: &'a Tracker,
    deadline: Option<DurabilityDeadline>,
}

impl CommitDurabilityWait<'_> {
    #[cold]
    async fn wait(self, lsn: u64, session: &mut Session) -> Result<(), Stop> {
        let interrupt = session.interrupt();
        interrupt.check()?;

        let earliest = self.deadline;
        let deadline_err = |kind: DurabilityDeadlineKind| match kind {
            DurabilityDeadlineKind::Statement => Stop::Sql(SqlError::Pg {
                code: "57014",
                message: "canceling statement due to statement timeout".into(),
            }),
            DurabilityDeadlineKind::Transaction => {
                Stop::Sql(kvist_sql::transaction_timeout_error())
            }
        };
        if let Some(d) = earliest
            && Instant::now() >= d.at
        {
            return Err(deadline_err(d.kind));
        }

        let cancel_notify = Arc::new(tokio::sync::Notify::new());
        let wake_notify = Arc::clone(&cancel_notify);
        let _wait_guard = interrupt.begin_queued_wait(Arc::new(move || {
            wake_notify.notify_waiters();
        }));
        // Re-check interrupt after registering the cancel callback so a concurrent cancel is
        // never missed.
        interrupt.check()?;

        let durability_fut = self.hook.wait_commit_durable(lsn);
        tokio::pin!(durability_fut);
        let shutdown_fut = ended(self.revocation, self.tracker, None);
        tokio::pin!(shutdown_fut);
        let deadline_sleep = async {
            match earliest {
                Some(d) => tokio::time::sleep_until(d.at.into()).await,
                None => std::future::pending().await,
            }
        };
        tokio::pin!(deadline_sleep);

        loop {
            let cancel_fut = cancel_notify.notified();
            tokio::pin!(cancel_fut);
            cancel_fut.as_mut().enable();

            interrupt.check()?;
            if let Some(d) = earliest
                && Instant::now() >= d.at
            {
                return Err(deadline_err(d.kind));
            }

            tokio::select! {
                biased;
                res = &mut durability_fut => {
                    return res.map_err(|e| {
                        Stop::Sql(SqlError::Pg {
                            code: e.sqlstate,
                            message: e.message,
                        })
                    });
                }
                reason = &mut shutdown_fut => return Err(revoked(reason)),
                () = &mut cancel_fut => {
                    interrupt.check()?;
                }
                () = &mut deadline_sleep => {
                    if let Some(d) = earliest {
                        return Err(deadline_err(d.kind));
                    }
                }
            }
        }
    }
}

/// Complete local WAL `fsync` and (when configured) the opt-in async [`CommitDurabilityHook`]
/// barrier for `synced`. Pure read-only statements (`synced == None`) and standalone servers
/// (`durability == None`) pay zero allocations and zero extra awaits.
#[inline]
async fn finish_wal_sync<'a>(
    synced: Option<kvist_store::WalSyncFuture>,
    permit: &mut Option<FastPermit<'a>>,
    durability: Option<CommitDurabilityWait<'_>>,
    session: &mut Session,
) -> Result<(), Stop> {
    let Some(synced) = synced else {
        return Ok(());
    };
    let lsn = synced.lsn();
    // Release standard-tier admission slot before awaiting async WAL fsync so writers
    // coalesce into WAL group commit instead of serializing behind the concurrency cap.
    if permit.as_ref().is_some_and(|p| !p.is_protected()) {
        let _ = permit.take();
    }
    synced.await.map_err(SqlError::from)?;
    if let Some(wait) = durability {
        // Release any remaining admission permit (including Protected) while awaiting remote HA
        // replication so network latency never stalls other branches.
        let _ = permit.take();
        wait.wait(lsn, session).await?;
    }
    Ok(())
}

/// Run a statement on the offload pool at `priority` while deferring any autocommit WAL `fsync`
/// until after the offload thread returns and any standard-tier admission slot is released.
/// Returns `(result, exceeded_cpu_threshold)`.
async fn run_offloaded_async_wal<'a, T, F>(
    slot: &mut SessionSlot,
    permit: &mut Option<FastPermit<'a>>,
    mut durability: Option<CommitDurabilityWait<'_>>,
    priority: OffloadPriority,
    f: F,
) -> Result<(T, bool), Stop>
where
    F: FnOnce(&mut Session) -> SqlResult<T> + Send + 'static,
    T: Send + 'static,
{
    if let Some(d) = durability.as_mut() {
        d.deadline = capture_durability_deadline(slot);
    }
    let mut session = slot.take();
    let ((session, res, synced), demoted) = OffloadPool::global()
        .run_with_priority(priority, move || {
            session.set_defer_wal_sync(true);
            let res = f(&mut session);
            session.set_defer_wal_sync(false);
            let synced = session.take_pending_wal_sync();
            (session, res, synced)
        })
        .await;
    slot.put(session);
    let val = res?;
    finish_wal_sync(synced, permit, durability, slot).await?;
    Ok((val, demoted))
}

/// Run a statement inside `block_in_place` while deferring any autocommit WAL `fsync` until after
/// `block_in_place` returns and any standard-tier admission slot has been released.
async fn run_sync_async_wal<'a, T>(
    session: &mut Session,
    permit: &mut Option<FastPermit<'a>>,
    mut durability: Option<CommitDurabilityWait<'_>>,
    f: impl FnOnce(&mut Session) -> SqlResult<T>,
) -> Result<T, Stop> {
    if let Some(d) = durability.as_mut() {
        d.deadline = capture_durability_deadline(session);
    }
    session.set_defer_wal_sync(true);
    let res = run_sync(|| f(session));
    session.set_defer_wal_sync(false);
    let synced = session.take_pending_wal_sync();
    let val = res?;
    finish_wal_sync(synced, permit, durability, session).await?;
    Ok(val)
}

/// Verify that an inline attempt did not mutate transaction state before handing off to retry.
/// If it did, abort the transaction and return an error rather than re-running the statement.
fn verify_inline_handoff_session(
    session: &mut Session,
    before: SessionInlineMark,
    site: &'static str,
) -> SqlResult<()> {
    let after = session.inline_mark();
    if after != before {
        debug_assert_eq!(
            after, before,
            "inline attempt mutated transaction state before {site} handover"
        );
        tracing::error!(
            site,
            ?before,
            ?after,
            "inline attempt mutated transaction state before handover; aborting transaction"
        );
        session.fail_transaction();
        return Err(SqlError::internal(
            "transaction state changed before inline offload handover",
        ));
    }
    Ok(())
}

/// Run a small write. It only waits for the disk outside of a transaction block.
async fn run_write_async_wal<'a, R>(
    session: &mut Session,
    permit: &mut Option<FastPermit<'a>>,
    durability: Option<CommitDurabilityWait<'_>>,
    mut f: impl FnMut(&mut Session) -> SqlResult<R>,
) -> Result<R, Stop> {
    if session.tx_status_byte() == b'T' {
        let pre_mark = session.inline_mark();
        let inline = kvist_store::enter_inline_guard();
        let res = f(session);
        let triggered = inline.offload_triggered();
        drop(inline);
        if !triggered && !res.as_ref().is_err_and(SqlError::is_needs_offload) {
            return Ok(res?);
        }
        verify_inline_handoff_session(session, pre_mark, "run_write_async_wal")?;
        Ok(run_sync(|| f(session))?)
    } else {
        run_sync_async_wal(session, permit, durability, f).await
    }
}

async fn commit<'a>(
    slot: &mut SessionSlot,
    permit: &mut Option<FastPermit<'a>>,
    durability: Option<CommitDurabilityWait<'_>>,
) -> Result<&'static str, Stop> {
    commit_inner(slot, permit, durability)
        .await
        .map(|(tag, _)| tag)
}

async fn commit_inner<'a>(
    slot: &mut SessionSlot,
    permit: &mut Option<FastPermit<'a>>,
    mut durability: Option<CommitDurabilityWait<'_>>,
) -> Result<(&'static str, bool), Stop> {
    if let Some(d) = durability.as_mut() {
        d.deadline = capture_durability_deadline(slot);
    }
    let offloaded = slot.commit_may_block();
    let (tag, synced) = if offloaded {
        let mut session = slot.take();
        let (session, res) = OffloadPool::global()
            .run_normal(move || {
                let res = session.stage_commit();
                (session, res)
            })
            .await;
        slot.put(session);
        res?
    } else {
        // Small READ COMMITTED commits (<= 64 overlay keys, no deferred unique checks, and not
        // near writeback dirty-page throttling) stage directly into the WAL buffer on the worker
        // as `main` does — offloading them regressed TPC-B by 13-21% at 1-200 clients. Durability
        // (`fsync`) is still awaited asynchronously.
        let _allow = kvist_store::enter_blocking_allowed();
        slot.stage_commit()?
    };
    finish_wal_sync(synced, permit, durability, slot).await?;
    Ok((tag, offloaded))
}

/// Run a write that commits on its own, but only if all of its rows can be encoded as `formats`.
fn run_encodable_write(
    session: &mut Session,
    ps: &PreparedStmt,
    params: &[Value],
    formats: &[i16],
    told: &[ColumnInfo],
) -> SqlResult<QueryResult> {
    let mut row_buf = BytesMut::new();
    let check = |s: &Session| ps.check_columns(s, told);
    session.execute_write_checked_cached(
        &ps.stmt,
        params,
        &ps.param_types,
        &ps.check_cache,
        check,
        |session, qr| {
            check_columns(&qr.columns)?;
            formats.iter().try_for_each(|&f| check_format(f))?;
            let cols = encoded_columns(session, ps, told, qr.columns.clone(), formats);
            let _zone_guard = session.use_time_zone();
            qr.rows.iter().try_for_each(|row| {
                row_buf.clear();
                write_data_row(&mut row_buf, row, &cols, formats)
            })
        },
    )
}

/// Binary values are encoded as the types that Describe promised.
fn encoded_columns(
    session: &Session,
    ps: &PreparedStmt,
    told: &[ColumnInfo],
    columns: Vec<ColumnInfo>,
    formats: &[i16],
) -> Vec<ColumnInfo> {
    (formats.contains(&1))
        .then(|| match told {
            [] => session.describe(&ps.stmt, &ps.param_types),
            told => told.to_vec(),
        })
        .filter(|described| described.len() == columns.len())
        .unwrap_or(columns)
}

fn complete(out: &mut BytesMut, tag: &str) -> Affected {
    write_command_complete(out, tag);
    Affected::from_tag(tag)
}

/// The channels a connection listens on.
struct Listener {
    hub: NotifyHub,
    pid: i32,
    channels: HashSet<String>,
    /// Set while there is at least one channel.
    subscription: Option<Subscription>,
}

impl Listener {
    /// Do what committed `LISTEN`, `UNLISTEN` and `NOTIFY` statements asked for.
    fn apply(&mut self, session: &mut Session) {
        let (notify, listen): (Vec<_>, Vec<_>) = (session.take_channel_actions().into_iter())
            .partition(|a| matches!(a, ChannelAction::Notify { .. }));
        for action in listen.into_iter().chain(notify) {
            match action {
                ChannelAction::Listen(channel) => {
                    self.channels.insert(channel.to_ascii_lowercase());
                    (self.subscription).get_or_insert_with(|| {
                        self.hub.subscribe(session.branch(), &self.channels)
                    });
                }
                ChannelAction::Unlisten(Some(channel)) => {
                    self.channels.remove(&channel.to_ascii_lowercase());
                }
                ChannelAction::Unlisten(None) => self.channels.clear(),
                ChannelAction::Notify { channel, payload } => self.hub.send(
                    session.branch(),
                    NotifyMsg {
                        channel: channel.to_ascii_lowercase(),
                        payload,
                        pid: self.pid,
                    },
                ),
            }
            if self.channels.is_empty() {
                self.subscription = None;
            } else if let Some(sub) = &mut self.subscription {
                sub.set_channels(session.branch(), &self.channels);
            }
        }
    }

    /// Write a notification to `out` if the client listens to its channel.
    fn write(
        &mut self,
        notification: Result<NotifyMsg, broadcast::error::RecvError>,
        session: &Session,
        out: &mut BytesMut,
    ) {
        match notification {
            Ok(n) if self.channels.contains(&n.channel) => {
                write_notification_response(out, n.pid, &n.channel, &n.payload);
            }
            Ok(_) => {}
            // This client fell too far behind and lost events.
            Err(broadcast::error::RecvError::Lagged(skipped)) => {
                self.write_resync(skipped, session, out);
            }
            // The queue went away with a branch of the same name. There may be a new one.
            Err(broadcast::error::RecvError::Closed) => {
                self.subscription = None;
                if session.is_branch_current() {
                    self.subscription = Some(self.hub.subscribe(session.branch(), &self.channels));
                    self.write_resync(0, session, out);
                }
            }
        }
    }

    /// Tell the client to read its branch again.
    fn write_resync(&self, skipped: u64, session: &Session, out: &mut BytesMut) {
        let branch = session.branch();
        let head = session.store().branch_head(branch).map_or(0, |c| c.0);
        let payload = serde_json::json!({
            "branch": branch,
            "commit": head,
            "commitId": head,
            "resync": true,
            "skipped": skipped,
            "invalidated": [],
            "tables": [],
            "ddl": false,
        })
        .to_string();
        for ch in [branch_channel(branch), REACTIVE_CHANNEL.to_string()] {
            if self.channels.contains(&ch) {
                write_notification_response(out, 0, &ch, &payload);
            }
        }
    }
}

/// Tells that the columns of a statement are still those it was prepared with.
struct DescribeCache {
    scope: PlanScope,
    /// Encoded `'T'` (RowDescription) or `'n'` (NoData) message for text results.
    text_wire: BytesMut,
}

fn same_columns(a: &[ColumnInfo], b: &[ColumnInfo]) -> bool {
    let same = |(a, b): (&ColumnInfo, &ColumnInfo)| a.name == b.name && a.data_type == b.data_type;
    a.len() == b.len() && a.iter().zip(b).all(same)
}

/// Does it have a result, whatever its columns are? `SELECT FROM t` has rows without any.
fn returns_rows(stmt: &Statement, cols: &[ColumnInfo]) -> bool {
    !cols.is_empty() || matches!(stmt, Statement::Query(_))
}

fn write_description(out: &mut BytesMut, stmt: &Statement, cols: &[ColumnInfo], formats: &[i16]) {
    if returns_rows(stmt, cols) {
        write_row_description(out, cols, formats);
    } else {
        write_no_data(out);
    }
}

/// The type that a client gave for a parameter. A text may still become anything.
fn param_type(session: &Session, oid: i32) -> SqlResult<Option<DataType>> {
    match DataType::from_pg_oid(oid) {
        DataType::Text => session.composite_with_oid(oid.into()),
        known => Ok(Some(known)),
    }
}

/// What a client asked for, and the types of its parameters.
struct Prepared {
    stmt: Statement,
    sql: Arc<str>,
    tracked: Option<TrackedQuery>,
    param_oids: Vec<i32>,
    /// The same, without those that are just text: PostgreSQL's `unknown`.
    param_types: Vec<Option<DataType>>,
    /// False for the unnamed statement `""`, which is typically one-shot (`Parse+Bind+Execute`).
    named: bool,
    /// Whether this statement's SQL length and AST shape allow an inline attempt on a Tokio worker.
    inline_eligible: bool,
}

struct PreparedStmt {
    source: Arc<Prepared>,
    fast_plan: Option<FastPlan>,
    /// The columns it returned when it was prepared.
    cols: Vec<ColumnInfo>,
    describe: Option<DescribeCache>,
    /// Whether this statement (including all referenced views and RLS policies at this catalog
    /// version) is verified safe for CPU demotion / bounded `Low` tier.
    demotable_read: bool,
    /// Remembers a successful `check_statement` while catalog/session inputs match.
    check_cache: StatementCheckCache,
    /// Set once a demotable offloaded read exceeds 5 ms CPU; cleared if a `Low` run finishes
    /// under 5 ms CPU.
    was_heavy: AtomicBool,
    /// Consecutive inline bails caused by work/side-effect (not cold pages). After 3 in a row,
    /// skip inline and offload directly until the 64th run or a parameter size-class change.
    consecutive_work_bails: AtomicU8,
    skip_inline_runs: AtomicU8,
    last_param_bucket: AtomicU8,
}

impl std::ops::Deref for PreparedStmt {
    type Target = Prepared;

    fn deref(&self) -> &Prepared {
        &self.source
    }
}

impl PreparedStmt {
    fn new(session: &Session, source: Arc<Prepared>) -> Self {
        let scope = PlanScope::of(session);
        let cols = session.describe(&source.stmt, &source.param_types);
        Self::with_columns(session, source, scope, cols)
    }

    fn with_columns(
        session: &Session,
        source: Arc<Prepared>,
        scope: Option<PlanScope>,
        cols: Vec<ColumnInfo>,
    ) -> Self {
        let fast_plan =
            FastPlan::compile_with_params(session, &source.stmt, Some(&cols), &source.param_types);
        let describe = scope.map(|scope| {
            let mut text_wire = BytesMut::new();
            write_description(&mut text_wire, &source.stmt, &cols, &[0]);
            DescribeCache { scope, text_wire }
        });
        let demotable_read = session
            .stmt_is_verified_demotable(&source.stmt)
            .unwrap_or(false);
        let check_cache = if source.named {
            StatementCheckCache::new()
        } else {
            StatementCheckCache::cold()
        };
        Self {
            source,
            fast_plan,
            cols,
            describe,
            demotable_read,
            check_cache,
            was_heavy: AtomicBool::new(false),
            consecutive_work_bails: AtomicU8::new(0),
            skip_inline_runs: AtomicU8::new(0),
            last_param_bucket: AtomicU8::new(0),
        }
    }

    /// Whether to attempt inline execution for this prepared statement, skipping repeated
    /// work/side-effect bails after 3 in a row (re-probing every 64th run or on param size change).
    #[inline]
    fn should_try_inline(&self, param_bucket: u8) -> bool {
        if !self.inline_eligible {
            return false;
        }
        if self.consecutive_work_bails.load(Ordering::Relaxed) < 3 {
            return true;
        }
        if self.last_param_bucket.swap(param_bucket, Ordering::Relaxed) != param_bucket {
            return true;
        }
        self.skip_inline_runs
            .fetch_add(1, Ordering::Relaxed)
            .wrapping_add(1)
            .is_multiple_of(64)
    }

    #[inline]
    fn record_inline_ok(&self) {
        if self.consecutive_work_bails.load(Ordering::Relaxed) != 0 {
            self.consecutive_work_bails.store(0, Ordering::Relaxed);
            self.skip_inline_runs.store(0, Ordering::Relaxed);
        }
    }

    #[inline]
    fn record_inline_bail(&self, reason: BailReason, param_bucket: u8) {
        if reason == BailReason::WorkOrSideEffect {
            self.last_param_bucket
                .store(param_bucket, Ordering::Relaxed);
            let prev = self.consecutive_work_bails.load(Ordering::Relaxed);
            if prev < 3 {
                self.consecutive_work_bails
                    .store(prev + 1, Ordering::Relaxed);
            }
        }
    }

    /// Has no table changed since it was prepared?
    fn is_current(&self, session: &Session) -> bool {
        (self.describe.as_ref()).is_some_and(|cache| cache.scope.matches(session))
    }

    fn columns(&self, session: &Session) -> Cow<'_, [ColumnInfo]> {
        match self.is_current(session) {
            true => Cow::Borrowed(&self.cols),
            false => session.describe(&self.stmt, &self.param_types).into(),
        }
    }

    /// The same for the tables as they are now, if that can be kept. With other columns only if the
    /// client is about to be told.
    fn renewed(&self, session: &Session, tells_columns: bool) -> Option<Arc<Self>> {
        let scope = PlanScope::of(session)?;
        let cols = session.describe(&self.stmt, &self.param_types);
        let is_told = tells_columns && !cols.is_empty();
        (is_told || same_columns(&cols, &self.cols)).then(|| {
            let source = Arc::clone(&self.source);
            Arc::new(Self::with_columns(session, source, Some(scope), cols))
        })
    }

    /// Clients read the rows as what they were `told` last, often when they prepared the
    /// statement.
    fn check_columns(&self, session: &Session, told: &[ColumnInfo]) -> SqlResult<()> {
        let now = self.columns(session);
        if kvist_store::offload_triggered() {
            return Err(SqlError::needs_offload());
        }
        // Without columns, the statement fails or has none.
        if now.is_empty() || told.is_empty() || same_columns(&now, told) {
            return Ok(());
        }
        let error = SqlError::Pg {
            code: "0A000",
            message: "cached plan must not change result type".into(),
        };
        // JDBC prepares the statement again if it sees this.
        Err(error.with_routine("RevalidateCachedQuery"))
    }

    /// A failed transaction can still describe what has no result, like `ROLLBACK`.
    fn check_describe(&self, session: &Session) -> SqlResult<()> {
        let check = session.check_not_aborted();
        check.or_else(|e| match returns_rows(&self.stmt, &self.columns(session)) {
            true => Err(e),
            false => Ok(()),
        })
    }

    fn describe(&self, session: &Session, formats: &[i16], out: &mut BytesMut) {
        match &self.describe {
            Some(cache) if cache.scope.matches(session) => {
                if formats.iter().all(|&f| f == 0) {
                    out.extend_from_slice(&cache.text_wire);
                } else {
                    write_description(out, &self.stmt, &self.cols, formats);
                }
            }
            _ => write_description(out, &self.stmt, &self.columns(session), formats),
        }
    }
}

struct Portal {
    /// Immutable snapshot of the `PreparedStmt` at `Bind` time so re-parsing or closing the
    /// statement name never mutates or leaks an already-bound portal.
    ps: Arc<PreparedStmt>,
    params: Vec<Value>,
    param_count: usize,
    result_formats: Vec<i16>,
    /// Fast stack slots for integer-only parameters (avoids `Vec<Value>` pushes on OLTP hot paths).
    fast_i64_params: [Option<i64>; 8],
    fast_i64_valid: bool,
    /// The columns that the client was told after Bind, if they were not those of `ps`.
    told: Option<Vec<ColumnInfo>>,
    /// Counts the portals of the connection.
    number: u64,
    run: Run,
}

/// How far a portal is.
enum Run {
    New,
    /// The rows that were not sent yet, maybe none.
    Rows {
        cols: Vec<ColumnInfo>,
        rows: std::vec::IntoIter<Vec<Value>>,
        /// Reads those after `rows`.
        rest: Option<Box<RowStream>>,
        /// It was more than one part. Its statistics grow with each fetch.
        is_large: bool,
        tag: String,
    },
    /// With what to answer if it is run again, unless that is an error.
    Done(Option<&'static str>),
    /// Its transaction has ended.
    Dropped,
}

impl Portal {
    fn new(ps: &Arc<PreparedStmt>) -> Self {
        Self {
            ps: Arc::clone(ps),
            params: Vec::new(),
            param_count: 0,
            result_formats: Vec::new(),
            fast_i64_params: [None; 8],
            fast_i64_valid: false,
            told: None,
            number: 0,
            run: Run::Dropped,
        }
    }

    /// Whether bound parameter payloads fit within the inline Tokio-worker size cap, returning
    /// `Some(size_bucket)` (0 = tiny, 1 = medium, 2 = large) when eligible.
    #[inline]
    fn inline_param_bucket(&self) -> Option<u8> {
        if self.fast_i64_valid || self.params.is_empty() {
            return Some(0);
        }
        let mut budget = INLINE_MAX_PARAM_BYTES;
        if !values_fit_budget(&self.params, &mut budget) {
            return None;
        }
        let used = INLINE_MAX_PARAM_BYTES - budget;
        Some(if used <= 128 {
            0
        } else if used <= 4096 {
            1
        } else {
            2
        })
    }

    /// Release bound parameter values and shrink backing storage if oversized.
    fn clear_params(&mut self) {
        self.params.clear();
        self.param_count = 0;
        self.fast_i64_valid = false;
        if self.params.capacity() > PORTAL_VEC_MAX_IDLE_CAP {
            self.params = Vec::new();
        }
    }

    /// Mark the portal dropped and release any oversized reusable scratch buffers.
    fn drop_run(&mut self) {
        self.run = Run::Dropped;
        self.told = None;
        self.clear_params();
        self.result_formats.clear();
        if self.result_formats.capacity() > PORTAL_VEC_MAX_IDLE_CAP {
            self.result_formats = Vec::new();
        }
    }

    /// Send the next `max` rows, or all if it is 0. Returns how many there were. A result with a
    /// `rest` can be stopped as long as the statement is `running`.
    async fn write_rows(
        &mut self,
        link: &mut Link,
        session: &mut Session,
        running: Option<&ClientWait>,
        max: usize,
    ) -> Result<u64, Stop> {
        let Run::Rows {
            cols,
            rows,
            rest,
            tag,
            ..
        } = &mut self.run
        else {
            return Ok(0);
        };
        let mut sent = 0;
        loop {
            let left = rows.len();
            let n = if max == 0 { left } else { left.min(max - sent) };
            let zone = session.time_zone();
            (link.write_rows(rows.by_ref().take(n), cols, &self.result_formats, zone)).await?;
            sent += n;
            if max > 0 && sent == max {
                break;
            }
            let Some(stream) = rest else { break };
            let part = link.next_part(session, running, stream, sent).await;
            let is_done = stream.is_done();
            match part {
                Ok(part) => *rows = part.into_iter(),
                Err(stop) => {
                    // Keep nothing for a transaction that has failed.
                    self.run = Run::Done(None);
                    return Err(stop);
                }
            }
            if is_done {
                *rest = None;
            }
        }
        if max > 0 && sent == max {
            write_portal_suspended(&mut link.out);
        } else {
            // It counts the rows since the last time.
            match tag.rsplit_once(' ') {
                Some((verb, _)) => link.write_tag(&format!("{verb} {sent}")),
                None => link.write_tag(tag),
            }
        }
        Ok(sent as u64)
    }

    /// `Some(None)` is NULL, `None` is a missing parameter or not an integer.
    fn int_param(&self, i: usize) -> Option<Option<i64>> {
        if i >= self.param_count {
            None
        } else if self.fast_i64_valid {
            self.fast_i64_params.get(i).copied()
        } else {
            match self.params.get(i)? {
                Value::Int64(n) => Some(Some(*n)),
                Value::Null => Some(None),
                _ => None,
            }
        }
    }

    fn params(&self) -> Cow<'_, [Value]> {
        if !self.fast_i64_valid {
            return Cow::Borrowed(&self.params);
        }
        let ints = &self.fast_i64_params[..self.param_count];
        ints.iter()
            .map(|n| n.map_or(Value::Null, Value::Int64))
            .collect()
    }
}

fn is_int(dt: &DataType) -> bool {
    matches!(dt, DataType::Int2 | DataType::Int4 | DataType::Int8)
}

/// The value of an integer primary key if the condition is `pk = value`.
fn int_pk_lookup(schema: &TableSchema, qual: &str, cond: Option<&Expr>) -> Option<IntArg> {
    if !schema.has_pk_row_key() {
        return None;
    }
    let [pk_idx] = schema.primary_key[..] else {
        return None;
    };
    let pk = &schema.columns[pk_idx];
    if !is_int(&pk.data_type) {
        return None;
    }
    let Expr::Binary {
        left,
        op: BinaryOp::Eq,
        right,
    } = cond?
    else {
        return None;
    };
    let is_pk_ref = |e: &Expr| match e {
        Expr::Identifier(c) => c.eq_ignore_ascii_case(&pk.name),
        Expr::CompoundIdent(parts) if parts.len() == 2 => {
            parts[0].eq_ignore_ascii_case(qual) && parts[1].eq_ignore_ascii_case(&pk.name)
        }
        _ => false,
    };
    if is_pk_ref(left) {
        IntArg::of(right)
    } else if is_pk_ref(right) {
        IntArg::of(left)
    } else {
        None
    }
}

/// Does writing a row of this table take nothing but storing the row?
fn is_plain_table(schema: &TableSchema) -> bool {
    !schema.is_matview()
        && schema.indexes.is_empty()
        && schema.unique_constraints.is_empty()
        && schema.foreign_keys.is_empty()
        && schema.check_constraints.is_empty()
        && !schema.has_row_rules()
        && !schema.row_security_enabled
}

fn compile_pk_update(session: &Session, upd: &UpdateStmt) -> Option<PkUpdatePlan> {
    let scope = PlanScope::of(session)?;
    if !session.is_default_database()
        || upd.schema.is_some()
        || !upd.with.is_empty()
        || !upd.from.is_empty()
        || !upd.returning.is_empty()
    {
        return None;
    }
    let [(col_name, expr)] = &upd.assignments[..] else {
        return None;
    };
    let schema = session.load_table_cached(&upd.table).ok()??;
    if !is_plain_table(&schema) {
        return None;
    }
    let qual = upd.alias.as_deref().unwrap_or(&schema.name);
    let pk = int_pk_lookup(&schema, qual, upd.where_clause.as_ref())?;
    let column = schema.col_index(col_name)?;
    let data_type = schema.columns[column].data_type.clone();
    if schema.primary_key.contains(&column) || !is_int(&data_type) {
        return None;
    }
    let (value, is_add, negate) = match expr {
        Expr::Binary {
            left,
            op: op @ (BinaryOp::Add | BinaryOp::Sub),
            right,
        } if matches!(left.as_ref(), Expr::Identifier(c) if c.eq_ignore_ascii_case(col_name)) => {
            (IntArg::of(right)?, true, *op == BinaryOp::Sub)
        }
        _ => (IntArg::of(expr)?, false, false),
    };
    Some(PkUpdatePlan {
        scope,
        catalog_key: schema.catalog_key(),
        table_id: schema.id,
        pk,
        column,
        data_type,
        value,
        is_add,
        negate,
    })
}

fn compile_keyless_insert(session: &Session, ins: &InsertStmt) -> Option<KeylessInsertPlan> {
    let scope = PlanScope::of(session)?;
    if !session.is_default_database()
        || ins.schema.is_some()
        || !ins.with.is_empty()
        || ins.on_conflict.is_some()
        || !ins.returning.is_empty()
    {
        return None;
    }
    let InsertSource::Values(rows) = &ins.source else {
        return None;
    };
    let [exprs] = &rows[..] else {
        return None;
    };
    let schema = session.load_table_cached(&ins.table).ok()??;
    if !is_plain_table(&schema)
        || !schema.primary_key.is_empty()
        || (schema.columns.iter()).any(|c| c.auto_increment || c.default_expr.is_some())
    {
        return None;
    }
    let targets: Vec<usize> = match &ins.columns {
        Some(names) => {
            (names.iter().map(|n| schema.col_index(n))).collect::<Option<Vec<usize>>>()?
        }
        None => (0..schema.columns.len()).collect(),
    };
    if exprs.len() != targets.len() || targets.iter().collect::<HashSet<_>>().len() != targets.len()
    {
        return None;
    }
    let mut cols: Vec<InsertCol> = schema.columns.iter().map(|_| InsertCol::Null).collect();
    for (&ci, expr) in targets.iter().zip(exprs) {
        let col = &schema.columns[ci];
        cols[ci] = match expr {
            Expr::Literal(Value::Null) => InsertCol::Null,
            Expr::Function {
                name,
                function_id: _,
                args,
                distinct: false,
                filter: None,
                order_by,
                over: None,
            } if name.eq_ignore_ascii_case("now")
                && args.is_empty()
                && order_by.is_empty()
                && matches!(col.data_type, DataType::Timestamp | DataType::Timestamptz) =>
            {
                InsertCol::Now {
                    zoned: col.data_type == DataType::Timestamptz,
                }
            }
            _ if is_int(&col.data_type) => InsertCol::Int {
                arg: IntArg::of(expr)?,
                nullable: col.nullable,
                data_type: col.data_type.clone(),
            },
            _ => return None,
        };
    }
    let missing =
        |(col, src): (&ColumnDef, &InsertCol)| matches!(src, InsertCol::Null) && !col.nullable;
    if schema.columns.iter().zip(&cols).any(missing) {
        return None;
    }
    Some(KeylessInsertPlan {
        scope,
        catalog_key: schema.catalog_key(),
        table_id: schema.id,
        cols,
    })
}

fn is_always_true(expr: &Expr) -> bool {
    match expr {
        Expr::Literal(Value::Bool(true)) => true,
        Expr::Binary {
            left,
            op: BinaryOp::Eq,
            right,
        } => match (left.as_ref(), right.as_ref()) {
            (Expr::Literal(Value::Int64(a)), Expr::Literal(Value::Int64(b))) => a == b,
            (Expr::Literal(Value::Bool(a)), Expr::Literal(Value::Bool(b))) => a == b,
            _ => false,
        },
        _ => false,
    }
}

/// Returns the single non-trivial conjunct if `expr` is `cond` (optionally combined via `AND`
/// with always-true expressions like `1 = 1`), without allocating.
fn single_conjunct(expr: &Expr) -> Option<&Expr> {
    fn collect<'a>(expr: &'a Expr, found: &mut Option<&'a Expr>) -> bool {
        match expr {
            Expr::Binary {
                left,
                op: BinaryOp::And,
                right,
            } => collect(left, found) && collect(right, found),
            e if is_always_true(e) => true,
            e => match found {
                None => {
                    *found = Some(e);
                    true
                }
                Some(_) => false,
            },
        }
    }
    let mut found = None;
    collect(expr, &mut found).then_some(found?)
}

/// Collect all non-trivial `AND` conjuncts (skipping always-true expressions like `1 = 1`).
fn collect_conjuncts<'a>(expr: &'a Expr, out: &mut Vec<&'a Expr>) {
    match expr {
        Expr::Binary {
            left,
            op: BinaryOp::And,
            right,
        } => {
            collect_conjuncts(left, out);
            collect_conjuncts(right, out);
        }
        e if is_always_true(e) => {}
        e => out.push(e),
    }
}

/// Compile a full primary-key equality lookup (single-column int/uuid/text or composite).
fn pk_lookup(schema: &TableSchema, qual: &str, cond: Option<&Expr>) -> Option<PkKey> {
    if !schema.has_pk_row_key() || schema.primary_key.is_empty() {
        return None;
    }

    let col_ref_index = |e: &Expr| -> Option<usize> {
        let name = match e {
            Expr::Identifier(c) => c.as_str(),
            Expr::CompoundIdent(parts)
                if parts.len() == 2 && parts[0].eq_ignore_ascii_case(qual) =>
            {
                parts[1].as_str()
            }
            _ => return None,
        };
        schema
            .primary_key
            .iter()
            .position(|&ci| schema.columns[ci].name.eq_ignore_ascii_case(name))
    };

    let parse_part = |col: &ColumnDef, val: &Expr| -> Option<KeyPart> {
        if is_int(&col.data_type) {
            IntArg::of(val).map(KeyPart::Int)
        } else if col.data_type == DataType::Uuid {
            UuidArg::of(val).map(KeyPart::Uuid)
        } else if col.data_type == DataType::Text && col.type_display.is_none() {
            // Exclude enums (`type_display.is_some()`): invalid enum labels must error (`22P02`).
            TextArg::of(val).map(KeyPart::Text)
        } else {
            None
        }
    };

    // Fast path for single-column PKs: zero heap allocation during `Parse`.
    if let [pk_col_idx] = schema.primary_key[..] {
        let Expr::Binary {
            left,
            op: BinaryOp::Eq,
            right,
        } = single_conjunct(cond?)?
        else {
            return None;
        };
        let val_expr = if col_ref_index(left) == Some(0) {
            right.as_ref()
        } else if col_ref_index(right) == Some(0) {
            left.as_ref()
        } else {
            return None;
        };
        return Some(match parse_part(&schema.columns[pk_col_idx], val_expr)? {
            KeyPart::Int(arg) => PkKey::Int(arg),
            KeyPart::Uuid(arg) => PkKey::Uuid(arg),
            KeyPart::Text(arg) => PkKey::Text(arg),
        });
    }

    let mut conjuncts = Vec::with_capacity(schema.primary_key.len());
    collect_conjuncts(cond?, &mut conjuncts);
    if conjuncts.len() != schema.primary_key.len() {
        return None;
    }

    let mut matched: Vec<Option<KeyPart>> = (0..schema.primary_key.len()).map(|_| None).collect();
    for c in conjuncts {
        let Expr::Binary {
            left,
            op: BinaryOp::Eq,
            right,
        } = c
        else {
            return None;
        };
        let (pos, val_expr) = if let Some(pos) = col_ref_index(left) {
            (pos, right.as_ref())
        } else {
            let pos = col_ref_index(right)?;
            (pos, left.as_ref())
        };
        if matched[pos].is_some() {
            return None;
        }
        let col = &schema.columns[schema.primary_key[pos]];
        matched[pos] = Some(parse_part(col, val_expr)?);
    }

    let parts: Vec<KeyPart> = matched.into_iter().collect::<Option<Vec<_>>>()?;
    Some(PkKey::Composite(parts))
}

fn is_system_table_ref(schema: Option<&str>, name: &str) -> bool {
    match schema {
        Some(s) => {
            s.eq_ignore_ascii_case("pg_catalog") || s.eq_ignore_ascii_case("information_schema")
        }
        None => name.get(..3).is_some_and(|p| p.eq_ignore_ascii_case("pg_")),
    }
}

fn compile_pk_select(
    session: &Session,
    q: &Query,
    described: Option<&[ColumnInfo]>,
) -> Option<PkSelectPlan> {
    let scope = PlanScope::of(session)?;
    if !q.with.is_empty() || !q.order_by.is_empty() || q.locking.is_some() {
        return None;
    }
    let limit = LimitArg::of(q.limit.as_ref())?;
    let offset = LimitArg::of(q.offset.as_ref())?;
    let SetExpr::Select(sel) = &q.body else {
        return None;
    };
    if sel.distinct
        || !sel.distinct_on.is_empty()
        || !sel.group_by.is_empty()
        || sel.having.is_some()
        || !sel.joins.is_empty()
    {
        return None;
    }
    let [
        TableFactor::Table {
            schema: tbl_schema,
            name: tbl_name,
            as_of: None,
            alias,
        },
    ] = &sel.from[..]
    else {
        return None;
    };
    if is_system_table_ref(tbl_schema.as_deref(), tbl_name) {
        return None;
    }
    let schema = session
        .resolve_table_cached(tbl_schema.as_deref(), tbl_name)
        .ok()??;
    if schema.row_security_enabled || schema.is_matview() {
        return None;
    }
    let qual = alias.as_deref().unwrap_or(&schema.name);
    let pk = pk_lookup(&schema, qual, sel.where_clause.as_ref())?;

    let mut first_col: Option<usize> = None;
    let mut proj_cols: Vec<usize> = Vec::new();
    let mut col_infos = if described.is_some() {
        Vec::new()
    } else {
        Vec::with_capacity(sel.projection.len())
    };
    let mut proj_len = 0usize;
    let mut project = |ci: usize, name: Option<&String>| -> Option<()> {
        let col = &schema.columns[ci];
        // Composite values need `RowDecoder` to attach their `RowType`.
        if col.data_type.composite().is_some() {
            return None;
        }
        let out_name = name.unwrap_or(&col.name);
        if let Some(cols) = described {
            let d = cols.get(proj_len)?;
            if d.name != *out_name || d.data_type != col.data_type {
                return None;
            }
        } else {
            col_infos.push(ColumnInfo {
                name: out_name.clone(),
                data_type: col.data_type.clone(),
                own_oid: None,
            });
        }
        match first_col {
            None => first_col = Some(ci),
            Some(first) => {
                if proj_cols.is_empty() {
                    let cap = described.map_or(sel.projection.len().max(2), <[ColumnInfo]>::len);
                    proj_cols.reserve(cap);
                    proj_cols.push(first);
                }
                proj_cols.push(ci);
            }
        }
        proj_len += 1;
        Some(())
    };
    for item in &sel.projection {
        match item {
            SelectItem::Wildcard => {
                for ci in 0..schema.columns.len() {
                    project(ci, None)?;
                }
            }
            SelectItem::QualifiedWildcard(q) if q.eq_ignore_ascii_case(qual) => {
                for ci in 0..schema.columns.len() {
                    project(ci, None)?;
                }
            }
            SelectItem::Expr {
                expr: Expr::Identifier(c),
                alias,
            } => project(schema.col_index(c)?, alias.as_ref())?,
            SelectItem::Expr {
                expr: Expr::CompoundIdent(parts),
                alias,
            } if parts.len() == 2 && parts[0].eq_ignore_ascii_case(qual) => {
                project(schema.col_index(&parts[1])?, alias.as_ref())?
            }
            _ => return None,
        }
    }
    let owned_col_infos = if let Some(cols) = described {
        if proj_len != cols.len() {
            return None;
        }
        None
    } else {
        Some(col_infos)
    };
    let proj = if proj_len == 1 {
        PkProj::Single(first_col?)
    } else {
        let max_col = proj_cols.iter().copied().max().map_or(0, |m| m + 1);
        let mask = ProjMask::new(&proj_cols, max_col);
        PkProj::Many {
            cols: proj_cols,
            mask,
            max_col,
        }
    };
    Some(PkSelectPlan {
        scope,
        table_id: schema.id,
        decoder: RowDecoder::new(&schema),
        pk,
        limit,
        offset,
        proj,
        col_infos: owned_col_infos,
    })
}

#[inline]
fn run_sync<R>(f: impl FnOnce() -> R) -> R {
    match tokio::runtime::Handle::try_current() {
        Ok(h) if h.runtime_flavor() == tokio::runtime::RuntimeFlavor::MultiThread => {
            // Single audited bridge from async wire tasks into sync SQL/store execution.
            #[allow(clippy::disallowed_methods)]
            tokio::task::block_in_place(|| {
                let _allow = kvist_store::enter_blocking_allowed();
                f()
            })
        }
        _ => {
            let _allow = kvist_store::enter_blocking_allowed();
            f()
        }
    }
}

/// Zero-`split_to` PG wire frame reader: returns `(msg_type, body_start, body_end)` indices
/// directly into `read_buf` without incrementing/decrementing `BytesMut` atomic refcounts!
#[inline]
async fn next_pg_frame(
    stream: &mut (impl AsyncRead + Unpin),
    read_buf: &mut BytesMut,
    read_pos: &mut usize,
    read_buf_oversized: &mut bool,
    max_len: usize,
) -> std::io::Result<Option<(u8, usize, usize)>> {
    loop {
        let avail = read_buf.len() - *read_pos;
        if avail >= 5 {
            let p = *read_pos;
            let msg_type = read_buf[p];
            let msg_len = u32::from_be_bytes([
                read_buf[p + 1],
                read_buf[p + 2],
                read_buf[p + 3],
                read_buf[p + 4],
            ]) as usize;
            if !(4..=max_len).contains(&msg_len) {
                return Err(std::io::Error::new(
                    std::io::ErrorKind::InvalidData,
                    "invalid message length",
                ));
            }
            let total = 1 + msg_len;
            if avail >= total {
                let body_start = p + 5;
                let body_end = p + total;
                *read_pos = body_end;
                return Ok(Some((msg_type, body_start, body_end)));
            }
            if *read_pos > 0 {
                if read_buf.capacity() > WIRE_BUF_MAX_IDLE_CAP {
                    *read_buf_oversized = true;
                }
                read_buf.advance(*read_pos);
                *read_pos = 0;
            }
            read_buf.reserve(total - read_buf.len());
            if read_buf.capacity() > WIRE_BUF_MAX_IDLE_CAP {
                *read_buf_oversized = true;
            }
        } else if *read_pos == read_buf.len() {
            read_buf.clear();
            *read_pos = 0;
            shrink_read_bytes_buf(read_buf, read_buf_oversized);
        } else if *read_pos > 0 {
            if read_buf.capacity() > WIRE_BUF_MAX_IDLE_CAP {
                *read_buf_oversized = true;
            }
            read_buf.advance(*read_pos);
            *read_pos = 0;
        }
        let n = stream.read_buf(read_buf).await?;
        if read_buf.capacity() > WIRE_BUF_MAX_IDLE_CAP {
            *read_buf_oversized = true;
        }
        if n == 0 {
            return Ok(None);
        }
    }
}

/// A message of a client that is not logged in yet.
async fn read_pg_message(
    stream: &mut WireStream,
    read_buf: &mut BytesMut,
) -> std::io::Result<Option<(u8, BytesMut)>> {
    let mut pos = 0usize;
    let mut oversized = false;
    match next_pg_frame(
        stream,
        read_buf,
        &mut pos,
        &mut oversized,
        MAX_SASL_MESSAGE_LEN,
    )
    .await?
    {
        Some((t, start, end)) => {
            let mut frame = read_buf.split_to(end);
            let _ = frame.split_to(start);
            Ok(Some((t, frame)))
        }
        None => Ok(None),
    }
}

/// A client that passed authentication.
struct Client {
    stream: WireStream,
    /// Bytes received but not handled yet.
    read_buf: BytesMut,
    session: Session,
    user: String,
    /// Where the client connects from, for the list of sessions.
    addr: Option<String>,
    login_epoch: Option<u64>,
}

/// Startup and authentication. `None` if the client was turned away or only sent a cancel request.
#[allow(clippy::too_many_arguments)]
async fn log_in(
    stream: WireStream,
    peer: Option<SocketAddr>,
    resolver: Arc<dyn StoreResolver>,
    auth: AuthMode,
    tls: Option<TlsAcceptor>,
    mut epoch_rx: Option<watch::Receiver<u64>>,
    limits: SessionLimits,
    per_branch_standard_limits: Option<SessionLimits>,
    memory_budget: Option<Arc<GlobalMemoryBudget>>,
) -> std::io::Result<Option<Client>> {
    // Only the proxy on this machine may speak for someone else.
    let may_be_proxy =
        matches!(stream, WireStream::Local(_)) || peer.is_some_and(|p| p.ip().is_loopback());
    let Some((mut stream, params)) = read_startup(stream, tls).await? else {
        return Ok(None);
    };
    let StartupParams {
        user,
        database,
        route: route_token,
        settings,
        proxied_for,
        ..
    } = params;
    let addr = proxied_for
        .filter(|_| may_be_proxy)
        .or_else(|| peer.map(|p| p.to_string()));

    let mut out = BytesMut::with_capacity(4096);
    let mut read_buf = BytesMut::with_capacity(16 * 1024);

    // Read the branch id and credential epoch before the password: if the branch is replaced or
    // its password is rotated during the handshake, the check below rejects the stale login.
    let login_epoch = epoch_rx.as_mut().map(|rx| *rx.borrow_and_update());
    let resolved = resolver
        .resolve(&database, &user, route_token.as_deref())
        .and_then(|(store, branch)| {
            if is_internal_mask_branch(&branch) {
                return Err(format!("branch \"{branch}\" not found"));
            }
            let id = store.branch_id(&branch);
            Ok((store, branch, id))
        });

    // Optional SCRAM-SHA-256 authentication challenge-response (RFC 5802 / PostgreSQL wire standard)
    let expected_pw = match &auth {
        AuthMode::Trust => None,
        AuthMode::ScramSha256(users) => Some(users.get(&user).cloned()),
        AuthMode::PerBranch(password_for) => {
            let found = resolved.as_ref().ok();
            Some(found.and_then(|(_, branch, _)| password_for(branch)))
        }
    };
    if let Some(expected_pw) = expected_pw {
        let auth_failed = format!("password authentication failed for user \"{user}\"");
        // An unknown user or branch runs the same handshake against a random password, so a
        // client can't find out which ones exist.
        let expected_pw = expected_pw.unwrap_or_else(random_password);
        write_auth_sasl(&mut out);
        stream.write_all(&out).await?;
        out.clear();

        let Some((b'p', init_body)) = read_pg_message(&mut stream, &mut read_buf).await? else {
            return Ok(None);
        };
        let (scram, server_first) = match ScramServerState::handle_initial(&expected_pw, &init_body)
        {
            Ok(pair) => pair,
            Err(_) => {
                write_fatal_error_response(&mut out, "28P01", &auth_failed);
                stream.write_all(&out).await?;
                return Ok(None);
            }
        };
        write_auth_sasl_continue(&mut out, &server_first);
        stream.write_all(&out).await?;
        out.clear();

        let Some((b'p', final_body)) = read_pg_message(&mut stream, &mut read_buf).await? else {
            return Ok(None);
        };
        let server_final = match scram.handle_final(&final_body) {
            Ok(sf) => sf,
            Err(_) => {
                write_fatal_error_response(&mut out, "28P01", &auth_failed);
                stream.write_all(&out).await?;
                return Ok(None);
            }
        };
        write_auth_sasl_final(&mut out, &server_final);
    }

    let (store, branch, branch_id) = match resolved {
        Ok(found) => found,
        Err(msg) => {
            write_fatal_error_response(&mut out, "3D000", &msg);
            stream.write_all(&out).await?;
            return Ok(None);
        }
    };

    // Validate requested database exists: check explicit CREATE DATABASE registry first,
    // then default databases (`postgres`/`template1`), and finally legacy branch-as-db alias!
    let active_db = if kvist_sql::catalog::is_default_database(&database) {
        "postgres".to_string()
    } else {
        let store_cl = store.clone();
        let branch_cl = branch.clone();
        let db_cl = database.clone();
        let explicit_exists = OffloadPool::global()
            .run_normal(move || {
                store_cl
                    .read_branch(&branch_cl)
                    .ok()
                    .and_then(|snap| {
                        kvist_sql::catalog::load_database(&snap, &db_cl)
                            .ok()
                            .flatten()
                    })
                    .is_some()
            })
            .await;
        if explicit_exists {
            database.to_ascii_lowercase()
        } else if database.eq_ignore_ascii_case(&branch) {
            "postgres".to_string()
        } else {
            write_fatal_error_response(
                &mut out,
                "3D000",
                &format!("database \"{database}\" does not exist"),
            );
            stream.write_all(&out).await?;
            return Ok(None);
        }
    };

    let effective_limits = resolver
        .session_limits_for(&store, &branch)
        .or_else(|| {
            per_branch_standard_limits.map(|std_limits| {
                SessionLimits::resolve_for_tier(
                    BranchTier::from_protected(branch == "main"),
                    std_limits,
                )
            })
        })
        .unwrap_or(limits);
    let mut session =
        Session::new_for_database(store, branch, active_db).with_limits(effective_limits);
    session.set_memory_budget(memory_budget);
    if branch_id.is_none() || session.branch_id() != branch_id {
        write_fatal_error_response(&mut out, "57P01", BRANCH_DELETED);
        stream.write_all(&out).await?;
        return Ok(None);
    }
    if let (Some(expected), Some(rx)) = (login_epoch, &epoch_rx)
        && *rx.borrow() != expected
    {
        write_fatal_error_response(&mut out, "57P01", CREDENTIALS_ROTATED);
        stream.write_all(&out).await?;
        return Ok(None);
    }
    let applied = settings.and_then(|settings| {
        (settings.iter()).try_for_each(|(name, value)| session.set_at_startup(name, value))
    });
    if let Err(e) = applied {
        write_fatal_sql_error(&mut out, &e);
        stream.write_all(&out).await?;
        return Ok(None);
    }
    let (client_addr, client_port) = parse_client_addr_port(addr.as_deref());
    session.set_client_info(&user, client_addr, client_port);
    write_auth_ok(&mut out);
    stream.write_all(&out).await?;
    Ok(Some(Client {
        stream,
        read_buf,
        session,
        user,
        addr,
        login_epoch,
    }))
}

struct AbortOnDrop(tokio::task::JoinHandle<()>);

impl Drop for AbortOnDrop {
    fn drop(&mut self) {
        self.0.abort();
    }
}

/// Why a connection stops, or, for `Sql`, why a message was not handled.
#[derive(Debug)]
enum Stop {
    Sql(SqlError),
    Closed,
    Fatal(&'static str, String),
    Io(std::io::Error),
}

impl From<SqlError> for Stop {
    fn from(e: SqlError) -> Self {
        Self::Sql(e)
    }
}

impl From<std::io::Error> for Stop {
    fn from(e: std::io::Error) -> Self {
        Self::Io(e)
    }
}

fn revoked(reason: &str) -> Stop {
    Stop::Fatal("57P01", reason.into())
}

fn protocol_violation(message: impl Into<String>) -> SqlError {
    SqlError::Pg {
        code: "08P01",
        message: message.into(),
    }
}

/// Tells when the server stops or the password that a client used is replaced.
#[derive(Clone)]
struct Revocation {
    shutdown: watch::Receiver<bool>,
    epoch: Option<watch::Receiver<u64>>,
    login_epoch: Option<u64>,
    drain: DrainWatch,
    /// Whether a drain ends the session as soon as it is idle.
    drains: bool,
}

impl Revocation {
    fn reason(&self) -> Option<&'static str> {
        let drained = || self.drain.is_ending().then_some(SESSION_TERMINATED);
        self.reason_to_hide_results().or_else(drained)
    }

    /// Any reason but a drain, after which a client may still hear of what it has done.
    fn reason_to_hide_results(&self) -> Option<&'static str> {
        if let (Some(expected), Some(rx)) = (self.login_epoch, &self.epoch)
            && *rx.borrow() != expected
        {
            return Some(CREDENTIALS_ROTATED);
        }
        (*self.shutdown.borrow()).then_some(LISTENER_STOPPED)
    }

    /// Resolves once there is a reason, which can be a drain if the session is idle since or from
    /// `idle_from`. Can be dropped and called again.
    async fn wait(&mut self, idle_from: Option<Instant>) -> &'static str {
        let idle_from = idle_from.filter(|_| self.drains).map(Into::into);
        loop {
            if let Some(reason) = self.reason() {
                return reason;
            }
            let closed = tokio::select! {
                res = self.shutdown.changed() => res.is_err(),
                res = async {
                    match &mut self.epoch {
                        Some(epoch) => epoch.changed().await,
                        None => std::future::pending().await,
                    }
                } => res.is_err(),
                () = self.drain.wait(idle_from) => return SESSION_TERMINATED,
            };
            if closed {
                return LISTENER_STOPPED;
            }
        }
    }
}

/// Answers are sent at the latest when there are this many bytes of them.
const MAX_BUFFERED_ANSWERS: usize = 1024 * 1024;

struct AdmissionGate {
    admission: Option<Arc<QueryAdmission>>,
    branch_id: Arc<str>,
}

impl AdmissionGate {
    /// Acquire a zero-`Arc`-clone `Protected` permit on inline attempts while skipping `Standard`
    /// admission until/unless the query actually offloads.
    #[inline]
    fn try_fast_protected(&self, session: &Session) -> Option<FastPermit<'_>> {
        let admission = self.admission.as_ref()?;
        (session.limits().tier == BranchTier::Protected).then(|| admission.acquire_protected_fast())
    }

    /// Synchronous zero-allocation fast path: `None` admission, `Protected`, `LockBypass`, or a
    /// free `Standard` slot. Returns `None` only when a `Standard` query must wait in the queue.
    #[inline]
    fn try_fast(&self, session: &Session) -> Option<Option<FastPermit<'_>>> {
        let Some(admission) = &self.admission else {
            return Some(None);
        };
        if session.limits().tier == BranchTier::Protected {
            return Some(Some(admission.acquire_protected_fast()));
        }
        if session.holds_locks() {
            return Some(Some(admission.acquire_lock_bypass_fast()));
        }
        admission
            .try_acquire_standard_fast(&self.branch_id)
            .map(Some)
    }

    #[cold]
    fn wait_slow(
        &self,
        session: &Session,
        mut revocation: Revocation,
    ) -> impl std::future::Future<Output = Result<Option<FastPermit<'static>>, Stop>> + Send + 'static
    {
        let admission = self.admission.clone();
        let branch_id = Arc::clone(&self.branch_id);
        let interrupt = session.interrupt();
        let stmt_timeout = interrupt
            .remaining_statement_timeout()
            .or_else(|| session.statement_timeout());
        let tx_deadline = session.transaction_deadline();
        async move {
            let Some(admission) = admission else {
                return Ok(None);
            };
            admission
                .acquire_standard_queued(
                    &branch_id,
                    &interrupt,
                    stmt_timeout,
                    tx_deadline,
                    async move { revocation.wait(None).await },
                )
                .await
                .map(|p| Some(FastPermit::Owned(p)))
                .map_err(|e| match e {
                    AdmissionError::Sql(err) => Stop::Sql(err),
                    AdmissionError::Revoked(reason) => revoked(reason),
                })
        }
    }
}

/// Acquire an admission permit synchronously on the fast path, falling back to async queuing only
/// when a `Standard` slot is contended. Expands inline so the fast path never constructs a future
/// or holds `!Sync` `&Session` across an `.await`.
macro_rules! admit_link {
    ($link:expr, $session:expr) => {
        match ($link).gate.try_fast($session) {
            Some(fast) => fast,
            None => {
                ($link)
                    .gate
                    .wait_slow($session, ($link).revocation.clone())
                    .await?
            }
        }
    };
}

/// Like `admit_link!`, releasing the mutable portal borrow only on the slow queued path and
/// re-borrowing it from `body` once the slot is granted.
macro_rules! admit_portal {
    ($self:expr, $portal:ident, $body:expr) => {
        match $self.link.gate.try_fast(&$self.session) {
            Some(fast) => (fast, $portal),
            None => {
                let _ = $portal;
                let slow = $self
                    .link
                    .gate
                    .wait_slow(&$self.session, $self.link.revocation.clone())
                    .await?;
                let mut msg = Fields {
                    buf: &$self.link.read_buf[$body],
                };
                let portal = match msg.text()? {
                    "" => $self.unnamed_portal.as_mut(),
                    name => $self.portals.get_mut(name),
                };
                (slow, portal.ok_or_else(|| undefined_portal(""))?)
            }
        }
    };
}

/// The bytes to and from a client.
struct Link {
    stream: ClientStream<WireStream>,
    read_buf: BytesMut,
    /// Everything in `read_buf` before this was handled.
    read_pos: usize,
    /// True once `read_buf` grew past `WIRE_BUF_MAX_IDLE_CAP` (tracks hidden capacity after `advance`).
    read_buf_oversized: bool,
    /// Whole messages that were not sent yet.
    out: BytesMut,
    revocation: Revocation,
    tracker: Tracker,
    gate: AdmissionGate,
    /// Set while the client has nothing going on that a drain has to wait for, from this time on.
    idle_from: Option<Instant>,
}

/// Resolves once the session has to end, with the reason. Can be dropped and called again.
async fn ended(
    revocation: &mut Revocation,
    tracker: &Tracker,
    idle_from: Option<Instant>,
) -> &'static str {
    tokio::select! {
        biased;
        reason = revocation.wait(idle_from) => reason,
        () = tracker.terminated() => SESSION_TERMINATED,
    }
}

/// A message as positions in the buffer.
fn checked_frame(
    frame: std::io::Result<Option<(u8, usize, usize)>>,
) -> Result<(u8, Range<usize>), Stop> {
    match frame {
        Ok(Some((kind, start, end))) => Ok((kind, start..end)),
        Ok(None) => Err(Stop::Closed),
        Err(e) if e.kind() == std::io::ErrorKind::InvalidData => {
            Err(Stop::Fatal("08P01", "invalid message length".into()))
        }
        Err(e) => Err(e.into()),
    }
}

impl Link {
    /// The next message as positions in `read_buf`. Can be dropped and called again.
    async fn read_frame(&mut self) -> Result<(u8, Range<usize>), Stop> {
        let frame = tokio::select! {
            biased;
            reason = ended(&mut self.revocation, &self.tracker, self.idle_from) => {
                return Err(revoked(reason));
            }
            res = next_pg_frame(
                &mut self.stream,
                &mut self.read_buf,
                &mut self.read_pos,
                &mut self.read_buf_oversized,
                MAX_MESSAGE_LEN,
            ) => res,
        };
        checked_frame(frame)
    }

    /// The next message, which has arrived already.
    async fn read_buffered_frame(&mut self) -> Result<(u8, Range<usize>), Stop> {
        let (buf, pos, oversized) = (
            &mut self.read_buf,
            &mut self.read_pos,
            &mut self.read_buf_oversized,
        );
        checked_frame(next_pg_frame(&mut self.stream, buf, pos, oversized, MAX_MESSAGE_LEN).await)
    }

    /// Does Sync follow, see `sync_follows`? Waits until that is known. The client cannot expect an
    /// answer in the meantime, because it has not even sent Flush.
    async fn sync_follows(&mut self) -> Result<bool, Stop> {
        loop {
            if let Some(found) = sync_follows(&self.read_buf[self.read_pos..]) {
                return Ok(found);
            }
            let read = tokio::select! {
                biased;
                reason = ended(&mut self.revocation, &self.tracker, None) => {
                    return Err(revoked(reason));
                }
                read = self.stream.read_buf(&mut self.read_buf) => read?,
            };
            if self.read_buf.capacity() > WIRE_BUF_MAX_IDLE_CAP {
                self.read_buf_oversized = true;
            }
            if read == 0 {
                return Err(Stop::Closed);
            }
        }
    }

    /// Flush `self.out` to the client without shrinking capacity (for mid-stream batches).
    async fn flush_chunk(&mut self) -> Result<(), Stop> {
        if self.out.is_empty() {
            return Ok(());
        }
        let send = async {
            self.stream.write_all(&self.out).await?;
            // TLS may still hold some of it.
            self.stream.flush().await
        };
        tokio::select! {
            biased;
            res = send => res?,
            // A client that does not read would keep its session, and its locks, forever.
            _ = ended(&mut self.revocation, &self.tracker, None) => return Err(Stop::Closed),
        }
        self.out.clear();
        Ok(())
    }

    async fn flush(&mut self) -> Result<(), Stop> {
        self.flush_chunk().await?;
        shrink_bytes_buf(&mut self.out);
        Ok(())
    }

    /// Reclaim oversized read/write wire buffers once all buffered bytes have been consumed.
    fn shrink_idle_buffers(&mut self) {
        shrink_bytes_buf(&mut self.out);
        if self.read_pos == self.read_buf.len() {
            self.read_buf.clear();
            self.read_pos = 0;
            shrink_read_bytes_buf(&mut self.read_buf, &mut self.read_buf_oversized);
        }
    }

    /// Write rows as they are in `zone`. Rows whose estimated payload exceeds
    /// `INLINE_MAX_ENCODE_BYTES` (e.g. multi-megabyte JSONB/text/bytea values) are encoded on
    /// `OffloadPool::Normal` so a Tokio worker is never blocked serializing huge values.
    async fn write_rows(
        &mut self,
        mut rows: impl Iterator<Item = Vec<Value>>,
        cols: &[ColumnInfo],
        formats: &[i16],
        zone: Option<Arc<SessionZone>>,
    ) -> Result<(), Stop> {
        loop {
            match self.write_some_rows(&mut rows, cols, formats, zone.clone())? {
                WriteChunk::Done => return Ok(()),
                WriteChunk::Flush => self.flush_chunk().await?,
                WriteChunk::LargeRow(row) => {
                    if !self.out.is_empty() {
                        self.flush_chunk().await?;
                    }
                    let cols_owned = cols.to_vec();
                    let fmts_owned = formats.to_vec();
                    let zone_owned = zone.clone();
                    let encoded = OffloadPool::global()
                        .run_normal(move || {
                            let _zone_guard = use_zone(zone_owned);
                            let mut buf = BytesMut::new();
                            write_data_row(&mut buf, &row, &cols_owned, &fmts_owned)?;
                            Ok::<BytesMut, SqlError>(buf)
                        })
                        .await?;
                    self.out.extend_from_slice(&encoded);
                    if self.out.len() > MAX_BUFFERED_ANSWERS {
                        self.flush_chunk().await?;
                    }
                }
            }
        }
    }

    /// Write rows until there are enough to send or a very large row needs offloaded encoding.
    fn write_some_rows(
        &mut self,
        rows: &mut impl Iterator<Item = Vec<Value>>,
        cols: &[ColumnInfo],
        formats: &[i16],
        zone: Option<Arc<SessionZone>>,
    ) -> SqlResult<WriteChunk> {
        let _zone_guard = use_zone(zone);
        for row in rows {
            if row_exceeds_inline_encode(&row) {
                return Ok(WriteChunk::LargeRow(row));
            }
            write_data_row(&mut self.out, &row, cols, formats)?;
            if self.out.len() > MAX_BUFFERED_ANSWERS {
                return Ok(WriteChunk::Flush);
            }
        }
        Ok(WriteChunk::Done)
    }

    /// Read more rows of a large result once the client has taken those before, `sent` so far.
    /// Until then this waits without a thread, a lock, or more than one part in memory. As in
    /// PostgreSQL, only the end of the session interrupts a write that the client does not read.
    async fn next_part(
        &mut self,
        session: &mut Session,
        running: Option<&ClientWait>,
        stream: &mut RowStream,
        sent: usize,
    ) -> Result<Vec<Vec<Value>>, Stop> {
        self.flush_chunk().await?;
        self.tracker.has_sent(sent as u64);
        // All messages are complete here, so this may also ask whether the client is still there.
        running.map_or(Ok(()), ClientWait::check)?;
        self.check_revoked(session)?;
        let _permit = admit_link!(self, session);
        Ok(run_sync(|| session.next_rows(stream))?)
    }

    fn check_revoked(&self, session: &Session) -> Result<(), Stop> {
        self.check_can_report(session)?;
        self.revocation
            .reason()
            .map_or(Ok(()), |reason| Err(revoked(reason)))
    }

    /// For a statement that is done, and maybe committed: if only the server stops, the client has
    /// to know that. The session ends right after.
    fn check_can_report(&self, session: &Session) -> Result<(), Stop> {
        if !session.is_branch_current() {
            return Err(revoked(BRANCH_DELETED));
        }
        if session.is_terminated() {
            return Err(revoked(SESSION_TERMINATED));
        }
        self.revocation
            .reason_to_hide_results()
            .map_or(Ok(()), |reason| Err(revoked(reason)))
    }

    fn write_tag(&mut self, tag: &str) {
        if tag.is_empty() {
            write_empty_query(&mut self.out);
        } else {
            write_command_complete(&mut self.out, tag);
        }
    }
}

/// Is Sync the next message in `buf`, apart from Close, which sqlx sends after every Execute?
/// `None` if that message has not arrived yet. Messages that will fail do not count.
fn sync_follows(buf: &[u8]) -> Option<bool> {
    const MAX_LOOKAHEAD: usize = 4096;
    let mut at = 0;
    loop {
        let kind = *buf.get(at)?;
        if !matches!(kind, b'S' | b'C') {
            return Some(false);
        }
        let len = buf.get(at + 1..at + 5)?;
        let len = u32::from_be_bytes([len[0], len[1], len[2], len[3]]) as usize;
        if kind == b'S' {
            return Some(len == 4);
        }
        let body = at + 5;
        at += 1 + len;
        if len < 4 || at > MAX_LOOKAHEAD {
            return Some(false);
        }
        let mut close = Fields {
            buf: buf.get(body..at)?,
        };
        if close.close_target().is_err() {
            return Some(false);
        }
    }
}

/// Reads the fields of a message.
struct Fields<'a> {
    buf: &'a [u8],
}

impl<'a> Fields<'a> {
    fn bytes(&mut self, len: usize) -> SqlResult<&'a [u8]> {
        let (bytes, rest) = (self.buf.split_at_checked(len))
            .ok_or_else(|| protocol_violation("insufficient data left in message"))?;
        self.buf = rest;
        Ok(bytes)
    }

    fn u16(&mut self) -> SqlResult<u16> {
        let bytes = self.bytes(2)?;
        Ok(u16::from_be_bytes([bytes[0], bytes[1]]))
    }

    fn i32(&mut self) -> SqlResult<i32> {
        let bytes = self.bytes(4)?;
        Ok(i32::from_be_bytes(bytes.try_into().unwrap()))
    }

    fn text(&mut self) -> SqlResult<&'a str> {
        let len = (self.buf.iter().position(|&b| b == 0))
            .ok_or_else(|| protocol_violation("invalid string in message"))?;
        let bytes = self.bytes(len + 1)?;
        utf8(&bytes[..len])
    }

    /// `None` is NULL.
    fn value(&mut self) -> SqlResult<Option<&'a [u8]>> {
        match self.i32()? {
            -1 => Ok(None),
            len => self.bytes(len as u32 as usize).map(Some),
        }
    }

    /// Whether each value is text (0) or binary (1): one for all, or none if all are text.
    fn formats(&mut self) -> SqlResult<Formats<'a>> {
        let len = usize::from(self.u16()?);
        Ok(Formats(self.bytes(len * 2)?))
    }

    fn end(&self) -> SqlResult<()> {
        match self.buf {
            [] => Ok(()),
            _ => Err(protocol_violation("invalid message format")),
        }
    }

    /// The whole Close message: whether it is for a statement, not a portal, and the name.
    fn close_target(&mut self) -> SqlResult<(bool, &'a str)> {
        let kind = self.bytes(1)?[0];
        let name = self.text()?;
        self.end()?;
        match kind {
            b'S' => Ok((true, name)),
            b'P' => Ok((false, name)),
            other => Err(protocol_violation(format!(
                "invalid CLOSE message subtype {other}"
            ))),
        }
    }
}

#[derive(Clone, Copy)]
struct Formats<'a>(&'a [u8]);

impl Formats<'_> {
    fn len(self) -> usize {
        self.0.len() / 2
    }

    fn get(self, i: usize) -> i16 {
        let at = if self.len() == 1 { 0 } else { i * 2 };
        self.0
            .get(at..at + 2)
            .map_or(0, |b| i16::from_be_bytes([b[0], b[1]]))
    }
}

fn check_format(format: i16) -> SqlResult<()> {
    match format {
        0 | 1 => Ok(()),
        _ => Err(SqlError::Pg {
            code: "22023",
            message: format!("unsupported format code: {format}"),
        }),
    }
}

/// Single shared Parse implementation used by both inline attempts and `OffloadPool::Normal`.
fn parse_frame_into_prepared(
    session: &mut Session,
    frame: &[u8],
    name_exists: bool,
    named_count: usize,
    track: bool,
) -> SqlResult<(String, Option<String>, PreparedStmt)> {
    let mut msg = Fields { buf: frame };
    let name = msg.text()?.to_string();
    let sql = msg.text()?;
    let sql_len = sql.len();
    let mut oids = Vec::new();
    for _ in 0..msg.u16()? {
        oids.push(msg.i32()?);
    }
    msg.end()?;
    if !name.is_empty() && !name_exists && named_count >= MAX_PREPARED_STATEMENTS_PER_CONN {
        return Err(SqlError::Pg {
            code: "53200",
            message: "too many prepared statements on this connection".into(),
        });
    }
    let stmt = parse_one(sql)?;
    if !matches!(stmt, Statement::Empty) {
        check_can_run(session, &stmt)?;
    }
    session.refresh_catalog();
    let known = (oids.iter())
        .map(|&oid| param_type(session, oid))
        .collect::<SqlResult<Vec<_>>>()?;
    let param_types = session.parameter_types(&stmt, &known)?;
    oids.resize(param_types.len(), 0);
    for (oid, t) in oids.iter_mut().zip(&param_types) {
        if *oid == 0 {
            // Drivers need to know how to encode it.
            *oid = t.as_ref().unwrap_or(&DataType::Text).pg_oid();
        }
    }
    if name_exists {
        return Err(SqlError::Pg {
            code: "42P05",
            message: format!("prepared statement \"{name}\" already exists"),
        });
    }
    let normalized = track.then(|| normalize(sql));
    let inline_eligible = sql_len <= INLINE_MAX_SQL_BYTES && Session::stmt_can_try_inline(&stmt);
    let source = Arc::new(Prepared {
        stmt,
        sql: truncate_activity_sql(sql),
        tracked: None,
        param_oids: oids,
        param_types,
        named: !name.is_empty(),
        inline_eligible,
    });
    let ps = PreparedStmt::new(session, source);
    if kvist_store::offload_triggered() {
        return Err(SqlError::needs_offload());
    }
    Ok((name, normalized, ps))
}

/// Single shared Bind implementation used by both inline attempts and `OffloadPool::Normal`.
fn bind_frame_into_portal(
    session: &Session,
    frame: &[u8],
    ps: Arc<PreparedStmt>,
    existing_portal: Option<Portal>,
    name: &str,
) -> (Arc<PreparedStmt>, Portal, SqlResult<()>) {
    let active_ps = if !ps.is_current(session) {
        ps.renewed(session, false).unwrap_or(ps)
    } else {
        ps
    };
    let mut portal = existing_portal.unwrap_or_else(|| Portal::new(&active_ps));
    let res = (|| -> SqlResult<()> {
        let mut msg = Fields { buf: frame };
        let _ = msg.text()?;
        let _ = msg.text()?;
        bind(session, &mut portal, &active_ps, name, &mut msg)
    })();
    (active_ps, portal, res)
}

enum DescribeOutcome {
    Statement(Option<Arc<PreparedStmt>>),
    Portal(Option<Vec<ColumnInfo>>),
}

/// Single shared Describe implementation used by both inline attempts and `OffloadPool::Normal`.
fn describe_with_session(
    session: &mut Session,
    kind: u8,
    ps: &Arc<PreparedStmt>,
    formats: &[i16],
    out: &mut BytesMut,
) -> SqlResult<DescribeOutcome> {
    session.refresh_catalog();
    ps.check_describe(session)?;
    match kind {
        b'S' => {
            let renewed = if !ps.is_current(session) {
                ps.renewed(session, true)
            } else {
                None
            };
            let active = renewed.as_ref().unwrap_or(ps);
            write_parameter_description(out, &active.param_oids);
            active.describe(session, &[0], out);
            Ok(DescribeOutcome::Statement(renewed))
        }
        b'P' => {
            let told = (!ps.is_current(session)).then(|| ps.columns(session).into_owned());
            ps.describe(session, formats, out);
            Ok(DescribeOutcome::Portal(told))
        }
        other => Err(protocol_violation(format!(
            "invalid DESCRIBE message subtype {other}"
        ))),
    }
}

/// Fill `portal` with what a Bind message has after the names.
fn bind(
    session: &Session,
    portal: &mut Portal,
    ps: &Arc<PreparedStmt>,
    name: &str,
    msg: &mut Fields,
) -> SqlResult<()> {
    let formats = msg.formats()?;
    let count = usize::from(msg.u16()?);
    if formats.len() > 1 && formats.len() != count {
        return Err(protocol_violation(format!(
            "bind message has {} parameter formats but {count} parameters",
            formats.len()
        )));
    }
    if count != ps.param_oids.len() {
        return Err(protocol_violation(format!(
            "bind message supplies {count} parameters, but prepared statement \"{name}\" \
             requires {}",
            ps.param_oids.len()
        )));
    }
    check_can_run(session, &ps.stmt)?;
    let _zone_guard = session.use_time_zone();
    portal.run = Run::Dropped;
    portal.told = None;
    if !Arc::ptr_eq(&portal.ps, ps) {
        portal.ps = Arc::clone(ps);
    }
    portal.param_count = count;
    portal.params.clear();
    portal.fast_i64_valid = ps.fast_plan.is_some()
        && count <= portal.fast_i64_params.len()
        && ps.param_oids.iter().all(|o| matches!(o, 20 | 21 | 23)); // Int8 | Int2 | Int4
    for (i, &oid) in ps.param_oids.iter().enumerate() {
        let raw = msg.value()?;
        let format = formats.get(i);
        check_format(format)?;
        if portal.fast_i64_valid {
            let int = match (raw, format, oid) {
                (None, ..) => Some(None),
                (Some(raw), 0, _) => (parse_i64_fast(raw))
                    .filter(|&n| check_int_range(n, &DataType::from_pg_oid(oid)).is_ok())
                    .map(Some),
                (Some(&[a, b]), 1, 21) => Some(Some(i16::from_be_bytes([a, b]).into())),
                (Some(&[a, b, c, d]), 1, 23) => Some(Some(i32::from_be_bytes([a, b, c, d]).into())),
                (Some(raw), 1, 20) => raw.try_into().ok().map(|b| Some(i64::from_be_bytes(b))),
                _ => None,
            };
            if let Some(int) = int {
                portal.fast_i64_params[i] = int;
                continue;
            }
            // Not just integers after all.
            portal.fast_i64_valid = false;
            let ints = portal.fast_i64_params[..i].iter();
            (portal.params).extend(ints.map(|n| n.map_or(Value::Null, Value::Int64)));
        }
        portal.params.push(match (raw, &ps.param_types[i]) {
            // Their OIDs do not say what they consist of.
            (Some(raw), Some(ty)) if format == 1 && ty.composite().is_some() => {
                decode_binary(raw, oid, ty)?
            }
            _ => decode_param(raw, format, oid)?,
        });
    }
    let results = msg.formats()?;
    msg.end()?;
    if results.len() > 1 {
        // They are for the columns that the client knows.
        ps.check_columns(session, &ps.cols)?;
        let columns = ps.columns(session).len();
        if columns > 0 && results.len() != columns {
            return Err(protocol_violation(format!(
                "bind message has {} result formats but query has {columns} columns",
                results.len()
            )));
        }
    }
    portal.result_formats.clear();
    portal
        .result_formats
        .extend((0..results.len()).map(|i| results.get(i)));
    portal.run = Run::New;
    Ok(())
}

/// Can only be used where they are, not as a part of a transaction that spans several messages.
fn ends_or_needs_no_transaction(stmt: &Statement) -> bool {
    matches!(
        stmt,
        Statement::Begin { .. }
            | Statement::Commit
            | Statement::Rollback { .. }
            | Statement::Savepoint(_)
            | Statement::ReleaseSavepoint(_)
            | Statement::Empty
    )
}

fn is_copy(stmt: &Statement) -> bool {
    matches!(
        stmt,
        Statement::CopyFromStdin { .. } | Statement::CopyToStdout { .. }
    )
}

/// Does it send rows after it has changed something?
fn returns_written_rows(stmt: &Statement) -> bool {
    match stmt {
        Statement::Insert(s) => !s.returning.is_empty(),
        Statement::Update(s) => !s.returning.is_empty(),
        Statement::Delete(s) => !s.returning.is_empty(),
        Statement::Merge(s) => !s.returning.is_empty(),
        Statement::Query(q) => q
            .with
            .iter()
            .any(|cte| !matches!(cte.body, CteBody::Query(_))),
        _ => false,
    }
}

fn runs_outside_transactions(stmt: &Statement) -> bool {
    matches!(
        stmt,
        Statement::Vacuum
            | Statement::DiscardAll
            | Statement::CreateDatabase { .. }
            | Statement::DropDatabase { .. }
            | Statement::Reindex {
                concurrently: true,
                ..
            }
    )
}

fn check_can_run(session: &Session, stmt: &Statement) -> SqlResult<()> {
    match stmt {
        Statement::Commit | Statement::Rollback { .. } => Ok(()),
        _ => session.check_not_aborted(),
    }
}

fn undefined_statement(name: &str) -> SqlError {
    SqlError::Pg {
        code: "26000",
        message: format!("prepared statement \"{name}\" does not exist"),
    }
}

fn undefined_portal(name: &str) -> SqlError {
    SqlError::Pg {
        code: "34000",
        message: format!("portal \"{name}\" does not exist"),
    }
}

/// Clients can't read more columns than this.
const MAX_COLUMNS: usize = 1664;

fn check_columns(cols: &[ColumnInfo]) -> SqlResult<()> {
    if cols.len() <= MAX_COLUMNS {
        return Ok(());
    }
    Err(SqlError::Pg {
        code: "54011",
        message: format!("target lists can have at most {MAX_COLUMNS} entries"),
    })
}

#[derive(Clone, Copy)]
enum IdleTimeoutKind {
    IdleInTransaction,
    Transaction,
}

struct Connection {
    link: Link,
    session: SessionSlot,
    listener: Listener,
    commit_durability: Option<Arc<dyn CommitDurabilityHook>>,
    prepared: HashMap<String, Arc<PreparedStmt>>,
    /// The statement of the last Bind, which is likely that of the next one.
    last_stmt: Option<(String, Arc<PreparedStmt>)>,
    portals: HashMap<String, Portal>,
    /// Kept for its buffers when it can't be used any longer.
    unnamed_portal: Option<Portal>,
    /// How many portals there were so far.
    portal_count: u64,
    /// The savepoints of the transaction, and `portal_count` when they were made.
    savepoints: Vec<(String, u64)>,
    /// Until then the client is new, and a drain gives it time for its first statements.
    settled: Instant,
    /// The transaction ends at this time if the client says nothing until then.
    idle_deadline: Option<(Instant, IdleTimeoutKind)>,
    /// After an error in the extended protocol.
    skip_until_sync: bool,
    reported: ReportedSettings,
    inline_exec: bool,
    /// Start of the current uninterrupted inline pipeline burst; yields after 500 µs.
    inline_burst_started: Option<Instant>,
    /// Weighted inline frames executed since the last yield/flush/clock check.
    inline_burst_frames: u16,
    #[cfg(test)]
    fast_pk_select_hits: u64,
    #[cfg(test)]
    fast_pk_update_hits: u64,
    #[cfg(test)]
    fast_fallback_hits: u64,
}

/// What the client was told about the settings of its session.
#[derive(Default)]
struct ReportedSettings {
    /// `Session::settings_version` at that time.
    version: Option<u64>,
    values: HashMap<&'static str, String>,
}

impl ReportedSettings {
    /// Write a `ParameterStatus` for every setting with another value than before.
    fn write_changes(&mut self, session: &Session, out: &mut BytesMut) {
        if self.version.replace(session.settings_version()) == Some(session.settings_version()) {
            return;
        }
        for (name, value) in session.reported_settings() {
            if self.values.get(name).is_none_or(|told| told != value) {
                write_parameter_status(out, name, value);
                self.values.insert(name, value.to_string());
            }
        }
    }
}

/// Construct a [`CommitDurabilityWait`] borrowing disjoint fields of [`Connection`] so it never
/// conflicts with [`FastPermit`]'s immutable borrow of `link.gate` or `portal` borrows.
/// The effective `statement_timeout` / `transaction_timeout` deadline is captured right before
/// statement execution or `stage_commit()` runs.
macro_rules! durability_wait {
    ($conn:expr) => {
        $conn
            .commit_durability
            .as_ref()
            .map(|hook| CommitDurabilityWait {
                hook,
                revocation: &mut $conn.link.revocation,
                tracker: &$conn.link.tracker,
                deadline: None,
            })
    };
}

#[allow(clippy::too_many_arguments)]
async fn handle_connection(
    client: Client,
    hub: NotifyHub,
    revocation: Revocation,
    telemetry: Option<Arc<BranchTelemetry>>,
    admission: Option<Arc<QueryAdmission>>,
    admission_branch_id: Option<Arc<str>>,
    commit_durability: Option<Arc<dyn CommitDurabilityHook>>,
    inline_exec: bool,
) -> std::io::Result<()> {
    let Client {
        stream,
        read_buf,
        session,
        user,
        addr,
        ..
    } = client;
    if let Some(adm) = &admission {
        session
            .interrupt()
            .set_protected_active_counter(adm.protected_active_counter());
    }
    let admission_branch_id =
        admission_branch_id.unwrap_or_else(|| Arc::<str>::from(session.branch()));
    let mut out = BytesMut::with_capacity(4096);

    // Send standard PostgreSQL v3 startup sequence
    write_parameter_status(&mut out, "server_version", "17.0 (KvistDB)");
    write_parameter_status(&mut out, "server_encoding", "UTF8");
    write_parameter_status(&mut out, "integer_datetimes", "on");
    write_parameter_status(&mut out, "is_superuser", "on");
    write_parameter_status(&mut out, "session_authorization", &user);
    write_parameter_status(&mut out, "kvist.branch", session.branch());
    let mut reported = ReportedSettings::default();
    reported.write_changes(&session, &mut out);
    let cancel_key = CancelKey::register(&session);
    let pid = cancel_key.0;
    let tracker = Tracker::new(telemetry, &session, pid, &user, addr);
    write_backend_key_data(&mut out, pid, cancel_key.1);
    write_ready_for_query(&mut out, b'I');

    // Cancel any running query immediately if this session is revoked (rotation or listener stop).
    let _revoke_canceller = {
        let interrupt = session.interrupt();
        let mut revocation = revocation.clone();
        AbortOnDrop(tokio::spawn(async move {
            revocation.wait(None).await;
            interrupt.cancel();
        }))
    };
    let settled = Instant::now() + NEW_CLIENT_GRACE;
    let stream = ClientStream::new(stream);
    session.interrupt().watch_client(stream.watch());
    let read_buf_oversized = read_buf.capacity() > WIRE_BUF_MAX_IDLE_CAP;
    let mut conn = Connection {
        link: Link {
            stream,
            read_buf,
            read_pos: 0,
            read_buf_oversized,
            out,
            revocation,
            tracker,
            gate: AdmissionGate {
                admission,
                branch_id: admission_branch_id,
            },
            idle_from: Some(settled),
        },
        session: SessionSlot::new(session),
        listener: Listener {
            hub,
            pid,
            channels: HashSet::new(),
            subscription: None,
        },
        commit_durability,
        prepared: HashMap::new(),
        last_stmt: None,
        portals: HashMap::new(),
        unnamed_portal: None,
        portal_count: 0,
        savepoints: Vec::new(),
        settled,
        idle_deadline: None,
        skip_until_sync: false,
        reported,
        inline_exec,
        inline_burst_started: None,
        inline_burst_frames: 0,
        #[cfg(test)]
        fast_pk_select_hits: 0,
        #[cfg(test)]
        fast_pk_update_hits: 0,
        #[cfg(test)]
        fast_fallback_hits: 0,
    };
    match conn.serve().await {
        Ok(()) | Err(Stop::Closed) => {
            conn.session.finish().await;
            Ok(())
        }
        Err(Stop::Io(e)) => {
            conn.session.finish().await;
            Err(e)
        }
        Err(Stop::Sql(e)) => {
            conn.session.finish().await;
            Err(std::io::Error::other(e))
        }
        Err(Stop::Fatal(code, message)) => {
            // There could be rows of a branch that was replaced.
            let hides_results = code == "57P01" && conn.check_can_report().is_err();
            let Connection { link, session, .. } = conn;
            // Release its locks and persist any unsaved sequences off-worker before telling anyone.
            session.finish().await;
            let Link {
                mut stream,
                mut out,
                tracker,
                ..
            } = link;
            drop(tracker);
            if hides_results {
                out.clear();
            }
            write_fatal_error_response(&mut out, code, &message);
            let _ = tokio::time::timeout(GOODBYE_TIMEOUT, stream.write_all(&out)).await;
            let _ = tokio::time::timeout(GOODBYE_TIMEOUT, stream.shutdown()).await;
            // Closing a socket with unread data resets it, and then the client may never read why.
            let rest = async {
                while stream.read_buf(&mut out).await.is_ok_and(|n| n > 0) {
                    out.clear()
                }
            };
            let _ = tokio::time::timeout(LINGER, rest).await;
            Ok(())
        }
    }
}

/// How long to wait for a client to read why it is disconnected.
const GOODBYE_TIMEOUT: Duration = Duration::from_secs(5);
/// How long to wait after that for the client to hang up as well.
const LINGER: Duration = Duration::from_millis(100);

impl Connection {
    async fn serve(&mut self) -> Result<(), Stop> {
        self.link.flush().await?;
        loop {
            let is_reporting = self.is_reporting();
            let (kind, body) = match is_reporting {
                true => self.link.read_buffered_frame().await?,
                false => self.next_message().await?,
            };
            self.link.idle_from = None;
            if kind == b'X' {
                return Ok(());
            }
            // `out` can hold rows read by an earlier message, possibly after the branch was
            // replaced or its password was rotated.
            match is_reporting {
                true => self.check_can_report()?,
                false => self.check_revoked()?,
            }
            if !b"QPBDECHSdcfF".contains(&kind) {
                let message = format!("invalid frontend message type {kind}");
                return Err(Stop::Fatal("08P01", message));
            }
            if self.skip_until_sync && kind != b'S' {
                continue;
            }
            let res = match kind {
                b'Q' => self.simple_query(body).await,
                b'P' => self.parse_async(body).await.map_err(Stop::Sql),
                b'B' => match self.try_bind_inline(body.clone()) {
                    Some(res) => res.map_err(Stop::Sql),
                    None => self.bind_offloaded(body).await.map_err(Stop::Sql),
                },
                b'D' => self.describe_async(body).await.map_err(Stop::Sql),
                b'E' => self.execute(body).await,
                b'C' => self.close(body).map_err(Stop::Sql),
                b'H' if body.is_empty() => {
                    self.reset_inline_burst();
                    self.session.finish_wire_query();
                    self.link.flush().await
                }
                b'S' if body.is_empty() => self.sync().await,
                b'H' => Err(protocol_violation("invalid message format").into()),
                b'S' => {
                    self.fail(&protocol_violation("invalid message format"));
                    self.ready().await
                }
                b'F' => {
                    self.fail(&SqlError::feature_not_supported("function calls"));
                    self.ready().await
                }
                // Data of a COPY that has failed already.
                _ => Ok(()),
            };
            match res {
                Ok(()) if self.link.out.len() <= MAX_BUFFERED_ANSWERS => {
                    if self.link.read_pos < self.link.read_buf.len() {
                        self.inline_burst_frames = self.inline_burst_frames.saturating_add(1);
                        if self.inline_burst_frames >= INLINE_YIELD_FRAME_STRIDE {
                            self.maybe_yield_inline_slow().await;
                        }
                    } else {
                        self.reset_inline_burst();
                    }
                }
                Ok(()) => {
                    self.reset_inline_burst();
                    self.link.flush().await?;
                }
                // Only messages of the extended protocol get here.
                Err(Stop::Sql(e)) => {
                    // It may have failed because the session has to end.
                    self.check_revoked()?;
                    if e.sqlstate() == "25P04" {
                        return Err(Stop::Fatal("25P04", e.to_string()));
                    }
                    self.fail(&e);
                    self.skip_until_sync = true;
                    // The client may wait for it before it sends Sync.
                    self.link.flush().await?;
                }
                Err(stop) => return Err(stop),
            }
        }
    }

    #[inline]
    fn reset_inline_burst(&mut self) {
        self.inline_burst_started = None;
        self.inline_burst_frames = 0;
    }

    /// Yield cooperatively if this connection has been running pipelined inline frames on one
    /// Tokio worker for at least [`INLINE_YIELD_INTERVAL`] without an `.await` point.
    #[cold]
    async fn maybe_yield_inline_slow(&mut self) {
        self.inline_burst_frames = 0;
        match self.inline_burst_started {
            Some(started) if started.elapsed() >= INLINE_YIELD_INTERVAL => {
                self.inline_burst_started = None;
                tokio::task::yield_now().await;
            }
            Some(_) => {}
            None => self.inline_burst_started = Some(Instant::now()),
        }
    }

    /// Whether statements have committed, and only the Sync that has arrived already is missing for
    /// the client to know. The end of the server can wait for that.
    fn is_reporting(&self) -> bool {
        !self.link.out.is_empty()
            && self.session.tx_status_byte() == b'I'
            && !self.session.in_implicit_transaction()
            && sync_follows(&self.link.read_buf[self.link.read_pos..]) == Some(true)
    }

    /// Wait for a message, and send notifications in the meantime.
    async fn next_message(&mut self) -> Result<(u8, Range<usize>), Stop> {
        loop {
            // A transaction does not hear of anything until it ends.
            let sub = (self.listener.subscription.as_mut())
                .filter(|_| self.session.tx_status_byte() == b'I');
            let Some(sub) = sub else {
                let idle = self.idle_deadline.take();
                let tx = (self.session.tx_status_byte() != b'I')
                    .then(|| self.session.transaction_deadline())
                    .flatten()
                    .map(|at| (at, IdleTimeoutKind::Transaction));
                let next_deadline = match (idle, tx) {
                    (Some(i), Some(t)) => Some(if t.0 <= i.0 { t } else { i }),
                    (Some(i), None) => Some(i),
                    (None, Some(t)) => Some(t),
                    (None, None) => None,
                };
                let Some((deadline, kind)) = next_deadline else {
                    return self.link.read_frame().await;
                };
                let timeout_err = || match kind {
                    IdleTimeoutKind::IdleInTransaction => Stop::Fatal(
                        "25P03",
                        "terminating connection due to idle-in-transaction timeout".into(),
                    ),
                    IdleTimeoutKind::Transaction => {
                        Stop::Fatal("25P04", TRANSACTION_TIMEOUT_MESSAGE.into())
                    }
                };
                if Instant::now() >= deadline {
                    return Err(timeout_err());
                }
                let frame = tokio::time::timeout_at(deadline.into(), self.link.read_frame());
                return frame.await.unwrap_or_else(|_| Err(timeout_err()));
            };
            let notification = tokio::select! {
                biased;
                frame = self.link.read_frame() => return frame,
                notification = sub.rx.recv() => notification,
            };
            self.check_revoked()?;
            (self.listener).write(notification, &self.session, &mut self.link.out);
            self.link.flush().await?;
        }
    }

    fn check_revoked(&self) -> Result<(), Stop> {
        self.link.check_revoked(&self.session)
    }

    fn check_can_report(&self) -> Result<(), Stop> {
        self.link.check_can_report(&self.session)
    }

    /// Report an error and end the implicit transaction, if any.
    fn fail(&mut self, e: &SqlError) {
        if self.session.in_implicit_transaction() {
            let rollback = Statement::Rollback { to_savepoint: None };
            if self.session.has_unsaved_sequences() {
                run_sync(|| {
                    let _ = self.session.execute_stmt(&rollback, &[]);
                });
            } else {
                let _ = self.session.execute_stmt(&rollback, &[]);
            }
            self.link.tracker.transaction_ended(false);
            self.drop_portals();
        } else {
            self.session.fail_transaction();
        }
        self.session.take_channel_actions();
        self.write_notices();
        write_sql_error(&mut self.link.out, e);
    }

    /// What functions had to say while the last statement ran.
    fn write_notices(&mut self) {
        for notice in self.session.take_notices() {
            write_notice(&mut self.link.out, &notice);
        }
    }

    /// Portals do not outlive their transaction.
    fn drop_portals(&mut self) {
        self.savepoints.clear();
        if self.savepoints.capacity() > PORTAL_VEC_MAX_IDLE_CAP {
            self.savepoints = Vec::new();
        }
        self.portals.clear();
        if self.portals.capacity() > PORTAL_VEC_MAX_IDLE_CAP {
            self.portals = HashMap::new();
        }
        if let Some(portal) = &mut self.unnamed_portal {
            portal.drop_run();
        }
    }

    async fn ready(&mut self) -> Result<(), Stop> {
        let status = self.session.tx_status_byte();
        if status == b'I' {
            self.drop_portals();
            while let Some(sub) = &mut self.listener.subscription {
                let notification = match sub.rx.try_recv() {
                    Ok(msg) => Ok(msg),
                    Err(broadcast::error::TryRecvError::Lagged(n)) => {
                        Err(broadcast::error::RecvError::Lagged(n))
                    }
                    Err(broadcast::error::TryRecvError::Closed) => {
                        Err(broadcast::error::RecvError::Closed)
                    }
                    Err(broadcast::error::TryRecvError::Empty) => break,
                };
                (self.listener).write(notification, &self.session, &mut self.link.out);
            }
        }
        self.check_can_report()?;
        self.link.tracker.ready(&self.session);
        self.session.finish_wire_query();
        (self.reported).write_changes(&self.session, &mut self.link.out);
        write_ready_for_query(&mut self.link.out, status);
        self.link.flush().await?;
        self.link.shrink_idle_buffers();
        self.link.idle_from = (status == b'I').then(|| self.settled.max(Instant::now()));
        self.idle_deadline = match status {
            b'I' => None,
            _ => {
                let idle = self
                    .session
                    .idle_in_transaction_timeout()
                    .and_then(|timeout| Instant::now().checked_add(timeout))
                    .map(|at| (at, IdleTimeoutKind::IdleInTransaction));
                let tx = self
                    .session
                    .transaction_deadline()
                    .map(|at| (at, IdleTimeoutKind::Transaction));
                match (idle, tx) {
                    (Some(i), Some(t)) => Some(if t.0 <= i.0 { t } else { i }),
                    (Some(i), None) => Some(i),
                    (None, Some(t)) => Some(t),
                    (None, None) => None,
                }
            }
        };
        Ok(())
    }

    async fn sync(&mut self) -> Result<(), Stop> {
        self.skip_until_sync = false;
        if self.session.in_implicit_transaction() {
            match self.commit_implicit().await {
                Ok(()) => {}
                Err(Stop::Sql(e)) => {
                    self.check_revoked()?;
                    if e.sqlstate() == "25P04" {
                        return Err(Stop::Fatal("25P04", e.to_string()));
                    }
                    self.fail(&e);
                }
                Err(stop) => return Err(stop),
            }
        }
        self.ready().await
    }

    async fn commit_implicit(&mut self) -> Result<(), Stop> {
        let mut permit = if self.session.commit_may_block() {
            admit_link!(self.link, &self.session)
        } else {
            None
        };
        let res = commit(&mut self.session, &mut permit, durability_wait!(self)).await;
        drop(permit);
        if !self.session.in_implicit_transaction() {
            let committed = matches!(res, Ok("COMMIT"));
            self.link.tracker.transaction_ended(committed);
        }
        res?;
        self.listener.apply(&mut self.session);
        Ok(())
    }

    /// Report a statement that has run, unless the connection ends with it.
    fn finish<T>(
        &self,
        running: Option<Running>,
        query: Option<&TrackedQuery>,
        stmt: &Statement,
        res: Result<T, Stop>,
        affected: impl Fn(&T) -> Affected,
    ) -> Result<T, Stop> {
        let (done, res) = match res {
            Ok(v) => (Ok(affected(&v)), Ok(v)),
            Err(Stop::Sql(e)) => (Err(e), Err(())),
            Err(stop) => return Err(stop),
        };
        (self.link.tracker).end(running, query, &self.session, stmt, &done);
        match (res, done) {
            (Ok(v), _) => Ok(v),
            (_, Err(e)) => Err(Stop::Sql(e)),
            (Err(()), Ok(_)) => unreachable!("a failed statement has an error"),
        }
    }

    async fn simple_query(&mut self, body: Range<usize>) -> Result<(), Stop> {
        match self.run_simple_query(body).await {
            Err(Stop::Sql(e)) => {
                // It may have failed because the session has to end.
                self.check_revoked()?;
                if e.sqlstate() == "25P04" {
                    return Err(Stop::Fatal("25P04", e.to_string()));
                }
                self.fail(&e);
            }
            res => res?,
        }
        self.ready().await
    }

    async fn run_simple_query(&mut self, body: Range<usize>) -> Result<(), Stop> {
        self.forget_statement("");
        let sql_fits_inline = body.len() <= INLINE_MAX_SQL_BYTES;
        let (mut stmts, queries) = if sql_fits_inline {
            let mut msg = Fields {
                buf: &self.link.read_buf[body],
            };
            let sql = msg.text()?;
            msg.end()?;
            let raw_sql = truncate_activity_sql(sql);
            self.session.begin_wire_query_arc(&raw_sql);
            let stmts = kvist_sql::parse_sql(sql)
                .inspect_err(|e| self.link.tracker.parse_failed(sql, e))?;
            let queries = match stmts.len() {
                0 => Vec::new(),
                n => self.link.tracker.queries(sql, n),
            };
            (stmts, queries)
        } else {
            let raw = self.link.read_buf[body.clone()].to_vec();
            let track = self.link.tracker.is_enabled();
            let parsed = OffloadPool::global()
                .run_normal(
                    move || -> SqlResult<(Vec<Statement>, Vec<String>, Arc<str>)> {
                        let mut msg = Fields { buf: &raw };
                        let sql = msg.text()?;
                        msg.end()?;
                        let stmts = kvist_sql::parse_sql(sql)?;
                        let normalized = if track && !stmts.is_empty() {
                            normalize_all(sql, stmts.len())
                        } else {
                            Vec::new()
                        };
                        Ok((stmts, normalized, truncate_activity_sql(sql)))
                    },
                )
                .await;
            let (stmts, normalized, raw_sql) = match parsed {
                Ok(triple) => triple,
                Err(e) => {
                    let mut msg = Fields {
                        buf: &self.link.read_buf[body],
                    };
                    if let Ok(sql) = msg.text() {
                        let raw_sql = truncate_activity_sql(sql);
                        self.session.begin_wire_query_arc(&raw_sql);
                        self.link.tracker.parse_failed(sql, &e);
                    }
                    return Err(Stop::Sql(e));
                }
            };
            self.session.begin_wire_query_arc(&raw_sql);
            let queries = self.link.tracker.queries_normalized(normalized);
            (stmts, queries)
        };
        if stmts.is_empty() {
            stmts.push(Statement::Empty);
        }
        if let Some(portal) = &mut self.unnamed_portal {
            portal.drop_run();
        }
        // Several statements are one transaction.
        let several = stmts.len() > 1;
        for (i, stmt) in stmts.iter().enumerate() {
            if i > 0 {
                self.inline_burst_frames = self.inline_burst_frames.saturating_add(1);
                if self.inline_burst_frames >= INLINE_YIELD_FRAME_STRIDE {
                    self.maybe_yield_inline_slow().await;
                }
            }
            self.check_revoked()?;
            let query = queries.get(i);
            let running = self.link.tracker.begin(query, &self.session);
            let is_copy = is_copy(stmt);
            let is_upload = matches!(stmt, Statement::CopyFromStdin { .. });
            // Statements that came before it without a Sync still wait for theirs.
            let needs_transaction = self.session.needs_transaction(stmt);
            let commits = several
                || (is_upload || needs_transaction) && self.session.tx_status_byte() == b'I';
            if needs_transaction || several && !ends_or_needs_no_transaction(stmt) {
                self.session.begin_implicit()?;
            }
            let res = match is_copy {
                true => self.copy(stmt).await.map(Cow::from),
                false => self.run_simple(stmt, sql_fits_inline).await,
            };
            let tag = self.finish(running, query, stmt, res, |tag| Affected::from_tag(tag))?;
            self.end_statement(stmt)?;
            if commits && i + 1 == stmts.len() && self.session.in_implicit_transaction() {
                self.commit_implicit().await?;
            }
            self.link.write_tag(&tag);
        }
        Ok(())
    }

    fn end_statement(&mut self, stmt: &Statement) -> Result<(), Stop> {
        self.check_can_report()?;
        self.write_notices();
        self.listener.apply(&mut self.session);
        match stmt {
            Statement::Commit | Statement::Rollback { to_savepoint: None } => self.drop_portals(),
            Statement::Savepoint(name) => {
                self.savepoints.push((name.clone(), self.portal_count));
            }
            Statement::ReleaseSavepoint(name) => {
                if let Some(at) = self.savepoint(name) {
                    self.savepoints.truncate(at);
                }
            }
            Statement::Rollback {
                to_savepoint: Some(name),
            } => {
                if let Some(at) = self.savepoint(name) {
                    self.savepoints.truncate(at + 1);
                    self.drop_portals_since(self.savepoints[at].1);
                }
            }
            Statement::Deallocate(Some(name)) => self.forget_statement(name),
            Statement::Deallocate(None) => self.forget_all_statements(),
            Statement::DiscardAll => {
                self.forget_all_statements();
                self.drop_portals();
            }
            Statement::DiscardPlans => {
                self.discard_prepared_plans();
            }
            _ => {
                // Keep `self.prepared` pruned if a function / DO / CALL deallocated named statements.
                self.prune_removed_statements();
            }
        }
        Ok(())
    }

    /// Remove any named wire entry that `Session` no longer holds (e.g. after `DEALLOCATE` in `DO`/`CALL`).
    fn prune_removed_statements(&mut self) {
        let session = &self.session;
        let before = self.prepared.len();
        self.prepared
            .retain(|name, _| name.is_empty() || session.has_prepared_statement(name));
        if self.prepared.len() != before
            && self
                .last_stmt
                .as_ref()
                .is_some_and(|(n, _)| !n.is_empty() && !self.prepared.contains_key(n))
        {
            self.last_stmt = None;
        }
    }

    /// Clear cached plans on wire `PreparedStmt` entries (`DISCARD PLANS`).
    fn discard_prepared_plans(&mut self) {
        for ps in self.prepared.values() {
            ps.check_cache.clear();
        }
        self.last_stmt = None;
        let keys: Vec<String> = self.prepared.keys().cloned().collect();
        for key in keys {
            if let Some(old) = self.prepared.get(&key) {
                let source = Arc::clone(&old.source);
                let fresh = Arc::new(PreparedStmt {
                    source,
                    fast_plan: None,
                    cols: old.cols.clone(),
                    describe: None,
                    demotable_read: old.demotable_read,
                    check_cache: StatementCheckCache::new(),
                    was_heavy: AtomicBool::new(false),
                    consecutive_work_bails: AtomicU8::new(0),
                    skip_inline_runs: AtomicU8::new(0),
                    last_param_bucket: AtomicU8::new(0),
                });
                self.prepared.insert(key, fresh);
            }
        }
    }

    /// Ensure a SQL-level `PREPARE` statement is mirrored into `prepared` for inline wire
    /// `Bind`/`Describe`. Returns `Some(true)` if present, `Some(false)` if absent, or `None` if
    /// the inline guard triggered offload.
    fn ensure_wire_prepared_inline(
        session: &Session,
        prepared: &mut HashMap<String, Arc<PreparedStmt>>,
        name: &str,
    ) -> Option<bool> {
        if prepared.contains_key(name) {
            return Some(true);
        }
        if name.is_empty() {
            return Some(false);
        }
        let Some((stmt, param_types)) = session.prepared_statement_for_wire(name) else {
            return Some(false);
        };
        let param_oids = param_types
            .iter()
            .map(|t| t.as_ref().unwrap_or(&DataType::Text).pg_oid())
            .collect();
        let inline_eligible = Session::stmt_can_try_inline(&stmt);
        let source = Arc::new(Prepared {
            stmt,
            sql: Arc::from(format!("EXECUTE {name}")),
            tracked: None,
            param_oids,
            param_types,
            named: true,
            inline_eligible,
        });
        let guard = kvist_store::enter_inline_guard();
        let ps = PreparedStmt::new(session, source);
        let triggered = guard.offload_triggered();
        drop(guard);
        if triggered {
            return None;
        }
        prepared.insert(name.to_string(), Arc::new(ps));
        Some(true)
    }

    /// Position of the newest savepoint with this name.
    fn savepoint(&self, name: &str) -> Option<usize> {
        (self.savepoints.iter()).rposition(|(n, _)| n.eq_ignore_ascii_case(name))
    }

    /// Drop the portals that are newer than the first `count`.
    fn drop_portals_since(&mut self, count: u64) {
        self.portals.retain(|_, portal| portal.number <= count);
        if let Some(portal) = &mut self.unnamed_portal
            && portal.number > count
        {
            portal.drop_run();
        }
    }

    /// The unnamed statement stays, as in PostgreSQL: it is that of the driver.
    fn forget_all_statements(&mut self) {
        self.prepared.retain(|name, _| name.is_empty());
        self.last_stmt = None;
    }

    /// Pure session-local control statements that never enter `block_in_place` or scan storage.
    fn bypasses_admission(session: &Session, stmt: &Statement) -> bool {
        match stmt {
            Statement::Empty
            | Statement::Begin { .. }
            | Statement::Savepoint(_)
            | Statement::Set { .. }
            | Statement::Show { .. } => true,
            Statement::Commit if !session.commit_may_block() => true,
            Statement::Rollback { to_savepoint: None } if !session.has_unsaved_sequences() => true,
            Statement::ReleaseSavepoint(name)
            | Statement::Rollback {
                to_savepoint: Some(name),
            } => session.changes_since_savepoint(name) <= 1_000,
            _ => false,
        }
    }

    /// Run one statement of a simple query and write its rows as text.
    async fn run_simple(
        &mut self,
        stmt: &Statement,
        sql_fits_inline: bool,
    ) -> Result<Cow<'static, str>, Stop> {
        let bypass = Self::bypasses_admission(&self.session, stmt);
        let try_inline =
            !bypass && sql_fits_inline && self.inline_exec && self.session.can_try_inline(stmt);
        let mut permit = if bypass {
            None
        } else if try_inline {
            // Protected tracks active count inline; Standard skips admission unless it offloads.
            self.link.gate.try_fast_protected(&self.session)
        } else {
            admit_link!(self.link, &self.session)
        };
        if let Statement::Update(upd) = stmt
            && self.session.allows_fast_write()
            && let Some(plan) = {
                let inline = kvist_store::enter_inline_guard();
                let plan = compile_pk_update(&self.session, upd);
                let triggered = inline.offload_triggered();
                drop(inline);
                if triggered { None } else { plan }
            }
            && let Some(n) = plan
                .run(&mut self.session, None, &mut permit, durability_wait!(self))
                .await?
        {
            return Ok(format!("UPDATE {n}").into());
        }
        // If `PkUpdatePlan` released its standard permit during async row-lock wait and then
        // fell back to the general executor, re-admit before offloading.
        if !try_inline && permit.is_none() && !bypass {
            permit = admit_link!(self.link, &self.session);
        }
        let mut handoff = HandoffGuard::inactive();
        let inline_res = if try_inline {
            let pre_mark = self.session.inline_mark();
            let out_len = self.link.out.len();
            let inline = kvist_store::enter_inline_guard();
            let inline_start = inline.started_at();
            let res = if self.session.can_stream(stmt) {
                self.session
                    .execute_in_parts(stmt, &[], Vec::new(), |_| Ok(()))
            } else {
                self.session
                    .execute_typed(stmt, &[], Vec::new())
                    .map(|qr| (qr, None))
            };
            let triggered = inline.offload_triggered();
            drop(inline);
            if triggered && !res.as_ref().is_err_and(SqlError::is_needs_offload) {
                debug_assert!(
                    false,
                    "NeedsOffload was swallowed inside run_simple inline attempt"
                );
                self.link.out.truncate(out_len);
                verify_inline_handoff_session(&mut self.session, pre_mark, "run_simple_swallowed")?;
                handoff.arm(self.session.interrupt());
                None
            } else {
                match res {
                    Ok(pair) => {
                        self.inline_burst_frames = self
                            .inline_burst_frames
                            .saturating_add(INLINE_GENERAL_QUERY_FRAME_WEIGHT - 1);
                        if self.inline_burst_started.is_none() {
                            self.inline_burst_started = inline_start;
                        }
                        Some(pair)
                    }
                    Err(e) if e.is_needs_offload() => {
                        debug_assert_eq!(
                            self.link.out.len(),
                            out_len,
                            "run_simple wrote wire bytes before NeedsOffload"
                        );
                        verify_inline_handoff_session(&mut self.session, pre_mark, "run_simple")?;
                        handoff.arm(self.session.interrupt());
                        None
                    }
                    Err(e) => return Err(Stop::Sql(e)),
                }
            }
        } else {
            None
        };
        let (mut qr, rest) = match inline_res {
            Some(pair) => pair,
            None => {
                if permit.is_none() && !bypass {
                    permit = admit_link!(self.link, &self.session);
                }
                self.inline_burst_started = None;
                self.inline_burst_frames = 0;
                let prio = offload_priority(
                    &self.session,
                    self.session.stmt_is_verified_demotable_nonblocking(stmt),
                    false,
                );
                let out = match stmt {
                    stmt if self.session.can_stream(stmt) => {
                        let stmt_owned = stmt.clone();
                        run_offloaded_async_wal(
                            &mut self.session,
                            &mut permit,
                            durability_wait!(self),
                            prio,
                            move |s| s.execute_in_parts(&stmt_owned, &[], Vec::new(), |_| Ok(())),
                        )
                        .await?
                        .0
                    }
                    Statement::Commit => (
                        QueryResult::empty(
                            commit(&mut self.session, &mut permit, durability_wait!(self)).await?,
                        ),
                        None,
                    ),
                    Statement::Begin { .. }
                    | Statement::Savepoint(_)
                    | Statement::Set { .. }
                    | Statement::Show { .. } => {
                        let pre_mark = self.session.inline_mark();
                        let inline = kvist_store::enter_inline_guard();
                        let res = self.session.execute_typed(stmt, &[], Vec::new());
                        let triggered = inline.offload_triggered();
                        drop(inline);
                        if !triggered && !res.as_ref().is_err_and(SqlError::is_needs_offload) {
                            (res?, None)
                        } else {
                            verify_inline_handoff_session(
                                &mut self.session,
                                pre_mark,
                                "run_simple_ctrl",
                            )?;
                            let stmt_owned = stmt.clone();
                            let (qr, _) = run_offloaded_async_wal(
                                &mut self.session,
                                &mut permit,
                                durability_wait!(self),
                                OffloadPriority::Normal,
                                move |s| s.execute_typed(&stmt_owned, &[], Vec::new()),
                            )
                            .await?;
                            (qr, None)
                        }
                    }
                    Statement::Rollback { to_savepoint: None }
                        if !self.session.has_unsaved_sequences() =>
                    {
                        let pre_mark = self.session.inline_mark();
                        let inline = kvist_store::enter_inline_guard();
                        let res = self.session.execute_typed(stmt, &[], Vec::new());
                        let triggered = inline.offload_triggered();
                        drop(inline);
                        if !triggered && !res.as_ref().is_err_and(SqlError::is_needs_offload) {
                            (res?, None)
                        } else {
                            verify_inline_handoff_session(
                                &mut self.session,
                                pre_mark,
                                "run_simple_rollback",
                            )?;
                            let stmt_owned = stmt.clone();
                            let (qr, _) = run_offloaded_async_wal(
                                &mut self.session,
                                &mut permit,
                                durability_wait!(self),
                                OffloadPriority::Normal,
                                move |s| s.execute_typed(&stmt_owned, &[], Vec::new()),
                            )
                            .await?;
                            (qr, None)
                        }
                    }
                    Statement::ReleaseSavepoint(name)
                    | Statement::Rollback {
                        to_savepoint: Some(name),
                    } if self.session.changes_since_savepoint(name) <= 1_000 => {
                        let pre_mark = self.session.inline_mark();
                        let inline = kvist_store::enter_inline_guard();
                        let res = self.session.execute_typed(stmt, &[], Vec::new());
                        let triggered = inline.offload_triggered();
                        drop(inline);
                        if !triggered && !res.as_ref().is_err_and(SqlError::is_needs_offload) {
                            (res?, None)
                        } else {
                            verify_inline_handoff_session(
                                &mut self.session,
                                pre_mark,
                                "run_simple_savepoint",
                            )?;
                            let stmt_owned = stmt.clone();
                            let (qr, _) = run_offloaded_async_wal(
                                &mut self.session,
                                &mut permit,
                                durability_wait!(self),
                                OffloadPriority::Normal,
                                move |s| s.execute_typed(&stmt_owned, &[], Vec::new()),
                            )
                            .await?;
                            (qr, None)
                        }
                    }
                    _ => {
                        let stmt_owned = stmt.clone();
                        let (qr, _) = run_offloaded_async_wal(
                            &mut self.session,
                            &mut permit,
                            durability_wait!(self),
                            prio,
                            move |s| s.execute_typed(&stmt_owned, &[], Vec::new()),
                        )
                        .await?;
                        (qr, None)
                    }
                };
                handoff.disarm();
                out
            }
        };
        drop(permit);
        self.check_can_report()?;
        if returns_rows(stmt, &qr.columns) {
            check_columns(&qr.columns)?;
            self.session.name_types(stmt, &[], &mut qr.columns);
            write_row_description(&mut self.link.out, &qr.columns, &[0]);
        }
        let mut sent = qr.rows.len();
        let rows = qr.rows.into_iter();
        let zone = self.session.time_zone();
        let columns = &qr.columns;
        (self.link.write_rows(rows, columns, &[0], zone.clone())).await?;
        let Some((mut stream, running)) = rest else {
            return Ok(qr.command_tag.into());
        };
        while !stream.is_done() {
            let part = (self.link)
                .next_part(&mut self.session, Some(&running), &mut stream, sent)
                .await?;
            sent += part.len();
            (self
                .link
                .write_rows(part.into_iter(), columns, &[0], zone.clone()))
            .await?;
        }
        Ok(format!("SELECT {sent}").into())
    }

    fn named_prepared_count(&self) -> usize {
        self.prepared.len() - usize::from(self.prepared.contains_key(""))
    }

    fn forget_statement(&mut self, name: &str) {
        self.prepared.remove(name);
        if self
            .last_stmt
            .as_ref()
            .is_some_and(|(last, _)| last == name)
        {
            self.last_stmt = None;
        }
    }

    async fn parse_async(&mut self, body: Range<usize>) -> SqlResult<()> {
        // Peek the statement name once so neither inline nor offloaded parse clones `self.prepared`.
        // As in PostgreSQL, parsing the unnamed statement `""` forgets any previous unnamed
        // statement even if parsing, type resolution, or planning fails (inline or offloaded).
        let (name_exists, named_count) = {
            let mut peek = Fields {
                buf: &self.link.read_buf[body.clone()],
            };
            let name = peek.text()?;
            let is_empty = name.is_empty();
            let exists = !is_empty
                && (self.prepared.contains_key(name) || self.session.has_prepared_statement(name));
            let count = self
                .named_prepared_count()
                .max(self.session.prepared_statement_count());
            if is_empty {
                self.forget_statement("");
            }
            (exists, count)
        };
        let track = self.link.tracker.is_enabled();
        let parsed = if body.len() <= INLINE_MAX_SQL_BYTES {
            let inline = kvist_store::enter_inline_guard();
            let res = parse_frame_into_prepared(
                &mut self.session,
                &self.link.read_buf[body.clone()],
                name_exists,
                named_count,
                track,
            );
            let triggered = inline.offload_triggered();
            drop(inline);
            if !triggered && !res.as_ref().is_err_and(SqlError::is_needs_offload) {
                Some(res)
            } else {
                None
            }
        } else {
            None
        };
        let res = match parsed {
            Some(res) => res,
            None => {
                self.reset_inline_burst();
                let raw = self.link.read_buf[body.clone()].to_vec();
                let mut session = self.session.take();
                let (session, res) = OffloadPool::global()
                    .run_normal(move || {
                        let r = parse_frame_into_prepared(
                            &mut session,
                            &raw,
                            name_exists,
                            named_count,
                            track,
                        );
                        (session, r)
                    })
                    .await;
                self.session.put(session);
                res
            }
        };
        let (name, normalized, mut ps) = match res {
            Ok(v) => v,
            Err(e) => {
                let mut msg = Fields {
                    buf: &self.link.read_buf[body],
                };
                if let (Ok(_), Ok(sql)) = (msg.text(), msg.text()) {
                    self.link.tracker.parse_failed(sql, &e);
                }
                return Err(e);
            }
        };
        if let Some(norm) = normalized
            && let Some(tracked) = self.link.tracker.query_normalized(norm)
            && let Some(src) = Arc::get_mut(&mut ps.source)
        {
            src.tracked = Some(tracked);
        }
        if !name.is_empty() {
            let sql = {
                let mut msg = Fields {
                    buf: &self.link.read_buf[body],
                };
                let _ = msg.text();
                msg.text().unwrap_or_default().to_string()
            };
            self.session.register_wire_prepared(
                name.clone(),
                sql,
                ps.stmt.clone(),
                ps.param_types.clone(),
                &ps.cols,
            );
        }
        let ps = Arc::new(ps);
        self.prepared.insert(name.clone(), Arc::clone(&ps));
        self.last_stmt = Some((name, ps));
        write_parse_complete(&mut self.link.out);
        Ok(())
    }

    /// Synchronous fast-path Bind: borrows `last_stmt` and `unnamed_portal` in place with zero
    /// `Arc::clone`, zero `Portal` moves, and no monotonic clock read. Returns `None` if the
    /// frame exceeds `INLINE_MAX_PARAM_BYTES` or hits a blocking site (`NeedsOffload`), in which
    /// case the caller runs [`Self::bind_offloaded`].
    fn try_bind_inline(&mut self, body: Range<usize>) -> Option<SqlResult<()>> {
        if body.len() > INLINE_MAX_PARAM_BYTES {
            return None;
        }
        let mut msg = Fields {
            buf: &self.link.read_buf[body],
        };
        let portal_name = match msg.text() {
            Ok(s) => s,
            Err(e) => return Some(Err(e)),
        };
        let name = match msg.text() {
            Ok(s) => s,
            Err(e) => return Some(Err(e)),
        };
        if self.last_stmt.as_ref().is_none_or(|(last, _)| last != name) {
            if !self.prepared.contains_key(name) {
                match Self::ensure_wire_prepared_inline(&self.session, &mut self.prepared, name) {
                    Some(true) => {}
                    Some(false) => return Some(Err(undefined_statement(name))),
                    None => return None,
                }
            }
            let Some(ps) = self.prepared.get(name) else {
                return Some(Err(undefined_statement(name)));
            };
            self.last_stmt = Some((name.to_string(), Arc::clone(ps)));
        }
        let Some((_, ps)) = &mut self.last_stmt else {
            return Some(Err(undefined_statement(name)));
        };
        let portal_is_empty = portal_name.is_empty();
        if !portal_is_empty {
            if !self.portals.contains_key(portal_name) && self.portals.len() >= MAX_PORTALS_PER_CONN
            {
                let err = SqlError::Pg {
                    code: "53200",
                    message: "too many portals on this connection".into(),
                };
                self.link.tracker.bind_failed(ps.tracked.as_ref(), &err);
                return Some(Err(err));
            }
            if self.portals.contains_key(portal_name) {
                let err = SqlError::Pg {
                    code: "42P03",
                    message: format!("cursor \"{portal_name}\" already exists"),
                };
                self.link.tracker.bind_failed(ps.tracked.as_ref(), &err);
                return Some(Err(err));
            }
        }
        let inline = kvist_store::enter_inline_guard_no_clock();
        if !ps.is_current(&self.session) {
            let renewed = ps.renewed(&self.session, false);
            if inline.offload_triggered() {
                drop(inline);
                return None;
            }
            if let Some(new) = renewed {
                *ps = new;
                self.prepared.insert(name.to_string(), Arc::clone(ps));
            }
        }
        if portal_is_empty {
            let portal = self.unnamed_portal.get_or_insert_with(|| Portal::new(ps));
            let res = bind(&self.session, portal, ps, name, &mut msg);
            let triggered = inline.offload_triggered();
            drop(inline);
            if triggered || res.as_ref().is_err_and(SqlError::is_needs_offload) {
                return None;
            }
            if let Err(e) = res {
                self.link.tracker.bind_failed(ps.tracked.as_ref(), &e);
                return Some(Err(e));
            }
            self.portal_count += 1;
            portal.number = self.portal_count;
        } else {
            let mut portal = Portal::new(ps);
            let res = bind(&self.session, &mut portal, ps, name, &mut msg);
            let triggered = inline.offload_triggered();
            drop(inline);
            if triggered || res.as_ref().is_err_and(SqlError::is_needs_offload) {
                return None;
            }
            if let Err(e) = res {
                self.link.tracker.bind_failed(ps.tracked.as_ref(), &e);
                return Some(Err(e));
            }
            self.portal_count += 1;
            portal.number = self.portal_count;
            self.portals.insert(portal_name.to_string(), portal);
        }
        write_bind_complete(&mut self.link.out);
        Some(Ok(()))
    }

    /// Cold offload fallback for Bind frames exceeding `INLINE_MAX_PARAM_BYTES` or hitting a
    /// blocking site (e.g. cold catalog/schema page during renewal or custom type decode).
    #[cold]
    async fn bind_offloaded(&mut self, body: Range<usize>) -> SqlResult<()> {
        let (portal_is_empty, ps, reused_portal, name_cl) = {
            let (portal_name, name_owned) = {
                let mut msg = Fields {
                    buf: &self.link.read_buf[body.clone()],
                };
                (msg.text()?.to_string(), msg.text()?.to_string())
            };
            let portal_is_empty = portal_name.is_empty();
            let ps = if let Some((last, ps)) = &self.last_stmt
                && last == &name_owned
            {
                Arc::clone(ps)
            } else if let Some(ps) = self.prepared.get(&name_owned) {
                let ps = Arc::clone(ps);
                self.last_stmt = Some((name_owned.clone(), Arc::clone(&ps)));
                ps
            } else if self.session.has_prepared_statement(&name_owned) {
                self.reset_inline_burst();
                let session = self.session.take();
                let n = name_owned.clone();
                let (session, built) = OffloadPool::global()
                    .run_normal(move || {
                        let built =
                            session
                                .prepared_statement_for_wire(&n)
                                .map(|(stmt, param_types)| {
                                    let param_oids = param_types
                                        .iter()
                                        .map(|t| t.as_ref().unwrap_or(&DataType::Text).pg_oid())
                                        .collect();
                                    let inline_eligible = Session::stmt_can_try_inline(&stmt);
                                    let source = Arc::new(Prepared {
                                        stmt,
                                        sql: Arc::from(format!("EXECUTE {n}")),
                                        tracked: None,
                                        param_oids,
                                        param_types,
                                        named: true,
                                        inline_eligible,
                                    });
                                    Arc::new(PreparedStmt::new(&session, source))
                                });
                        (session, built)
                    })
                    .await;
                self.session.put(session);
                let ps = built.ok_or_else(|| undefined_statement(&name_owned))?;
                self.prepared.insert(name_owned.clone(), Arc::clone(&ps));
                self.last_stmt = Some((name_owned.clone(), Arc::clone(&ps)));
                ps
            } else {
                return Err(undefined_statement(&name_owned));
            };
            if !portal_is_empty {
                if !self.portals.contains_key(&portal_name)
                    && self.portals.len() >= MAX_PORTALS_PER_CONN
                {
                    let err = SqlError::Pg {
                        code: "53200",
                        message: "too many portals on this connection".into(),
                    };
                    self.link.tracker.bind_failed(ps.tracked.as_ref(), &err);
                    return Err(err);
                }
                if self.portals.contains_key(&portal_name) {
                    let err = SqlError::Pg {
                        code: "42P03",
                        message: format!("cursor \"{portal_name}\" already exists"),
                    };
                    self.link.tracker.bind_failed(ps.tracked.as_ref(), &err);
                    return Err(err);
                }
            }
            let existing_portal = if portal_is_empty {
                self.unnamed_portal.take()
            } else {
                None
            };
            (portal_is_empty, ps, existing_portal, name_owned)
        };
        self.reset_inline_burst();
        let frame = self.link.read_buf[body.clone()].to_vec();
        let session = self.session.take();
        let ps_cl = Arc::clone(&ps);
        let (session, (active_ps, mut portal, res)) = OffloadPool::global()
            .run_normal(move || {
                let out = bind_frame_into_portal(&session, &frame, ps_cl, reused_portal, &name_cl);
                (session, out)
            })
            .await;
        self.session.put(session);
        if !Arc::ptr_eq(&active_ps, &ps) {
            let mut msg = Fields {
                buf: &self.link.read_buf[body.clone()],
            };
            let _ = msg.text()?;
            let owned = msg.text()?.to_string();
            self.prepared.insert(owned.clone(), Arc::clone(&active_ps));
            self.last_stmt = Some((owned, Arc::clone(&active_ps)));
        }
        if let Err(e) = res {
            self.link
                .tracker
                .bind_failed(active_ps.tracked.as_ref(), &e);
            if portal_is_empty {
                self.unnamed_portal = Some(portal);
            }
            return Err(e);
        }
        self.portal_count += 1;
        portal.number = self.portal_count;
        if portal_is_empty {
            self.unnamed_portal = Some(portal);
        } else {
            let mut msg = Fields {
                buf: &self.link.read_buf[body],
            };
            let portal_name = msg.text()?.to_string();
            self.portals.insert(portal_name, portal);
        }
        write_bind_complete(&mut self.link.out);
        Ok(())
    }

    #[cfg(test)]
    async fn bind_async(&mut self, body: Range<usize>) -> SqlResult<()> {
        match self.try_bind_inline(body.clone()) {
            Some(res) => res,
            None => self.bind_offloaded(body).await,
        }
    }

    async fn describe_async(&mut self, body: Range<usize>) -> SqlResult<()> {
        let (kind, name_len) = {
            let mut msg = Fields {
                buf: &self.link.read_buf[body.clone()],
            };
            let kind = msg.bytes(1)?[0];
            let name = msg.text()?;
            let name_len = name.len();
            msg.end()?;
            (kind, name_len)
        };
        let name_range = (body.start + 1)..(body.start + 1 + name_len);
        if kind == b'S' {
            let name_owned = std::str::from_utf8(&self.link.read_buf[name_range.clone()])
                .expect("validated UTF-8 describe name")
                .to_string();
            if !self.prepared.contains_key(&name_owned)
                && self.session.has_prepared_statement(&name_owned)
                && Self::ensure_wire_prepared_inline(&self.session, &mut self.prepared, &name_owned)
                    .is_none()
            {
                self.reset_inline_burst();
                let session = self.session.take();
                let (session, built) = OffloadPool::global()
                    .run_normal(move || {
                        let built = session.prepared_statement_for_wire(&name_owned).map(
                            |(stmt, param_types)| {
                                let param_oids = param_types
                                    .iter()
                                    .map(|t| t.as_ref().unwrap_or(&DataType::Text).pg_oid())
                                    .collect();
                                let inline_eligible = Session::stmt_can_try_inline(&stmt);
                                let source = Arc::new(Prepared {
                                    stmt,
                                    sql: Arc::from(format!("EXECUTE {name_owned}")),
                                    tracked: None,
                                    param_oids,
                                    param_types,
                                    named: true,
                                    inline_eligible,
                                });
                                Arc::new(PreparedStmt::new(&session, source))
                            },
                        );
                        (session, built)
                    })
                    .await;
                self.session.put(session);
                if let Some(ps) = built {
                    let key = std::str::from_utf8(&self.link.read_buf[name_range.clone()])
                        .expect("validated UTF-8 describe name")
                        .to_string();
                    self.prepared.insert(key, ps);
                }
            }
        }
        let out_len = self.link.out.len();
        let inline_res = {
            let name = std::str::from_utf8(&self.link.read_buf[name_range.clone()])
                .expect("validated UTF-8 describe name");
            let (ps, formats): (&Arc<PreparedStmt>, &[i16]) = match kind {
                b'S' => {
                    let ps = if let Some((last, ps)) = &self.last_stmt
                        && last == name
                    {
                        ps
                    } else {
                        self.prepared
                            .get(name)
                            .ok_or_else(|| undefined_statement(name))?
                    };
                    (ps, &[])
                }
                b'P' => {
                    let portal = match name {
                        "" => self.unnamed_portal.as_ref(),
                        _ => self.portals.get(name),
                    };
                    let portal = portal
                        .filter(|p| !matches!(p.run, Run::Dropped))
                        .ok_or_else(|| undefined_portal(name))?;
                    (&portal.ps, portal.result_formats.as_slice())
                }
                other => {
                    return Err(protocol_violation(format!(
                        "invalid DESCRIBE message subtype {other}"
                    )));
                }
            };
            let inline = kvist_store::enter_inline_guard();
            let res =
                describe_with_session(&mut self.session, kind, ps, formats, &mut self.link.out);
            let triggered = inline.offload_triggered();
            drop(inline);
            if !triggered && !res.as_ref().is_err_and(SqlError::is_needs_offload) {
                Ok(res?)
            } else {
                self.link.out.truncate(out_len);
                Err((Arc::clone(ps), formats.to_vec()))
            }
        };
        let outcome = match inline_res {
            Ok(outcome) => outcome,
            Err((ps, formats)) => {
                self.reset_inline_burst();
                let mut session = self.session.take();
                let (session, res) = OffloadPool::global()
                    .run_normal(move || {
                        let mut buf = BytesMut::new();
                        let r = describe_with_session(&mut session, kind, &ps, &formats, &mut buf)
                            .map(|o| (o, buf));
                        (session, r)
                    })
                    .await;
                self.session.put(session);
                let (outcome, buf) = res?;
                self.link.out.extend_from_slice(&buf);
                outcome
            }
        };
        match outcome {
            DescribeOutcome::Statement(Some(new_ps)) => {
                let name = std::str::from_utf8(&self.link.read_buf[name_range])
                    .expect("validated UTF-8 describe name")
                    .to_string();
                self.prepared.insert(name, new_ps);
                self.last_stmt = None;
            }
            DescribeOutcome::Statement(None) => {}
            DescribeOutcome::Portal(told) => {
                let name = std::str::from_utf8(&self.link.read_buf[name_range])
                    .expect("validated UTF-8 describe name");
                let portal = match name {
                    "" => self.unnamed_portal.as_mut(),
                    _ => self.portals.get_mut(name),
                };
                if let Some(portal) = portal {
                    portal.told = told;
                }
            }
        }
        Ok(())
    }

    fn close(&mut self, body: Range<usize>) -> SqlResult<()> {
        let mut msg = Fields {
            buf: &self.link.read_buf[body.clone()],
        };
        match msg.close_target()? {
            (true, name) => {
                let name = name.to_string();
                self.forget_statement(&name);
                if !name.is_empty() {
                    self.session.unregister_prepared(&name);
                }
            }
            (false, "") => self.unnamed_portal = None,
            (false, name) => {
                self.portals.remove(name);
            }
        }
        write_close_complete(&mut self.link.out);
        Ok(())
    }

    async fn execute(&mut self, body: Range<usize>) -> Result<(), Stop> {
        let mut msg = Fields {
            buf: &self.link.read_buf[body.clone()],
        };
        let name = msg.text()?;
        let max_rows = usize::try_from(msg.i32()?).unwrap_or(0);
        msg.end()?;
        let portal = match name {
            "" => self.unnamed_portal.as_mut(),
            _ => self.portals.get_mut(name),
        };
        let portal = (portal.filter(|p| !matches!(p.run, Run::Dropped)))
            .ok_or_else(|| undefined_portal(name))?;
        let ps = Arc::clone(&portal.ps);
        match &portal.run {
            Run::New => {}
            Run::Rows { is_large, rest, .. } => {
                self.session.check_not_aborted()?;
                self.session.begin_wire_query_arc(&ps.sql);
                let running = match rest {
                    Some(_) => Some(self.session.wait_for_client()?),
                    None => None,
                };
                let (is_large, started) = (*is_large, Instant::now());
                let res = portal
                    .write_rows(
                        &mut self.link,
                        &mut self.session,
                        running.as_ref(),
                        max_rows,
                    )
                    .await;
                let done = match &res {
                    Ok(sent) => Some(Ok(*sent)),
                    Err(Stop::Sql(e)) => Some(Err(e)),
                    Err(_) => None,
                };
                if let Some(done) = done.filter(|_| is_large) {
                    let took = started.elapsed();
                    (self.link.tracker).fetched(ps.tracked.as_ref(), took, done);
                }
                return res.map(drop);
            }
            Run::Done(_) | Run::Dropped => {
                self.session.check_not_aborted()?;
                let Run::Done(Some(tag)) = portal.run else {
                    return Err(Stop::Sql(SqlError::Pg {
                        code: "55000",
                        message: format!("portal \"{name}\" cannot be run"),
                    }));
                };
                self.link.write_tag(tag);
                return Ok(());
            }
        }
        // Everything up to the next Sync is one transaction. If that is only this statement, it
        // commits on its own, and runs again by itself after a lost race (40001).
        let shares_transaction = match &ps.stmt {
            stmt if ends_or_needs_no_transaction(stmt) || runs_outside_transactions(stmt) => false,
            // The client may wait for `CopyInResponse` before it sends anything else.
            Statement::CopyFromStdin { .. } => true,
            _ if self.session.tx_status_byte() != b'I' => true,
            stmt if self.session.needs_transaction(stmt) => true,
            _ => !self.link.sync_follows().await?,
        };
        self.check_revoked()?;
        // Fetching more rows of a portal, as above, is not another call of its query.
        let running = self.link.tracker.begin(ps.tracked.as_ref(), &self.session);
        self.session.begin_wire_query_arc(&ps.sql);
        let res = self
            .run_portal(body, &ps, max_rows, shares_transaction)
            .await;
        self.finish(running, ps.tracked.as_ref(), &ps.stmt, res, |done| *done)
            .map(drop)
    }

    /// Run a portal for the first time.
    async fn run_portal(
        &mut self,
        body: Range<usize>,
        ps: &Arc<PreparedStmt>,
        max_rows: usize,
        shares_transaction: bool,
    ) -> Result<Affected, Stop> {
        let mut msg = Fields {
            buf: &self.link.read_buf[body.clone()],
        };
        let portal = match msg.text()? {
            "" => self.unnamed_portal.as_mut(),
            name => self.portals.get_mut(name),
        };
        let portal = portal.ok_or_else(|| undefined_portal(""))?;
        if shares_transaction {
            self.session.begin_implicit()?;
        }
        if is_copy(&ps.stmt) {
            portal.run = Run::Done(None);
            portal.clear_params();
            let tag = self.copy(&ps.stmt).await?;
            self.link.write_tag(&tag);
            return Ok(Affected::from_tag(&tag));
        }
        let bypass = Self::bypasses_admission(&self.session, &ps.stmt);
        let fast_select = matches!(
            ps.fast_plan,
            Some(FastPlan::PkSelect(_) | FastPlan::MultiSelect(_))
        );
        // Fast-path selects skip `inline_param_bucket()` and `should_try_inline()` up front so
        // `FastPlan::PkSelect` pays zero extra atomic/size overhead on the hot path.
        let mut param_bucket = None;
        let mut general_inline = false;
        let try_inline = if bypass || !self.inline_exec || !self.session.allows_inline_now() {
            false
        } else if fast_select {
            true
        } else {
            param_bucket = portal.inline_param_bucket();
            general_inline = param_bucket.is_some_and(|b| ps.should_try_inline(b));
            general_inline
        };
        let (mut permit, portal) = if bypass {
            (None, portal)
        } else if try_inline {
            // Protected tracks active count inline; Standard skips admission unless it offloads.
            (self.link.gate.try_fast_protected(&self.session), portal)
        } else {
            admit_portal!(self, portal, body.clone())
        };
        let mut handoff = HandoffGuard::inactive();
        let mut fast_bailed_offload = false;
        if let Some(plan) = &ps.fast_plan
            && max_rows == 0
            && portal.told.is_none()
            && portal
                .result_formats
                .iter()
                .all(|&f| check_format(f).is_ok())
        {
            let pre_mark = self.session.inline_mark();
            let fast_durability = if fast_select {
                None
            } else {
                durability_wait!(self)
            };
            match plan
                .run(
                    &mut self.session,
                    portal,
                    &mut self.link.out,
                    &mut permit,
                    fast_durability,
                )
                .await?
            {
                FastRunOutcome::Done(done) => {
                    #[cfg(test)]
                    match plan {
                        FastPlan::PkSelect(_) => self.fast_pk_select_hits += 1,
                        FastPlan::PkUpdate(_) => self.fast_pk_update_hits += 1,
                        _ => {}
                    }
                    drop(permit);
                    portal.run = Run::Done(
                        matches!(plan, FastPlan::PkSelect(_) | FastPlan::MultiSelect(_))
                            .then_some("SELECT 0"),
                    );
                    portal.clear_params();
                    self.check_can_report()?;
                    return Ok(done);
                }
                FastRunOutcome::Fallback => {
                    #[cfg(test)]
                    {
                        self.fast_fallback_hits += 1;
                    }
                    if fast_select
                        && self.inline_exec
                        && !bypass
                        && self.session.allows_inline_now()
                    {
                        param_bucket = portal.inline_param_bucket();
                        general_inline = param_bucket.is_some_and(|b| ps.should_try_inline(b));
                    }
                }
                FastRunOutcome::Offload(reason) => {
                    // Cold page or oversized row: skip a redundant second inline attempt on the
                    // general path that would hit the same page/row.
                    verify_inline_handoff_session(&mut self.session, pre_mark, "fast_plan")?;
                    fast_bailed_offload = true;
                    if matches!(plan, FastPlan::MultiSelect(_)) {
                        handoff.arm(self.session.interrupt());
                    }
                    if let Some(b) = param_bucket.or_else(|| portal.inline_param_bucket()) {
                        ps.record_inline_bail(reason, b);
                    }
                }
            }
        }
        // If `FastPlan::PkUpdate` released its standard permit during async row-lock wait and
        // fell back to the general executor, re-admit before offloading.
        let mut portal = if !try_inline && permit.is_none() && !bypass {
            let (p, portal) = admit_portal!(self, portal, body.clone());
            permit = p;
            portal
        } else {
            portal
        };
        let mut rest = None;
        let inline_qr = if try_inline && general_inline && !fast_bailed_offload {
            let pre_mark = self.session.inline_mark();
            let told = portal.told.as_deref().unwrap_or(&ps.cols);
            let params = portal.params();
            let out_len = self.link.out.len();
            let inline = kvist_store::enter_inline_guard();
            let inline_start = inline.started_at();
            let res = if self.session.can_stream(&ps.stmt) {
                let check = |s: &Session| match told {
                    [] => Ok(()),
                    told => ps.check_columns(s, told),
                };
                self.session.execute_in_parts_cached(
                    &ps.stmt,
                    &params,
                    &ps.param_types,
                    &ps.check_cache,
                    check,
                )
            } else if told.is_empty() {
                self.session
                    .execute_typed_cached(&ps.stmt, &params, &ps.param_types, &ps.check_cache)
                    .map(|qr| (qr, None))
            } else {
                let check = |s: &Session| ps.check_columns(s, told);
                self.session
                    .execute_checked_cached(
                        &ps.stmt,
                        &params,
                        &ps.param_types,
                        &ps.check_cache,
                        check,
                    )
                    .map(|qr| (qr, None))
            };
            let triggered = inline.offload_triggered();
            let reason = inline.bail_reason();
            drop(inline);
            if triggered && !res.as_ref().is_err_and(SqlError::is_needs_offload) {
                debug_assert!(
                    false,
                    "NeedsOffload was swallowed inside run_portal inline attempt"
                );
                self.link.out.truncate(out_len);
                verify_inline_handoff_session(&mut self.session, pre_mark, "run_portal_swallowed")?;
                if let Some(b) = param_bucket {
                    ps.record_inline_bail(reason, b);
                }
                handoff.arm(self.session.interrupt());
                None
            } else {
                match res {
                    Ok((qr, r)) => {
                        ps.record_inline_ok();
                        self.inline_burst_frames = self
                            .inline_burst_frames
                            .saturating_add(INLINE_GENERAL_QUERY_FRAME_WEIGHT - 1);
                        if self.inline_burst_started.is_none() {
                            self.inline_burst_started = inline_start;
                        }
                        rest = r;
                        Some(qr)
                    }
                    Err(e) if e.is_needs_offload() => {
                        debug_assert_eq!(
                            self.link.out.len(),
                            out_len,
                            "run_portal wrote wire bytes before NeedsOffload"
                        );
                        verify_inline_handoff_session(&mut self.session, pre_mark, "run_portal")?;
                        if let Some(b) = param_bucket {
                            ps.record_inline_bail(reason, b);
                        }
                        handoff.arm(self.session.interrupt());
                        None
                    }
                    Err(e) => return Err(Stop::Sql(e)),
                }
            }
        } else {
            None
        };
        let qr = match inline_qr {
            Some(qr) => qr,
            None => {
                if permit.is_none() && !bypass {
                    let (p, p_ref) = admit_portal!(self, portal, body);
                    permit = p;
                    portal = p_ref;
                }
                self.inline_burst_started = None;
                self.inline_burst_frames = 0;
                let verified_demotable = ps.demotable_read
                    && ps.is_current(&self.session)
                    && !self.session.has_staged_ddl()
                    && !self.session.is_as_of_pinned();
                let prio = offload_priority(
                    &self.session,
                    verified_demotable,
                    ps.was_heavy.load(Ordering::Relaxed),
                );
                let told = portal.told.as_deref().unwrap_or(&ps.cols);
                let formats = &portal.result_formats;
                let (qr, demoted) = if !shares_transaction
                    && formats.iter().any(|&f| f != 0)
                    && returns_written_rows(&ps.stmt)
                {
                    let ps_owned = Arc::clone(ps);
                    let params = portal.params().into_owned();
                    let formats_owned = formats.clone();
                    let told_owned = told.to_vec();
                    run_offloaded_async_wal(
                        &mut self.session,
                        &mut permit,
                        durability_wait!(self),
                        OffloadPriority::Normal,
                        move |s| {
                            run_encodable_write(s, &ps_owned, &params, &formats_owned, &told_owned)
                        },
                    )
                    .await?
                } else if self.session.can_stream(&ps.stmt) {
                    let ps_owned = Arc::clone(ps);
                    let params = portal.params().into_owned();
                    let told_owned = told.to_vec();
                    let ((qr, r), demoted) = run_offloaded_async_wal(
                        &mut self.session,
                        &mut permit,
                        durability_wait!(self),
                        prio,
                        move |s| {
                            let check = |s: &Session| match told_owned.as_slice() {
                                [] => Ok(()),
                                t => ps_owned.check_columns(s, t),
                            };
                            s.execute_in_parts_cached(
                                &ps_owned.stmt,
                                &params,
                                &ps_owned.param_types,
                                &ps_owned.check_cache,
                                check,
                            )
                        },
                    )
                    .await?;
                    rest = r;
                    (qr, demoted)
                } else if told.is_empty() {
                    match &ps.stmt {
                        Statement::Commit => (
                            QueryResult::empty(
                                commit(&mut self.session, &mut permit, durability_wait!(self))
                                    .await?,
                            ),
                            false,
                        ),
                        Statement::Begin { .. }
                        | Statement::Savepoint(_)
                        | Statement::Set { .. }
                        | Statement::Show { .. } => {
                            let pre_mark = self.session.inline_mark();
                            let params = portal.params();
                            let inline = kvist_store::enter_inline_guard();
                            let res = self.session.execute_typed_cached(
                                &ps.stmt,
                                &params,
                                &ps.param_types,
                                &ps.check_cache,
                            );
                            let triggered = inline.offload_triggered();
                            drop(inline);
                            if !triggered && !res.as_ref().is_err_and(SqlError::is_needs_offload) {
                                (res?, false)
                            } else {
                                verify_inline_handoff_session(
                                    &mut self.session,
                                    pre_mark,
                                    "run_portal_ctrl",
                                )?;
                                let ps_owned = Arc::clone(ps);
                                let params = params.into_owned();
                                run_offloaded_async_wal(
                                    &mut self.session,
                                    &mut permit,
                                    durability_wait!(self),
                                    OffloadPriority::Normal,
                                    move |s| {
                                        s.execute_typed_cached(
                                            &ps_owned.stmt,
                                            &params,
                                            &ps_owned.param_types,
                                            &ps_owned.check_cache,
                                        )
                                    },
                                )
                                .await?
                            }
                        }
                        Statement::Rollback { to_savepoint: None }
                            if !self.session.has_unsaved_sequences() =>
                        {
                            let pre_mark = self.session.inline_mark();
                            let params = portal.params();
                            let inline = kvist_store::enter_inline_guard();
                            let res = self.session.execute_typed_cached(
                                &ps.stmt,
                                &params,
                                &ps.param_types,
                                &ps.check_cache,
                            );
                            let triggered = inline.offload_triggered();
                            drop(inline);
                            if !triggered && !res.as_ref().is_err_and(SqlError::is_needs_offload) {
                                (res?, false)
                            } else {
                                verify_inline_handoff_session(
                                    &mut self.session,
                                    pre_mark,
                                    "run_portal_rollback",
                                )?;
                                let ps_owned = Arc::clone(ps);
                                let params = params.into_owned();
                                run_offloaded_async_wal(
                                    &mut self.session,
                                    &mut permit,
                                    durability_wait!(self),
                                    OffloadPriority::Normal,
                                    move |s| {
                                        s.execute_typed_cached(
                                            &ps_owned.stmt,
                                            &params,
                                            &ps_owned.param_types,
                                            &ps_owned.check_cache,
                                        )
                                    },
                                )
                                .await?
                            }
                        }
                        Statement::ReleaseSavepoint(name)
                        | Statement::Rollback {
                            to_savepoint: Some(name),
                        } if self.session.changes_since_savepoint(name) <= 1_000 => {
                            let pre_mark = self.session.inline_mark();
                            let params = portal.params();
                            let inline = kvist_store::enter_inline_guard();
                            let res = self.session.execute_typed_cached(
                                &ps.stmt,
                                &params,
                                &ps.param_types,
                                &ps.check_cache,
                            );
                            let triggered = inline.offload_triggered();
                            drop(inline);
                            if !triggered && !res.as_ref().is_err_and(SqlError::is_needs_offload) {
                                (res?, false)
                            } else {
                                verify_inline_handoff_session(
                                    &mut self.session,
                                    pre_mark,
                                    "run_portal_savepoint",
                                )?;
                                let ps_owned = Arc::clone(ps);
                                let params = params.into_owned();
                                run_offloaded_async_wal(
                                    &mut self.session,
                                    &mut permit,
                                    durability_wait!(self),
                                    OffloadPriority::Normal,
                                    move |s| {
                                        s.execute_typed_cached(
                                            &ps_owned.stmt,
                                            &params,
                                            &ps_owned.param_types,
                                            &ps_owned.check_cache,
                                        )
                                    },
                                )
                                .await?
                            }
                        }
                        _ => {
                            let ps_owned = Arc::clone(ps);
                            let params = portal.params().into_owned();
                            run_offloaded_async_wal(
                                &mut self.session,
                                &mut permit,
                                durability_wait!(self),
                                prio,
                                move |s| {
                                    s.execute_typed_cached(
                                        &ps_owned.stmt,
                                        &params,
                                        &ps_owned.param_types,
                                        &ps_owned.check_cache,
                                    )
                                },
                            )
                            .await?
                        }
                    }
                } else {
                    let ps_owned = Arc::clone(ps);
                    let params = portal.params().into_owned();
                    let told_owned = told.to_vec();
                    run_offloaded_async_wal(
                        &mut self.session,
                        &mut permit,
                        durability_wait!(self),
                        prio,
                        move |s| {
                            let check = |s: &Session| ps_owned.check_columns(s, &told_owned);
                            s.execute_checked_cached(
                                &ps_owned.stmt,
                                &params,
                                &ps_owned.param_types,
                                &ps_owned.check_cache,
                                check,
                            )
                        },
                    )
                    .await?
                };
                handoff.disarm();
                match prio {
                    OffloadPriority::Demotable if demoted => {
                        ps.was_heavy.store(true, Ordering::Relaxed);
                    }
                    OffloadPriority::Low if !demoted => {
                        ps.was_heavy.store(false, Ordering::Relaxed);
                    }
                    _ => {}
                }
                qr
            }
        };
        let told = portal.told.as_deref().unwrap_or(&ps.cols);
        let formats = &portal.result_formats;
        drop(permit);
        for notice in self.session.take_notices() {
            write_notice(&mut self.link.out, &notice);
        }
        self.listener.apply(&mut self.session);
        let tag = qr.command_tag;
        let done = Affected::from_tag(&tag);
        if !returns_rows(&ps.stmt, &qr.columns) {
            portal.run = Run::Done(tag.is_empty().then_some(""));
            portal.clear_params();
            self.end_statement(&ps.stmt)?;
            self.link.write_tag(&tag);
            return Ok(done);
        }
        check_columns(&qr.columns)?;
        for &format in &portal.result_formats {
            check_format(format)?;
        }
        let cols = encoded_columns(&self.session, ps, told, qr.columns, formats);
        let (stream, running) = rest.unzip();
        let is_large = stream.is_some();
        portal.run = Run::Rows {
            cols,
            rows: qr.rows.into_iter(),
            rest: stream.map(Box::new),
            is_large,
            tag,
        };
        portal.clear_params();
        let sent = portal
            .write_rows(
                &mut self.link,
                &mut self.session,
                running.as_ref(),
                max_rows,
            )
            .await?;
        self.check_can_report()?;
        // Nobody knows how many more there are.
        Ok(match is_large {
            true => Affected::returned(sent),
            false => done,
        })
    }

    /// `COPY`. Returns the tag.
    async fn copy(&mut self, stmt: &Statement) -> Result<String, Stop> {
        match stmt {
            Statement::CopyToStdout { .. } => self.copy_out(stmt).await,
            _ => self.copy_in(stmt).await,
        }
    }

    /// `COPY ... TO STDOUT`. Rows are read and sent in parts.
    async fn copy_out(&mut self, stmt: &Statement) -> Result<String, Stop> {
        let permit = admit_link!(self.link, &self.session);
        let session = &mut self.session;
        let mut copy = run_sync(|| session.begin_copy_out(stmt))?;
        drop(permit);
        check_columns(&copy.columns)?;
        // It can be cancelled until the last row is sent.
        let running = self.session.wait_for_client()?;
        self.check_revoked()?;
        write_copy_out_response(&mut self.link.out, copy.columns.len());
        let mut line = Vec::new();
        if copy.format.header != CopyHeader::None {
            let names = (copy.columns.iter()).map(|c| Some(Cow::Borrowed(c.name.as_bytes())));
            write_record(&mut line, &copy.format, names, |_| false);
            write_copy_data(&mut self.link.out, &line);
        }
        let forced: Vec<bool> = (copy.columns.iter())
            .map(|c| (copy.format.csv.as_ref()).is_some_and(|f| f.force_quote.includes(&c.name)))
            .collect();
        let mut sent = 0;
        while let Some(rows) = {
            let _permit = admit_link!(self.link, &self.session);
            let session = &self.session;
            run_sync(|| session.copy_out_rows(&mut copy))?
        } {
            for row in rows {
                let fields = (row.iter().zip(&copy.columns)).map(|(v, c)| match v {
                    Value::Null => None,
                    Value::Text(s) => Some(Cow::Borrowed(s.as_bytes())),
                    v => Some(Cow::Owned(v.to_column_text(&c.data_type).into_bytes())),
                });
                line.clear();
                {
                    let _zone_guard = self.session.use_time_zone();
                    write_record(&mut line, &copy.format, fields, |i| forced[i]);
                }
                write_copy_data(&mut self.link.out, &line);
                sent += 1;
                if self.link.out.len() > MAX_BUFFERED_ANSWERS {
                    self.link.flush_chunk().await?;
                    running.check()?;
                }
            }
            running.check()?;
            self.check_revoked()?;
        }
        write_copy_done(&mut self.link.out);
        Ok(format!("COPY {sent}"))
    }

    /// `COPY ... FROM STDIN`. The rows are written in parts, to keep little of a large upload in
    /// memory, so someone has to commit afterwards.
    async fn copy_in(&mut self, stmt: &Statement) -> Result<String, Stop> {
        let mut copy = self.session.begin_copy_in(stmt)?;
        // Kept to the end, so that no cancel gets lost between two parts.
        let upload = self.session.wait_for_client()?;
        self.session.begin_implicit()?;
        write_copy_in_response(&mut self.link.out, copy.column_count());
        self.link.flush().await?;

        let mut look = tokio::time::interval(COPY_CHECK_EVERY);
        let max_bytes = max_copy_bytes();
        let (mut received, mut copied, mut at_end) = (0, 0, false);
        while !at_end {
            let (kind, body) = tokio::select! {
                biased;
                _ = look.tick() => {
                    upload.check()?;
                    continue;
                }
                frame = self.link.read_frame() => frame?,
            };
            self.check_revoked()?;
            match kind {
                b'd' => {
                    received += body.len();
                    if received > max_bytes {
                        return Err(Stop::Sql(SqlError::Pg {
                            code: "54000",
                            message: format!(
                                "COPY from stdin payload exceeds maximum size of {max_bytes} \
                                 bytes (set KVIST_MAX_COPY_BYTES to raise)"
                            ),
                        }));
                    }
                    copy.push(&self.link.read_buf[body]);
                }
                b'c' => {
                    copy.finish();
                    at_end = true;
                }
                b'f' => {
                    let mut msg = Fields {
                        buf: &self.link.read_buf[body],
                    };
                    return Err(Stop::Sql(SqlError::Pg {
                        code: "57014",
                        message: format!("{COPY_FAILED}: {}", msg.text()?),
                    }));
                }
                // Extended protocol clients send Sync right after Execute.
                b'S' | b'H' => continue,
                other => {
                    self.fail(&protocol_violation(format!(
                        "unexpected message type 0x{other:02X} during COPY from stdin"
                    )));
                    let message = "terminating connection because protocol synchronization was \
                                   lost";
                    return Err(Stop::Fatal("08P01", message.into()));
                }
            }
            if at_end || copy.ready_bytes().is_none_or(|n| n >= COPY_CHUNK_BYTES) {
                let _permit = admit_link!(self.link, &self.session);
                let session = &mut self.session;
                copied += run_sync(|| session.copy_rows(&mut copy))?;
            }
        }
        upload.check()?;
        self.check_revoked()?;
        Ok(format!("COPY {copied}"))
    }
}

/// How often a `COPY` that waits for its client looks if it was cancelled.
const COPY_CHECK_EVERY: Duration = Duration::from_millis(100);

async fn read_startup(
    mut stream: WireStream,
    tls: Option<TlsAcceptor>,
) -> std::io::Result<Option<(WireStream, StartupParams)>> {
    for _ in 0..4 {
        let mut len_buf = [0u8; 4];
        match stream.read_exact(&mut len_buf).await {
            Ok(_) => {}
            Err(e) if e.kind() == std::io::ErrorKind::UnexpectedEof => return Ok(None),
            Err(e) => return Err(e),
        }
        let total_len = u32::from_be_bytes(len_buf) as usize;
        if !(8..=16 * 1024).contains(&total_len) {
            return Ok(None);
        }
        let mut body = vec![0u8; total_len - 4];
        stream.read_exact(&mut body).await?;
        let code = u32::from_be_bytes([body[0], body[1], body[2], body[3]]);

        match code {
            SSL_REQUEST_CODE => {
                if let Some(acceptor) = &tls {
                    match stream {
                        WireStream::Plain(mut raw_tcp) => {
                            raw_tcp.write_all(b"S").await?;
                            let tls_stream = acceptor.accept(raw_tcp).await?;
                            stream = WireStream::Tls(Box::new(tls_stream));
                            continue;
                        }
                        WireStream::Tls(_) | WireStream::Local(_) => return Ok(None),
                    }
                } else {
                    stream.write_all(b"N").await?;
                    continue;
                }
            }
            GSS_REQUEST_CODE => {
                stream.write_all(b"N").await?;
                continue;
            }
            CANCEL_REQUEST_CODE => {
                let int = |at: usize| {
                    let b = body.get(at..at + 4)?;
                    Some(i32::from_be_bytes(b.try_into().ok()?))
                };
                // PostgreSQL never tells the client whether the key was right either.
                if let (Some(pid), Some(secret)) = (int(4), int(8))
                    && let Some(i) = CANCEL_KEYS.lock().unwrap().get(&(pid, secret))
                {
                    i.cancel();
                }
                return Ok(None);
            }
            _ if !is_supported_protocol(code) => {
                return refuse(stream, "0A000", &unsupported_protocol(code)).await;
            }
            _ if body.last() != Some(&0) => {
                let message = "invalid startup packet layout: expected terminator as last byte";
                return refuse(stream, "08P01", message).await;
            }
            _ => {
                let params = StartupParams::parse(&body[4..]);
                if code != NEWEST_PROTOCOL || !params.unknown.is_empty() {
                    // The client decides whether 3.0 without these options is enough.
                    let mut out = BytesMut::new();
                    write_negotiate_protocol_version(&mut out, &params.unknown);
                    stream.write_all(&out).await?;
                }
                return Ok(Some((stream, params)));
            }
        }
    }
    Ok(None)
}

async fn refuse(
    mut stream: WireStream,
    code: &str,
    message: &str,
) -> std::io::Result<Option<(WireStream, StartupParams)>> {
    let mut out = BytesMut::new();
    write_fatal_error_response(&mut out, code, message);
    stream.write_all(&out).await?;
    Ok(None)
}

#[cfg(test)]
mod tests {
    use kvist_store::{SimIo, StoreConfig, SystemClock};

    use super::*;

    /// `prepared_inserts_store_the_same_bytes_as_other_inserts` checks what such a plan writes.
    #[test]
    fn inserts_of_integers_and_times_without_a_key_need_no_planning() {
        let (data, wal) = (Arc::new(SimIo::new()), Arc::new(SimIo::new()));
        let clock = Arc::new(SystemClock);
        let store = KvistStore::open_with_io(data, wal, clock, StoreConfig::default()).unwrap();
        let mut session = Session::new(store, "main");
        let create = "CREATE TABLE t (local TIMESTAMP, zoned TIMESTAMPTZ, a INT2, b INT4, c INT8,
                                      no_param INT, no_time TIMESTAMP, omitted TEXT, last INT)";
        session.execute_sql(create).unwrap();
        let insert = "INSERT INTO t (local, zoned, a, b, c, no_param, no_time, last)
                      VALUES (now(), now(), 7, $1, 9000000000, $2, NULL, 9)";
        let plan = FastPlan::compile(&session, &parse_one(insert).unwrap(), None);
        assert!(matches!(plan, Some(FastPlan::KeylessInsert(_))));
    }

    #[test]
    fn fast_pk_select_compiles_for_orm_forms_and_rejects_unsafe_ones() {
        let (data, wal) = (Arc::new(SimIo::new()), Arc::new(SimIo::new()));
        let clock = Arc::new(SystemClock);
        let store = KvistStore::open_with_io(data, wal, clock, StoreConfig::default()).unwrap();
        let mut session = Session::new(store.clone(), "main");
        session
            .execute_sql(
                "CREATE SCHEMA s1;
                 CREATE TYPE pair_t AS (a INT, b INT);
                 CREATE TABLE public.o (id BIGINT PRIMARY KEY, org INT, status TEXT);
                 CREATE TABLE s1.o (id BIGINT PRIMARY KEY, org INT, status TEXT);
                 CREATE VIEW public.v_o AS SELECT id, org FROM public.o;
                 CREATE TABLE with_comp (id INT PRIMARY KEY, p pair_t);
                 CREATE DATABASE other_db;",
            )
            .unwrap();
        let wide_cols = (1..=80)
            .map(|i| format!("c{i} INT"))
            .collect::<Vec<_>>()
            .join(", ");
        session
            .execute_sql(&format!(
                "CREATE TABLE wide80 (id INT PRIMARY KEY, {wide_cols})"
            ))
            .unwrap();

        let is_fast = |s: &Session, sql: &str| {
            let stmt = parse_one(sql).unwrap();
            matches!(
                FastPlan::compile(s, &stmt, None),
                Some(FastPlan::PkSelect(_))
            )
        };

        // Accepted ORM forms
        for sql in [
            r#"SELECT id, org, status FROM o WHERE id = $1"#,
            r#"SELECT "public"."o"."id", "public"."o"."org" FROM "public"."o" WHERE ("public"."o"."id" = $1 AND 1=1) LIMIT $2 OFFSET $3"#,
            r#"SELECT "s1"."o"."id", "s1"."o"."org" FROM "s1"."o" WHERE "s1"."o"."id" = $1 LIMIT 1"#,
            r#"SELECT "o".* FROM "o" WHERE "o"."id" = $1 LIMIT $2"#,
            r#"SELECT "public"."o".* FROM "public"."o" WHERE "public"."o"."id" = $1 LIMIT 21"#,
            r#"SELECT "t0"."id" AS "t0_id", "t0"."org" AS "t0_org" FROM "o" "t0" WHERE ("t0"."id" = $1 AND TRUE) LIMIT 1"#,
            r#"SELECT id, org FROM o WHERE (1=1 AND id = $1) LIMIT NULL OFFSET NULL"#,
            r#"SELECT id, c1, c70, c80 FROM wide80 WHERE id = $1"#,
            r#"SELECT * FROM wide80 WHERE id = $1"#,
        ] {
            assert!(is_fast(&session, sql), "expected FastPlan for: {sql}");
        }

        // Non-default database
        let mut other = Session::new_for_database(store, "main", "other_db");
        other
            .execute_sql("CREATE TABLE o (id INT PRIMARY KEY, v TEXT)")
            .unwrap();
        assert!(is_fast(
            &other,
            "SELECT id, v FROM public.o WHERE id = $1 LIMIT 1"
        ));

        // Rejected forms (must stay on general executor)
        for sql in [
            r#"SELECT id, org FROM o WHERE id = $1 FOR UPDATE"#,
            r#"SELECT id, org FROM o WHERE id = $1 ORDER BY id"#,
            r#"SELECT DISTINCT id FROM o WHERE id = $1"#,
            r#"SELECT id, org FROM o WHERE id = $1 AND 1 = 0"#,
            r#"SELECT id, org FROM o WHERE id = $1 AND org = $2"#,
            r#"SELECT id, org FROM v_o WHERE id = $1"#,
            r#"SELECT id, org FROM public.v_o WHERE id = $1"#,
            r#"SELECT "wrong"."o"."id" FROM "public"."o" WHERE "public"."o"."id" = $1"#,
            r#"SELECT "wrong".* FROM "o" WHERE "o"."id" = $1"#,
            r#"SELECT id, p FROM with_comp WHERE id = $1"#,
            r#"SELECT oid FROM pg_class WHERE oid = $1"#,
            r#"SELECT oid FROM pg_catalog.pg_class WHERE oid = $1"#,
        ] {
            assert!(!is_fast(&session, sql), "expected fallback for: {sql}");
        }

        // Mismatched or empty `described` columns must reject the fast path so the general
        // executor runs instead of silently dropping `own_oid` / `name_types`.
        let stmt = parse_one("SELECT id, status FROM public.o WHERE id = $1").unwrap();
        assert!(FastPlan::compile(&session, &stmt, Some(&[])).is_none());
        let wrong_type = vec![
            ColumnInfo {
                name: "id".into(),
                data_type: DataType::Int8,
                own_oid: None,
            },
            ColumnInfo {
                name: "status".into(),
                data_type: DataType::Int4,
                own_oid: None,
            },
        ];
        assert!(FastPlan::compile(&session, &stmt, Some(&wrong_type)).is_none());
        let wrong_name = vec![
            ColumnInfo {
                name: "id".into(),
                data_type: DataType::Int8,
                own_oid: None,
            },
            ColumnInfo {
                name: "other".into(),
                data_type: DataType::Text,
                own_oid: None,
            },
        ];
        assert!(FastPlan::compile(&session, &stmt, Some(&wrong_name)).is_none());
        let matching = vec![
            ColumnInfo {
                name: "id".into(),
                data_type: DataType::Int8,
                own_oid: None,
            },
            ColumnInfo {
                name: "status".into(),
                data_type: DataType::Text,
                own_oid: Some(1043),
            },
        ];
        let Some(FastPlan::PkSelect(plan)) = FastPlan::compile(&session, &stmt, Some(&matching))
        else {
            panic!("expected FastPlan::PkSelect when described matches");
        };
        assert!(plan.col_infos.is_none());

        // PR 2: UUID, TEXT/VARCHAR, and composite PKs compile to FastPlan::PkSelect;
        // ENUM, FLOAT, NUMERIC, partial composite, and duplicate PK conjuncts fall back.
        session
            .execute_sql(
                "CREATE TYPE role_enum AS ENUM ('admin', 'user');
                 CREATE TABLE u_tbl (id UUID PRIMARY KEY, v TEXT);
                 CREATE TABLE t_tbl (id TEXT PRIMARY KEY, v INT);
                 CREATE TABLE vc_tbl (id VARCHAR(64) PRIMARY KEY, v INT);
                 CREATE TABLE e_tbl (id role_enum PRIMARY KEY, v INT);
                 CREATE TABLE f_tbl (id FLOAT8 PRIMARY KEY, v INT);
                 CREATE TABLE n_tbl (id NUMERIC PRIMARY KEY, v INT);
                 CREATE TABLE c_tbl (a BIGINT, b INT, note TEXT, PRIMARY KEY (a, b));
                 CREATE TABLE cu_tbl (tenant UUID, slug TEXT, v INT, PRIMARY KEY (tenant, slug));",
            )
            .unwrap();

        for sql in [
            r#"SELECT id, v FROM u_tbl WHERE id = $1"#,
            r#"SELECT "public"."u_tbl"."v" FROM "public"."u_tbl" WHERE ("public"."u_tbl"."id" = $1::uuid AND 1=1) LIMIT $2 OFFSET $3"#,
            r#"SELECT id, v FROM t_tbl WHERE id = $1 LIMIT 1"#,
            r#"SELECT id, v FROM vc_tbl WHERE id = $1"#,
            r#"SELECT a, b, note FROM c_tbl WHERE a = $1 AND b = $2"#,
            r#"SELECT a, b, note FROM c_tbl WHERE (b = $2 AND a = $1 AND 1=1) LIMIT 1"#,
            r#"SELECT "public"."cu_tbl"."v" FROM "public"."cu_tbl" WHERE "public"."cu_tbl"."slug" = $2 AND "public"."cu_tbl"."tenant" = $1"#,
        ] {
            assert!(is_fast(&session, sql), "expected FastPlan for: {sql}");
        }

        for sql in [
            r#"SELECT id, v FROM e_tbl WHERE id = $1"#,
            r#"SELECT id, v FROM f_tbl WHERE id = $1"#,
            r#"SELECT id, v FROM n_tbl WHERE id = $1"#,
            r#"SELECT a, b, note FROM c_tbl WHERE a = $1"#,
            r#"SELECT a, b, note FROM c_tbl WHERE a = $1 AND a = $2"#,
            r#"SELECT a, b, note FROM c_tbl WHERE a = $1 AND b = $2 AND note = $3"#,
        ] {
            assert!(!is_fast(&session, sql), "expected fallback for: {sql}");
        }
    }

    #[test]
    fn fast_plan_skips_tables_with_row_level_security() {
        let (data, wal) = (Arc::new(SimIo::new()), Arc::new(SimIo::new()));
        let clock = Arc::new(SystemClock);
        let store = KvistStore::open_with_io(data, wal, clock, StoreConfig::default()).unwrap();
        let mut session = Session::new(store.clone(), "main");
        session
            .execute_sql(
                "CREATE SCHEMA s1;
                 CREATE TABLE pk_t (id INT PRIMARY KEY, v INT);
                 CREATE TABLE s1.pk_t (id INT PRIMARY KEY, v INT);
                 CREATE TABLE keyless_t (a INT, b INT);
                 CREATE DATABASE other_db;",
            )
            .unwrap();
        let sel = parse_one("SELECT id, v FROM pk_t WHERE id = $1").unwrap();
        let sel_orm = parse_one(
            r#"SELECT "public"."pk_t"."id", "public"."pk_t"."v" FROM "public"."pk_t" WHERE ("public"."pk_t"."id" = $1 AND 1=1) LIMIT $2 OFFSET $3"#,
        )
        .unwrap();
        let sel_s1 = parse_one(
            r#"SELECT "t0".* FROM "s1"."pk_t" "t0" WHERE ("t0"."id" = $1 AND TRUE) LIMIT 1"#,
        )
        .unwrap();
        let upd = parse_one("UPDATE pk_t SET v = $1 WHERE id = $2").unwrap();
        let ins = parse_one("INSERT INTO keyless_t VALUES ($1, $2)").unwrap();

        assert!(matches!(
            FastPlan::compile(&session, &sel, None),
            Some(FastPlan::PkSelect(_))
        ));
        assert!(matches!(
            FastPlan::compile(&session, &sel_orm, None),
            Some(FastPlan::PkSelect(_))
        ));
        assert!(matches!(
            FastPlan::compile(&session, &sel_s1, None),
            Some(FastPlan::PkSelect(_))
        ));
        assert!(matches!(
            FastPlan::compile(&session, &upd, None),
            Some(FastPlan::PkUpdate(_))
        ));
        assert!(matches!(
            FastPlan::compile(&session, &ins, None),
            Some(FastPlan::KeylessInsert(_))
        ));

        session
            .execute_sql(
                "ALTER TABLE pk_t ENABLE ROW LEVEL SECURITY;
                 ALTER TABLE s1.pk_t ENABLE ROW LEVEL SECURITY;
                 ALTER TABLE keyless_t ENABLE ROW LEVEL SECURITY;",
            )
            .unwrap();

        assert!(FastPlan::compile(&session, &sel, None).is_none());
        assert!(FastPlan::compile(&session, &sel_orm, None).is_none());
        assert!(FastPlan::compile(&session, &sel_s1, None).is_none());
        assert!(FastPlan::compile(&session, &upd, None).is_none());
        assert!(FastPlan::compile(&session, &ins, None).is_none());

        // Non-default database ORM lookup must also skip FastPlan when RLS is enabled.
        let mut other = Session::new_for_database(store, "main", "other_db");
        other
            .execute_sql(
                "CREATE TABLE pk_t (id INT PRIMARY KEY, v INT);
                 ALTER TABLE pk_t ENABLE ROW LEVEL SECURITY;",
            )
            .unwrap();
        assert!(FastPlan::compile(&other, &sel_orm, None).is_none());
    }

    #[test]
    fn matview_rejects_fast_plan_insert() {
        let (data, wal) = (Arc::new(SimIo::new()), Arc::new(SimIo::new()));
        let clock = Arc::new(SystemClock);
        let store = KvistStore::open_with_io(data, wal, clock, StoreConfig::default()).unwrap();
        let mut session = Session::new(store, "main");
        session
            .execute_sql(
                "CREATE TABLE src (a INT); CREATE MATERIALIZED VIEW mv AS SELECT a FROM src",
            )
            .unwrap();
        let insert = "INSERT INTO mv (a) VALUES ($1)";
        assert!(FastPlan::compile(&session, &parse_one(insert).unwrap(), None).is_none());
    }

    #[test]
    fn sync_is_found_behind_close_however_it_is_split() {
        let close = b"C\0\0\0\x06P\0";
        let sync = b"S\0\0\0\x04";
        for closes in 0..3 {
            let buf = [close.repeat(closes).as_slice(), sync].concat();
            for end in 0..buf.len() {
                assert_eq!(sync_follows(&buf[..end]), None, "{end}");
            }
            assert_eq!(sync_follows(&buf), Some(true));
        }
        assert_eq!(sync_follows(b"H\0\0\0\x04"), Some(false));
        assert_eq!(
            sync_follows(&[close.as_slice(), b"B"].concat()),
            Some(false)
        );
        // Broken messages are left to the main loop, and endless Close messages are not buffered.
        assert_eq!(sync_follows(b"C\0\0\0\0S"), Some(false));
        assert_eq!(sync_follows(b"C\x7f\0\0\0"), Some(false));
        assert_eq!(sync_follows(b"C\0\0\0\x06X\0S\0\0\0\x04"), Some(false));
        assert_eq!(sync_follows(b"S\0\0\0\x05"), Some(false));
        assert_eq!(sync_follows(&close.repeat(1000)), Some(false));
    }

    #[tokio::test]
    async fn oversized_wire_and_portal_buffers_shrink_after_large_query() {
        let (data, wal) = (Arc::new(SimIo::new()), Arc::new(SimIo::new()));
        let clock = Arc::new(SystemClock);
        let store = KvistStore::open_with_io(data, wal, clock, StoreConfig::default()).unwrap();
        let session = Session::new(store, "main");
        let (mut client, server) = tokio::io::duplex(256 * 1024);
        let (_shutdown_tx, shutdown_rx) = watch::channel(false);
        let drain = Drain::default();
        let tracker = Tracker::new(None, &session, 1, "postgres", None);
        let settled = Instant::now();
        let mut conn = Connection {
            link: Link {
                stream: ClientStream::new(WireStream::Local(server)),
                read_buf: BytesMut::with_capacity(WIRE_BUF_INIT_CAP),
                read_pos: 0,
                read_buf_oversized: false,
                out: BytesMut::with_capacity(4096),
                revocation: Revocation {
                    shutdown: shutdown_rx,
                    epoch: None,
                    login_epoch: None,
                    drain: drain.watch(),
                    drains: true,
                },
                tracker,
                gate: AdmissionGate {
                    admission: None,
                    branch_id: Arc::from("main"),
                },
                idle_from: Some(settled),
            },
            session: SessionSlot::new(session),
            listener: Listener {
                hub: NotifyHub::default(),
                pid: 1,
                channels: HashSet::new(),
                subscription: None,
            },
            commit_durability: None,
            prepared: HashMap::new(),
            last_stmt: None,
            portals: HashMap::new(),
            unnamed_portal: None,
            portal_count: 0,
            savepoints: Vec::new(),
            settled,
            idle_deadline: None,
            skip_until_sync: false,
            reported: ReportedSettings::default(),
            inline_exec: true,
            inline_burst_started: None,
            inline_burst_frames: 0,
            fast_pk_select_hits: 0,
            fast_pk_update_hits: 0,
            fast_fallback_hits: 0,
        };

        // Send a multi-megabyte extended-protocol Bind payload and echo it back as a 2 MiB row.
        let big_payload = vec![b'a'; 2 * 1024 * 1024];
        let mut wire = BytesMut::new();
        // Parse: "" -> "SELECT $1::text" with 1 param (TEXT OID 25)
        {
            let mut p = Vec::new();
            p.push(0);
            p.extend_from_slice(b"SELECT $1::text\0");
            p.extend_from_slice(&1u16.to_be_bytes());
            p.extend_from_slice(&25i32.to_be_bytes());
            wire.extend_from_slice(b"P");
            wire.extend_from_slice(&((4 + p.len()) as i32).to_be_bytes());
            wire.extend_from_slice(&p);
        }
        // Bind: "" -> "" with 1 text param (2 MiB) and 0 result formats
        {
            let len = 4 + 1 + 1 + 2 + 2 + 4 + big_payload.len() + 2;
            wire.extend_from_slice(b"B");
            wire.extend_from_slice(&(len as i32).to_be_bytes());
            wire.extend_from_slice(&[0, 0]);
            wire.extend_from_slice(&0u16.to_be_bytes());
            wire.extend_from_slice(&1u16.to_be_bytes());
            wire.extend_from_slice(&(big_payload.len() as i32).to_be_bytes());
            wire.extend_from_slice(&big_payload);
            wire.extend_from_slice(&0u16.to_be_bytes());
        }
        // Execute: "" max_rows=0
        wire.extend_from_slice(b"E\0\0\0\x09\0\0\0\0\0");
        // Sync
        wire.extend_from_slice(b"S\0\0\0\x04");

        let writer = tokio::spawn(async move {
            client.write_all(&wire).await.unwrap();
            let mut received = Vec::new();
            let mut tmp = [0u8; 64 * 1024];
            loop {
                let n = client.read(&mut tmp).await.unwrap();
                assert!(n > 0);
                received.extend_from_slice(&tmp[..n]);
                if received.ends_with(b"Z\0\0\0\x05I") {
                    break;
                }
            }
            client.write_all(b"X\0\0\0\x04").await.unwrap();
            received.len()
        });

        let (k, body) = conn.link.read_frame().await.unwrap();
        assert_eq!(k, b'P');
        conn.parse_async(body).await.unwrap();

        let (k, body) = conn.link.read_frame().await.unwrap();
        assert_eq!(k, b'B');
        assert!(
            conn.link.read_buf.capacity() > WIRE_BUF_MAX_IDLE_CAP,
            "2 MiB Bind should expand read_buf beyond 64 KiB"
        );
        conn.bind_async(body).await.unwrap();
        let portal = conn.unnamed_portal.as_mut().unwrap();
        portal.params.reserve(512);
        portal.result_formats.reserve(512);
        conn.savepoints.reserve(512);

        let (k, body) = conn.link.read_frame().await.unwrap();
        assert_eq!(k, b'E');
        conn.execute(body).await.unwrap();
        assert!(
            conn.link.out.capacity() > WIRE_BUF_MAX_IDLE_CAP,
            "2 MiB row should expand out beyond 64 KiB until Sync/ready()"
        );

        let (k, body) = conn.link.read_frame().await.unwrap();
        assert_eq!(k, b'S');
        assert!(body.is_empty());
        conn.sync().await.unwrap();

        assert!(conn.link.read_buf.is_empty());
        assert_eq!(conn.link.read_buf.capacity(), WIRE_BUF_INIT_CAP);
        assert!(!conn.link.read_buf_oversized);
        assert!(conn.link.out.is_empty());
        assert_eq!(conn.link.out.capacity(), WIRE_BUF_INIT_CAP);
        let portal = conn.unnamed_portal.as_ref().unwrap();
        assert!(portal.params.is_empty());
        assert!(portal.params.capacity() <= PORTAL_VEC_MAX_IDLE_CAP);
        assert!(portal.result_formats.is_empty());
        assert!(portal.result_formats.capacity() <= PORTAL_VEC_MAX_IDLE_CAP);
        assert!(conn.savepoints.capacity() <= PORTAL_VEC_MAX_IDLE_CAP);

        let (k, _) = conn.link.read_frame().await.unwrap();
        assert_eq!(k, b'X');
        let bytes_received = writer.await.unwrap();
        assert!(bytes_received > 2 * 1024 * 1024);
    }

    #[tokio::test]
    async fn read_buf_shrinks_even_after_advance_hides_prefix_capacity() {
        let (mut client, server) = tokio::io::duplex(64 * 1024);
        let (tx_frame2, rx_frame2) = tokio::sync::oneshot::channel();
        let (tx_frame3, rx_frame3) = tokio::sync::oneshot::channel();
        let payload = vec![b'z'; 256 * 1024];
        let payload_len = payload.len();
        let writer = tokio::spawn(async move {
            rx_frame2.await.unwrap();
            client.write_all(&b"S\0\0\0\x04"[3..]).await.unwrap();
            rx_frame3.await.unwrap();
            client.write_all(b"S\0\0\0\x04").await.unwrap();
        });

        let mut server = WireStream::Local(server);
        let mut read_buf = BytesMut::with_capacity(WIRE_BUF_INIT_CAP);
        // Simulate a single socket read containing a 256 KiB Query + 3 partial bytes of Sync.
        read_buf.extend_from_slice(b"Q");
        read_buf.extend_from_slice(&((4 + payload.len() + 1) as i32).to_be_bytes());
        read_buf.extend_from_slice(&payload);
        read_buf.extend_from_slice(&[0]);
        read_buf.extend_from_slice(&b"S\0\0\0\x04"[..3]);
        let mut read_pos = 0usize;
        let mut oversized = false;

        let (k, s, e) = next_pg_frame(
            &mut server,
            &mut read_buf,
            &mut read_pos,
            &mut oversized,
            MAX_MESSAGE_LEN,
        )
        .await
        .unwrap()
        .unwrap();
        assert_eq!(k, b'Q');
        assert_eq!(e - s, payload_len + 1);
        assert!(read_pos < read_buf.len());

        // Reading Frame 2 calls `advance` on the >256 KiB buffer, which hides the prefix from
        // `read_buf.capacity()` while keeping the backing allocation alive; `oversized` tracks it.
        tx_frame2.send(()).unwrap();
        let (k, _, _) = next_pg_frame(
            &mut server,
            &mut read_buf,
            &mut read_pos,
            &mut oversized,
            MAX_MESSAGE_LEN,
        )
        .await
        .unwrap()
        .unwrap();
        assert_eq!(k, b'S');
        assert!(oversized);

        // Once Frame 2 is consumed, the next frame drains `read_buf` and shrinks it back.
        tx_frame3.send(()).unwrap();
        let (k, _, _) = next_pg_frame(
            &mut server,
            &mut read_buf,
            &mut read_pos,
            &mut oversized,
            MAX_MESSAGE_LEN,
        )
        .await
        .unwrap()
        .unwrap();
        assert_eq!(k, b'S');
        assert!(!oversized);
        assert_eq!(read_buf.capacity(), WIRE_BUF_INIT_CAP);

        writer.await.unwrap();
    }

    #[tokio::test]
    async fn in_tx_select_and_update_after_serial_insert_hit_fast_path_counters() {
        let store = KvistStore::open_with_io(
            Arc::new(SimIo::new()),
            Arc::new(SimIo::new()),
            Arc::new(SystemClock),
            StoreConfig::default(),
        )
        .unwrap();
        let mut session = Session::new(store, "main");
        session
            .execute_sql("CREATE TABLE orders_fp (id SERIAL PRIMARY KEY, val INT NOT NULL)")
            .unwrap();

        let (mut client, server) = tokio::io::duplex(64 * 1024);
        let (_shutdown_tx, shutdown_rx) = watch::channel(false);
        let drain = Drain::default();
        let tracker = Tracker::new(None, &session, 1, "postgres", None);
        let settled = Instant::now();
        let mut conn = Connection {
            link: Link {
                stream: ClientStream::new(WireStream::Local(server)),
                read_buf: BytesMut::with_capacity(WIRE_BUF_INIT_CAP),
                read_pos: 0,
                read_buf_oversized: false,
                out: BytesMut::with_capacity(4096),
                revocation: Revocation {
                    shutdown: shutdown_rx,
                    epoch: None,
                    login_epoch: None,
                    drain: drain.watch(),
                    drains: true,
                },
                tracker,
                gate: AdmissionGate {
                    admission: None,
                    branch_id: Arc::from("main"),
                },
                idle_from: Some(settled),
            },
            session: SessionSlot::new(session),
            listener: Listener {
                hub: NotifyHub::default(),
                pid: 1,
                channels: HashSet::new(),
                subscription: None,
            },
            commit_durability: None,
            prepared: HashMap::new(),
            last_stmt: None,
            portals: HashMap::new(),
            unnamed_portal: None,
            portal_count: 0,
            savepoints: Vec::new(),
            settled,
            idle_deadline: None,
            skip_until_sync: false,
            reported: ReportedSettings::default(),
            inline_exec: true,
            inline_burst_started: None,
            inline_burst_frames: 0,
            fast_pk_select_hits: 0,
            fast_pk_update_hits: 0,
            fast_fallback_hits: 0,
        };

        fn push_parse(buf: &mut BytesMut, name: &str, sql: &str, oids: &[i32]) {
            let mut p = Vec::new();
            p.extend_from_slice(name.as_bytes());
            p.push(0);
            p.extend_from_slice(sql.as_bytes());
            p.push(0);
            p.extend_from_slice(&(oids.len() as u16).to_be_bytes());
            for &oid in oids {
                p.extend_from_slice(&oid.to_be_bytes());
            }
            buf.extend_from_slice(b"P");
            buf.extend_from_slice(&((4 + p.len()) as i32).to_be_bytes());
            buf.extend_from_slice(&p);
        }

        fn push_bind_text(buf: &mut BytesMut, stmt: &str, params: &[&str]) {
            let mut p = Vec::new();
            p.push(0); // unnamed portal
            p.extend_from_slice(stmt.as_bytes());
            p.push(0);
            p.extend_from_slice(&0u16.to_be_bytes()); // all text param formats
            p.extend_from_slice(&(params.len() as u16).to_be_bytes());
            for val in params {
                p.extend_from_slice(&(val.len() as i32).to_be_bytes());
                p.extend_from_slice(val.as_bytes());
            }
            p.extend_from_slice(&0u16.to_be_bytes()); // all text result formats
            buf.extend_from_slice(b"B");
            buf.extend_from_slice(&((4 + p.len()) as i32).to_be_bytes());
            buf.extend_from_slice(&p);
        }

        fn push_exec_sync(buf: &mut BytesMut) {
            buf.extend_from_slice(b"E\0\0\0\x09\0\0\0\0\0");
            buf.extend_from_slice(b"S\0\0\0\x04");
        }

        let mut wire = BytesMut::new();
        push_parse(
            &mut wire,
            "s_ins",
            "INSERT INTO orders_fp (val) VALUES ($1) RETURNING id",
            &[23],
        );
        push_parse(
            &mut wire,
            "s_upd",
            "UPDATE orders_fp SET val = val + $1 WHERE id = $2",
            &[23, 23],
        );
        push_parse(
            &mut wire,
            "s_sel",
            "SELECT val FROM orders_fp WHERE id = $1",
            &[23],
        );
        // Simple BEGIN
        wire.extend_from_slice(b"Q\0\0\0\x0aBEGIN\0");
        // Serial INSERT inside tx -> creates unsaved sequence while tx is open.
        push_bind_text(&mut wire, "s_ins", &["20"]);
        push_exec_sync(&mut wire);
        // UPDATE by PK inside the same tx -> must take FastPlan::PkUpdate.
        push_bind_text(&mut wire, "s_upd", &["7", "1"]);
        push_exec_sync(&mut wire);
        // SELECT by PK inside the same tx -> must take FastPlan::PkSelect.
        push_bind_text(&mut wire, "s_sel", &["1"]);
        push_exec_sync(&mut wire);
        // Simple COMMIT
        wire.extend_from_slice(b"Q\0\0\0\x0bCOMMIT\0");
        wire.extend_from_slice(b"X\0\0\0\x04");

        let client_task = tokio::spawn(async move {
            client.write_all(&wire).await.unwrap();
            let mut out = Vec::new();
            client.read_to_end(&mut out).await.unwrap();
            out
        });

        conn.serve().await.unwrap();
        let upd_hits = conn.fast_pk_update_hits;
        let sel_hits = conn.fast_pk_select_hits;
        let fb_hits = conn.fast_fallback_hits;
        drop(conn);
        let raw_reply = client_task.await.unwrap();

        assert_eq!(
            upd_hits, 1,
            "UPDATE by key after serial INSERT in open tx must hit FastPlan::PkUpdate"
        );
        assert_eq!(
            sel_hits, 1,
            "SELECT by key after serial INSERT in open tx must hit FastPlan::PkSelect"
        );
        assert_eq!(
            fb_hits, 0,
            "neither UPDATE nor SELECT by key should fall back from FastPlan after serial INSERT"
        );
        assert!(
            raw_reply.windows(2).any(|w| w == b"27"),
            "SELECT val after UPDATE should return 27"
        );
    }

    #[test]
    fn inline_handoff_detects_mutated_session_mark() {
        let store = KvistStore::open_with_io(
            Arc::new(SimIo::new()),
            Arc::new(SimIo::new()),
            Arc::new(SystemClock),
            StoreConfig::default(),
        )
        .unwrap();
        let mut session = Session::new(store, "main");
        session.execute_sql("BEGIN").unwrap();
        let before = session.inline_mark();
        // Matching mark passes.
        verify_inline_handoff_session(&mut session, before, "unchanged").unwrap();
        // Mutate transaction state (savepoint added) as if an inline attempt leaked state.
        session.execute_sql("SAVEPOINT sp1").unwrap();
        assert_ne!(session.inline_mark(), before);
        let res = std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| {
            verify_inline_handoff_session(&mut session, before, "mutated")
        }));
        if cfg!(debug_assertions) {
            assert!(
                res.is_err(),
                "debug builds must panic when inline handoff observes mutated transaction state"
            );
        } else {
            assert!(
                res.unwrap().is_err(),
                "release builds must return error and abort transaction on mutated mark"
            );
            assert_eq!(session.tx_status_byte(), b'E');
        }
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn preview_commit_offloads_when_dirty_pages_above_standard_limit_and_stays_inline_below()
    {
        use kvist_store::{StorageIo, WriteTier};

        /// Wraps `SimIo` so a test can hold writeback `sync()` briefly to build dirty pages above
        /// the Standard watermark without modifying any production writeback logic.
        struct HoldSyncIo {
            inner: SimIo,
            hold: std::sync::atomic::AtomicBool,
            notify: std::sync::Condvar,
            mu: Mutex<()>,
        }
        impl HoldSyncIo {
            fn new() -> Self {
                Self {
                    inner: SimIo::new(),
                    hold: std::sync::atomic::AtomicBool::new(false),
                    notify: std::sync::Condvar::new(),
                    mu: Mutex::new(()),
                }
            }
            fn set_hold(&self, v: bool) {
                self.hold.store(v, Ordering::Release);
                if !v {
                    let _g = self.mu.lock().unwrap();
                    self.notify.notify_all();
                }
            }
        }
        impl StorageIo for HoldSyncIo {
            fn read_at(&self, offset: u64, buf: &mut [u8]) -> kvist_store::Result<usize> {
                self.inner.read_at(offset, buf)
            }
            fn write_at(&self, offset: u64, data: &[u8]) -> kvist_store::Result<()> {
                self.inner.write_at(offset, data)
            }
            fn sync(&self) -> kvist_store::Result<()> {
                let mut g = self.mu.lock().unwrap();
                while self.hold.load(Ordering::Acquire) {
                    g = self.notify.wait(g).unwrap();
                }
                drop(g);
                self.inner.sync()
            }
            fn len(&self) -> kvist_store::Result<u64> {
                self.inner.len()
            }
            fn truncate(&self, len: u64) -> kvist_store::Result<()> {
                self.inner.truncate(len)
            }
        }

        let data_io = Arc::new(HoldSyncIo::new());
        let wal_io = Arc::new(SimIo::new());
        let cfg = StoreConfig {
            cache_pages: Some(32), // most = 32, Standard watermark (50%) = 16
            ..StoreConfig::default()
        };
        let store =
            KvistStore::open_with_io(data_io.clone(), wal_io, Arc::new(SystemClock), cfg).unwrap();

        let mut main_s = Session::new(store.clone(), "main");
        main_s
            .execute_sql("CREATE TABLE wb_t (id INT PRIMARY KEY, pad TEXT NOT NULL)")
            .unwrap();
        store.create_branch("dev", "main").unwrap();
        store
            .set_branch_write_tier("dev", WriteTier::Standard)
            .unwrap();
        store.checkpoint().unwrap();

        let dev_limits = SessionLimits {
            tier: BranchTier::Standard,
            ..SessionLimits::default()
        };
        let mut dev_slot =
            SessionSlot::new(Session::new(store.clone(), "dev").with_limits(dev_limits));

        // 1. Below dirty limit: small COMMIT on preview branch stays inline (`offloaded == false`).
        dev_slot.execute_sql("BEGIN").unwrap();
        dev_slot
            .execute_sql("INSERT INTO wb_t VALUES (1, 'a')")
            .unwrap();
        assert!(
            !dev_slot.commit_may_block(),
            "small preview COMMIT below dirty limit must stay inline"
        );
        let (tag, offloaded) = commit_inner(&mut dev_slot, &mut None, None).await.unwrap();
        assert_eq!(tag, "COMMIT");
        assert!(
            !offloaded,
            "small preview COMMIT below dirty limit must execute inline on worker"
        );

        // 2. Push dirty pages above the Standard watermark (16) via Protected (`main`) writes while
        //    holding writeback `sync()` so dirty stays >= 16 and < 32.
        data_io.set_hold(true);
        let big = "x".repeat(4500);
        for i in 10..34 {
            main_s
                .execute_sql(&format!("INSERT INTO wb_t VALUES ({i}, '{big}')"))
                .unwrap();
            if store.would_throttle(WriteTier::Standard) {
                break;
            }
        }
        assert!(
            store.would_throttle(WriteTier::Standard),
            "expected Standard tier dirty watermark to be exceeded after main writes"
        );
        assert!(
            !store.would_throttle(WriteTier::Protected),
            "Protected tier should still have headroom below 100% dirty limit"
        );

        // Preview branch COMMIT must now offload to the pool (`offloaded == true`).
        dev_slot.execute_sql("BEGIN").unwrap();
        dev_slot
            .execute_sql("INSERT INTO wb_t VALUES (2, 'b')")
            .unwrap();
        assert!(
            dev_slot.commit_may_block(),
            "preview COMMIT above Standard dirty limit must report commit_may_block() == true"
        );

        // Release writeback sync shortly after starting the offloaded commit so it completes.
        let io_release = data_io.clone();
        let releaser = tokio::spawn(async move {
            tokio::time::sleep(Duration::from_millis(20)).await;
            io_release.set_hold(false);
        });
        let (tag, offloaded) = commit_inner(&mut dev_slot, &mut None, None).await.unwrap();
        releaser.await.unwrap();
        assert_eq!(tag, "COMMIT");
        assert!(
            offloaded,
            "preview COMMIT above Standard dirty limit must go to OffloadPool"
        );
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn per_branch_limits_classify_main_protected_and_other_branches_standard() {
        use kvist_store::{SimClock, SimIo, StoreConfig};

        let store = KvistStore::open_with_io(
            Arc::new(SimIo::new()),
            Arc::new(SimIo::new()),
            Arc::new(SimClock::new(1_700_000_000_000)),
            StoreConfig::default(),
        )
        .unwrap();
        store.create_branch("agent-1", "main").unwrap();

        let standard_limits = SessionLimits {
            tier: BranchTier::Standard,
            max_statement_timeout: Some(Duration::from_millis(500)),
            max_transaction_timeout: Some(Duration::from_millis(1_500)),
            max_work_mem_bytes: Some(2 * 1024 * 1024),
            ..SessionLimits::for_tier(BranchTier::Standard)
        };

        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap();
        let (tx, mut rx) = watch::channel(false);
        let srv = PgWireServer::new(store).with_per_branch_limits(standard_limits);
        let handle = tokio::spawn(async move {
            srv.serve_listener(listener, &mut rx).await.unwrap();
        });

        let (main_c, main_conn) = tokio_postgres::connect(
            &format!(
                "host=127.0.0.1 port={} user=postgres dbname=postgres",
                addr.port()
            ),
            tokio_postgres::NoTls,
        )
        .await
        .unwrap();
        tokio::spawn(async move {
            let _ = main_conn.await;
        });

        let (agent_c, agent_conn) = tokio_postgres::connect(
            &format!(
                "host=127.0.0.1 port={} user=postgres@agent-1 dbname=postgres",
                addr.port()
            ),
            tokio_postgres::NoTls,
        )
        .await
        .unwrap();
        tokio::spawn(async move {
            let _ = agent_conn.await;
        });

        // `main` keeps unrestricted Protected limits.
        let main_stmt_to: String = main_c
            .query_one("SHOW statement_timeout", &[])
            .await
            .unwrap()
            .get(0);
        let main_tx_to: String = main_c
            .query_one("SHOW transaction_timeout", &[])
            .await
            .unwrap()
            .get(0);
        assert_eq!(main_stmt_to, "0");
        assert_eq!(main_tx_to, "0");

        // `agent-1` gets Standard ceilings and cannot disable or exceed them via SET.
        let agent_stmt_to: String = agent_c
            .query_one("SHOW statement_timeout", &[])
            .await
            .unwrap()
            .get(0);
        let agent_tx_to: String = agent_c
            .query_one("SHOW transaction_timeout", &[])
            .await
            .unwrap()
            .get(0);
        let agent_work_mem: String = agent_c
            .query_one("SHOW work_mem", &[])
            .await
            .unwrap()
            .get(0);
        assert_eq!(agent_stmt_to, "500ms");
        assert_eq!(agent_tx_to, "1500ms");
        assert_eq!(agent_work_mem, "2MB");

        agent_c
            .batch_execute(
                "SET statement_timeout = 0; SET transaction_timeout = '10s'; SET work_mem = '512MB';",
            )
            .await
            .unwrap();
        let clamped_stmt: String = agent_c
            .query_one("SHOW statement_timeout", &[])
            .await
            .unwrap()
            .get(0);
        let clamped_tx: String = agent_c
            .query_one("SHOW transaction_timeout", &[])
            .await
            .unwrap()
            .get(0);
        let clamped_wm: String = agent_c
            .query_one("SHOW work_mem", &[])
            .await
            .unwrap()
            .get(0);
        assert_eq!(clamped_stmt, "500ms");
        assert_eq!(clamped_tx, "1500ms");
        assert_eq!(clamped_wm, "2MB");

        let _ = tx.send(true);
        let _ = handle.await;
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn custom_resolver_session_limits_override_takes_precedence() {
        use kvist_store::{SimClock, SimIo, StoreConfig};

        struct CustomProtectedResolver {
            store: KvistStore,
            standard_limits: SessionLimits,
        }

        impl StoreResolver for CustomProtectedResolver {
            fn resolve(
                &self,
                _database: &str,
                _user: &str,
                route_token: Option<&str>,
            ) -> Result<(KvistStore, String), String> {
                let branch = route_token.filter(|s| !s.is_empty()).unwrap_or("main");
                self.store
                    .branch_head(branch)
                    .map_err(|e| format!("branch \"{branch}\" not found: {e}"))?;
                Ok((self.store.clone(), branch.to_string()))
            }

            fn session_limits_for(
                &self,
                _store: &KvistStore,
                branch: &str,
            ) -> Option<SessionLimits> {
                let protected = matches!(branch, "main" | "release");
                Some(SessionLimits::resolve_for_tier(
                    BranchTier::from_protected(protected),
                    self.standard_limits,
                ))
            }
        }

        let store = KvistStore::open_with_io(
            Arc::new(SimIo::new()),
            Arc::new(SimIo::new()),
            Arc::new(SimClock::new(1_700_000_000_000)),
            StoreConfig::default(),
        )
        .unwrap();
        store.create_branch("release", "main").unwrap();
        store.create_branch("dev", "main").unwrap();

        let standard_limits = SessionLimits {
            tier: BranchTier::Standard,
            max_statement_timeout: Some(Duration::from_millis(750)),
            ..SessionLimits::for_tier(BranchTier::Standard)
        };
        let resolver = Arc::new(CustomProtectedResolver {
            store,
            standard_limits,
        });

        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap();
        let (tx, mut rx) = watch::channel(false);
        let srv = PgWireServer::with_resolver(resolver).with_per_branch_limits(standard_limits);
        let handle = tokio::spawn(async move {
            srv.serve_listener(listener, &mut rx).await.unwrap();
        });

        let (rel_c, rel_conn) = tokio_postgres::connect(
            &format!(
                "host=127.0.0.1 port={} user=postgres@release dbname=postgres",
                addr.port()
            ),
            tokio_postgres::NoTls,
        )
        .await
        .unwrap();
        tokio::spawn(async move {
            let _ = rel_conn.await;
        });
        let (dev_c, dev_conn) = tokio_postgres::connect(
            &format!(
                "host=127.0.0.1 port={} user=postgres@dev dbname=postgres",
                addr.port()
            ),
            tokio_postgres::NoTls,
        )
        .await
        .unwrap();
        tokio::spawn(async move {
            let _ = dev_conn.await;
        });

        let rel_to: String = rel_c
            .query_one("SHOW statement_timeout", &[])
            .await
            .unwrap()
            .get(0);
        let dev_to: String = dev_c
            .query_one("SHOW statement_timeout", &[])
            .await
            .unwrap()
            .get(0);
        assert_eq!(rel_to, "0");
        assert_eq!(dev_to, "750ms");

        let _ = tx.send(true);
        let _ = handle.await;
    }
}
