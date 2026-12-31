//! Lightweight, hardened pure-Tokio HTTP/1.1 server for `kvistdb` health probes, Prometheus
//! metrics, and HA admin API.
//!
//! Endpoints:
//! - `GET /healthz` — liveness probe (`200` when live, `503` when stopped)
//! - `GET /readyz[?role=primary|standby|any]` — readiness probe for load balancers
//! - `GET /metrics` — Prometheus text exposition (`text/plain; version=0.0.4; charset=utf-8`)
//! - `GET /ha/status` — live [`HaStatus`] JSON when HA is enabled (`404` in standalone mode)
//! - `POST /ha/step-down` — planned zero-RPO switchover (requires `Authorization: Bearer <KVIST_ADMIN_TOKEN>`)
//! - `POST /ha/promote` — operator standby promotion (requires `Authorization: Bearer <KVIST_ADMIN_TOKEN>`)

use std::fmt::Write as _;
use std::io;
use std::net::SocketAddr;
use std::sync::Arc;
use std::time::{Duration, Instant};

use kvist_sql::GlobalMemoryBudget;
use kvist_store::{KvistStore, WriteTier};
use kvist_wire::QueryAdmission;
use serde::Deserialize;
use serde_json::json;
use sha2::{Digest, Sha256};
use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::net::{TcpListener, TcpStream};
use tokio::sync::{Semaphore, watch};
use tokio::task::JoinSet;

use crate::ha_coordinator::{HaCoordinator, HaRole};

const MAX_CONCURRENT_REQUESTS: usize = 64;
const REQUEST_TIMEOUT: Duration = Duration::from_secs(5);
const MAX_HEADER_BYTES: usize = 8 * 1024;
const MAX_BODY_BYTES: usize = 4 * 1024;
const DEFAULT_STEP_DOWN_TIMEOUT_MS: u64 = 10_000;
const MIN_STEP_DOWN_TIMEOUT_MS: u64 = 100;
const MAX_STEP_DOWN_TIMEOUT_MS: u64 = 60_000;
const SHUTDOWN_DRAIN_WAIT: Duration = Duration::from_secs(1);
const JSON_CONTENT_TYPE: &str = "application/json";
const PROMETHEUS_CONTENT_TYPE: &str = "text/plain; version=0.0.4; charset=utf-8";
const INTERNAL_BRANCH_PREFIXES: [&str; 2] = ["_restore_stage_", "__kvist_mask_"];

struct ServerState {
    ha: Option<Arc<HaCoordinator>>,
    store: Option<KvistStore>,
    admission: Option<Arc<QueryAdmission>>,
    memory_budget: Option<Arc<GlobalMemoryBudget>>,
    admin_token: Option<Arc<str>>,
    started_at: Instant,
}

/// HTTP/1.1 health, Prometheus metrics, and HA control server for `kvistdb` (zero external
/// web-framework dependencies).
pub struct HaHttpServer {
    listener: TcpListener,
    ha: Option<Arc<HaCoordinator>>,
    store: Option<KvistStore>,
    admission: Option<Arc<QueryAdmission>>,
    memory_budget: Option<Arc<GlobalMemoryBudget>>,
    admin_token: Option<Arc<str>>,
    started_at: Instant,
}

impl HaHttpServer {
    /// Bind a new HTTP health/metrics/admin listener on `addr`.
    pub async fn bind(
        addr: SocketAddr,
        ha: Option<Arc<HaCoordinator>>,
        admin_token: Option<String>,
    ) -> io::Result<Self> {
        let listener = TcpListener::bind(addr).await?;
        Ok(Self::from_listener(listener, ha, admin_token))
    }

    /// Construct from an already-bound [`TcpListener`].
    pub fn from_listener(
        listener: TcpListener,
        ha: Option<Arc<HaCoordinator>>,
        admin_token: Option<String>,
    ) -> Self {
        let admin_token = admin_token
            .filter(|t| !t.trim().is_empty())
            .map(Arc::<str>::from);
        Self {
            listener,
            ha,
            store: None,
            admission: None,
            memory_budget: None,
            admin_token,
            started_at: Instant::now(),
        }
    }

    /// Attach a standalone [`KvistStore`] handle for store-level Prometheus metrics on `GET /metrics`.
    ///
    /// In HA mode, prefer omitting this so `HaHttpServer` queries [`HaCoordinator::store`] on
    /// demand without pinning a stale `KvistStore` / `DirLock` across standby or fenced
    /// transitions.
    pub fn with_store(mut self, store: KvistStore) -> Self {
        self.store = Some(store);
        self
    }

    /// Attach a [`QueryAdmission`] scheduler for admission QoS metrics on `GET /metrics`.
    pub fn with_admission(mut self, admission: Arc<QueryAdmission>) -> Self {
        self.admission = Some(admission);
        self
    }

    /// Attach a [`GlobalMemoryBudget`] for query memory and OOM shedding metrics on `GET /metrics`.
    pub fn with_memory_budget(mut self, memory_budget: Arc<GlobalMemoryBudget>) -> Self {
        self.memory_budget = Some(memory_budget);
        self
    }

    pub fn local_addr(&self) -> io::Result<SocketAddr> {
        self.listener.local_addr()
    }

    /// Serve HTTP requests until `shutdown` transitions to `true`.
    pub async fn serve(self, mut shutdown: watch::Receiver<bool>) {
        let sem = Arc::new(Semaphore::new(MAX_CONCURRENT_REQUESTS));
        let state = Arc::new(ServerState {
            ha: self.ha,
            store: self.store,
            admission: self.admission,
            memory_budget: self.memory_budget,
            admin_token: self.admin_token,
            started_at: self.started_at,
        });
        let mut tasks = JoinSet::new();

        loop {
            while tasks.try_join_next().is_some() {}
            if *shutdown.borrow() {
                break;
            }
            let accepted = tokio::select! {
                biased;
                _ = shutdown.changed() => {
                    if *shutdown.borrow() {
                        break;
                    }
                    continue;
                }
                res = self.listener.accept() => res,
            };

            let (stream, _peer) = match accepted {
                Ok(pair) => pair,
                Err(err) => {
                    tracing::warn!(error = %err, "HA HTTP accept error");
                    tokio::time::sleep(Duration::from_millis(50)).await;
                    continue;
                }
            };

            let Ok(permit) = Arc::clone(&sem).try_acquire_owned() else {
                drop(stream);
                continue;
            };

            let state = Arc::clone(&state);
            tasks.spawn(async move {
                let _permit = permit;
                handle_connection(stream, state).await;
            });
        }

        drop(self.listener);
        // Wait briefly for in-flight HTTP handlers, then abort any stragglers so no tasks or
        // `Arc<HaCoordinator>` references leak past shutdown.
        let drained = tokio::time::timeout(SHUTDOWN_DRAIN_WAIT, async {
            while tasks.join_next().await.is_some() {}
        })
        .await;
        if drained.is_err() {
            tasks.abort_all();
            while tasks.join_next().await.is_some() {}
        }
    }
}

struct ParsedRequest {
    method: String,
    path: String,
    query: Option<String>,
    authorization: Option<String>,
    body: Vec<u8>,
}

struct HttpResponse {
    status: u16,
    reason: &'static str,
    content_type: &'static str,
    body: Vec<u8>,
}

impl HttpResponse {
    fn json(status: u16, reason: &'static str, value: &impl serde::Serialize) -> Self {
        let body = serde_json::to_vec(value)
            .unwrap_or_else(|_| br#"{"error":"serialization failed"}"#.to_vec());
        Self {
            status,
            reason,
            content_type: JSON_CONTENT_TYPE,
            body,
        }
    }

    fn text(
        status: u16,
        reason: &'static str,
        content_type: &'static str,
        body: impl Into<String>,
    ) -> Self {
        Self {
            status,
            reason,
            content_type,
            body: body.into().into_bytes(),
        }
    }

    fn error(status: u16, reason: &'static str, message: impl Into<String>) -> Self {
        Self::json(status, reason, &json!({ "error": message.into() }))
    }
}

#[derive(Deserialize)]
struct StepDownBody {
    timeout_ms: Option<u64>,
}

#[derive(Deserialize)]
struct PromoteBody {
    #[serde(default)]
    force: bool,
}

async fn handle_connection(mut stream: TcpStream, state: Arc<ServerState>) {
    let _ = stream.set_nodelay(true);
    let response = match tokio::time::timeout(REQUEST_TIMEOUT, read_http_request(&mut stream)).await
    {
        Ok(Ok(req)) => dispatch(req, &state).await,
        Ok(Err(resp)) => resp,
        Err(_) => HttpResponse::error(408, "Request Timeout", "request timed out"),
    };

    let header = format!(
        "HTTP/1.1 {} {}\r\nContent-Type: {}\r\nContent-Length: {}\r\nCache-Control: no-store\r\nConnection: close\r\n\r\n",
        response.status,
        response.reason,
        response.content_type,
        response.body.len()
    );
    let _ = tokio::time::timeout(REQUEST_TIMEOUT, async {
        stream.write_all(header.as_bytes()).await?;
        stream.write_all(&response.body).await?;
        stream.flush().await
    })
    .await;
}

async fn read_http_request(stream: &mut TcpStream) -> Result<ParsedRequest, HttpResponse> {
    let mut buf = Vec::with_capacity(1024);
    let mut chunk = [0u8; 1024];
    let header_end = loop {
        if let Some(pos) = find_header_end(&buf) {
            break pos;
        }
        if buf.len() >= MAX_HEADER_BYTES {
            return Err(HttpResponse::error(
                431,
                "Request Header Fields Too Large",
                "request headers exceed limit",
            ));
        }
        let n = stream
            .read(&mut chunk)
            .await
            .map_err(|_| HttpResponse::error(400, "Bad Request", "failed reading request"))?;
        if n == 0 {
            return Err(HttpResponse::error(400, "Bad Request", "empty request"));
        }
        buf.extend_from_slice(&chunk[..n]);
    };

    let header_str = std::str::from_utf8(&buf[..header_end])
        .map_err(|_| HttpResponse::error(400, "Bad Request", "invalid UTF-8 in HTTP headers"))?;
    let mut lines = header_str.split("\r\n");
    let request_line = lines
        .next()
        .ok_or_else(|| HttpResponse::error(400, "Bad Request", "missing request line"))?;
    if request_line.contains('\r') || request_line.contains('\n') {
        return Err(HttpResponse::error(
            400,
            "Bad Request",
            "bare CR/LF in request line",
        ));
    }
    let req_parts: Vec<&str> = request_line.split(' ').collect();
    if req_parts.len() != 3 || req_parts.iter().any(|p| p.is_empty()) {
        return Err(HttpResponse::error(
            400,
            "Bad Request",
            "malformed HTTP request line",
        ));
    }
    let method = req_parts[0].to_string();
    let target = req_parts[1];
    let version = req_parts[2];
    if !method.bytes().all(is_http_tchar)
        || target.bytes().any(|b| b.is_ascii_control() || b == b' ')
        || (version != "HTTP/1.1" && version != "HTTP/1.0")
    {
        return Err(HttpResponse::error(
            400,
            "Bad Request",
            "unsupported HTTP request line",
        ));
    }

    let mut content_length: Option<usize> = None;
    let mut authorization: Option<String> = None;
    for line in lines {
        if line.is_empty() {
            continue;
        }
        if line.contains('\r') || line.contains('\n') {
            return Err(HttpResponse::error(
                400,
                "Bad Request",
                "bare CR/LF in HTTP header",
            ));
        }
        let (name, value) = line
            .split_once(':')
            .ok_or_else(|| HttpResponse::error(400, "Bad Request", "malformed HTTP header"))?;
        if name.is_empty() || !name.bytes().all(is_http_tchar) {
            return Err(HttpResponse::error(
                400,
                "Bad Request",
                "invalid HTTP header name",
            ));
        }
        let name_lower = name.to_ascii_lowercase();
        let value = value.trim_matches(|c| c == ' ' || c == '\t');
        match name_lower.as_str() {
            "transfer-encoding" => {
                return Err(HttpResponse::error(
                    400,
                    "Bad Request",
                    "chunked or encoded request bodies are not supported",
                ));
            }
            "content-length" => {
                if content_length.is_some() {
                    return Err(HttpResponse::error(
                        400,
                        "Bad Request",
                        "duplicate Content-Length header",
                    ));
                }
                if value.is_empty() || !value.bytes().all(|b| b.is_ascii_digit()) {
                    return Err(HttpResponse::error(
                        400,
                        "Bad Request",
                        "invalid Content-Length",
                    ));
                }
                let len: usize = value.parse().map_err(|_| {
                    HttpResponse::error(400, "Bad Request", "invalid Content-Length")
                })?;
                if len > MAX_BODY_BYTES {
                    return Err(HttpResponse::error(
                        413,
                        "Payload Too Large",
                        "request body exceeds 4 KiB limit",
                    ));
                }
                content_length = Some(len);
            }
            "authorization" => {
                if authorization.is_some() {
                    return Err(HttpResponse::error(
                        400,
                        "Bad Request",
                        "duplicate Authorization header",
                    ));
                }
                authorization = Some(value.to_string());
            }
            _ => {}
        }
    }

    let body_len = content_length.unwrap_or(0);
    let mut body = buf[header_end + 4..].to_vec();
    if body.len() > body_len {
        return Err(HttpResponse::error(
            400,
            "Bad Request",
            "request body exceeds Content-Length",
        ));
    }
    while body.len() < body_len {
        let remaining = body_len - body.len();
        let to_read = remaining.min(chunk.len());
        let n = stream
            .read(&mut chunk[..to_read])
            .await
            .map_err(|_| HttpResponse::error(400, "Bad Request", "failed reading request body"))?;
        if n == 0 {
            return Err(HttpResponse::error(
                400,
                "Bad Request",
                "truncated request body",
            ));
        }
        body.extend_from_slice(&chunk[..n]);
    }

    let (path, query) = match target.split_once('?') {
        Some((p, q)) => (p.to_string(), Some(q.to_string())),
        None => (target.to_string(), None),
    };

    Ok(ParsedRequest {
        method,
        path,
        query,
        authorization,
        body,
    })
}

fn is_http_tchar(b: u8) -> bool {
    b.is_ascii_alphanumeric()
        || matches!(
            b,
            b'!' | b'#'
                | b'$'
                | b'%'
                | b'&'
                | b'\''
                | b'*'
                | b'+'
                | b'-'
                | b'.'
                | b'^'
                | b'_'
                | b'`'
                | b'|'
                | b'~'
        )
}

fn find_header_end(buf: &[u8]) -> Option<usize> {
    buf.windows(4).position(|w| w == b"\r\n\r\n")
}

async fn dispatch(req: ParsedRequest, state: &Arc<ServerState>) -> HttpResponse {
    let ha = state.ha.as_deref();
    let admin_token = state.admin_token.as_deref();
    match req.path.as_str() {
        "/metrics" => {
            if req.method != "GET" {
                return HttpResponse::error(405, "Method Not Allowed", "use GET /metrics");
            }
            let state = Arc::clone(state);
            match tokio::time::timeout(
                REQUEST_TIMEOUT,
                tokio::task::spawn_blocking(move || render_prometheus_metrics(&state)),
            )
            .await
            {
                Ok(Ok(body)) => HttpResponse::text(200, "OK", PROMETHEUS_CONTENT_TYPE, body),
                Ok(Err(_)) => HttpResponse::error(
                    500,
                    "Internal Server Error",
                    "metrics snapshot task failed",
                ),
                Err(_) => {
                    HttpResponse::error(503, "Service Unavailable", "timed out collecting metrics")
                }
            }
        }
        "/healthz" => {
            if req.method != "GET" {
                return HttpResponse::error(405, "Method Not Allowed", "use GET /healthz");
            }
            match ha {
                None => {
                    HttpResponse::json(200, "OK", &json!({ "status": "ok", "mode": "standalone" }))
                }
                Some(coord) => {
                    let st = coord.status();
                    let (http_code, reason, status_label) = match st.role {
                        HaRole::Primary if st.degraded_s3_wal => (200, "OK", "degraded"),
                        HaRole::Primary | HaRole::Standby => (200, "OK", "ok"),
                        HaRole::Starting => (200, "OK", "starting"),
                        HaRole::Fenced => (200, "OK", "fenced"),
                        HaRole::Stopped => (503, "Service Unavailable", "stopped"),
                    };
                    HttpResponse::json(
                        http_code,
                        reason,
                        &json!({
                            "status": status_label,
                            "mode": "ha",
                            "node_id": st.node_id,
                            "cluster_id": st.cluster_id,
                            "role": st.role,
                            "term": st.term,
                            "degraded_s3_wal": st.degraded_s3_wal,
                        }),
                    )
                }
            }
        }
        "/readyz" => {
            if req.method != "GET" {
                return HttpResponse::error(405, "Method Not Allowed", "use GET /readyz");
            }
            let want_role = parse_query_param(req.query.as_deref(), "role");
            match ha {
                None => {
                    if let Some(r) = want_role
                        && r != "primary"
                        && r != "any"
                    {
                        return HttpResponse::error(
                            400,
                            "Bad Request",
                            "invalid role query parameter",
                        );
                    }
                    HttpResponse::json(200, "OK", &json!({ "ready": true, "mode": "standalone" }))
                }
                Some(coord) => {
                    let st = coord.status();
                    let ready = match want_role {
                        None | Some("primary") => st.role == HaRole::Primary,
                        Some("standby") => st.role == HaRole::Standby,
                        Some("any") => matches!(st.role, HaRole::Primary | HaRole::Standby),
                        Some(_) => {
                            return HttpResponse::error(
                                400,
                                "Bad Request",
                                "invalid role parameter (expected primary, standby, or any)",
                            );
                        }
                    };
                    let (code, reason) = if ready {
                        (200, "OK")
                    } else {
                        (503, "Service Unavailable")
                    };
                    HttpResponse::json(
                        code,
                        reason,
                        &json!({
                            "ready": ready,
                            "mode": "ha",
                            "node_id": st.node_id,
                            "cluster_id": st.cluster_id,
                            "role": st.role,
                            "term": st.term,
                            "primary_id": st.primary_id,
                            "primary_pg_addr": st.primary_pg_addr,
                            "degraded_s3_wal": st.degraded_s3_wal,
                        }),
                    )
                }
            }
        }
        "/ha/status" => {
            if req.method != "GET" {
                return HttpResponse::error(405, "Method Not Allowed", "use GET /ha/status");
            }
            match ha {
                Some(coord) => HttpResponse::json(200, "OK", &coord.status()),
                None => HttpResponse::error(404, "Not Found", "HA coordinator is not enabled"),
            }
        }
        "/ha/step-down" => {
            if req.method != "POST" {
                return HttpResponse::error(405, "Method Not Allowed", "use POST /ha/step-down");
            }
            if let Err(resp) = verify_admin_auth(admin_token, req.authorization.as_deref()) {
                return resp;
            }
            let Some(coord) = ha else {
                return HttpResponse::error(404, "Not Found", "HA coordinator is not enabled");
            };
            let timeout_ms = if req.body.is_empty() {
                DEFAULT_STEP_DOWN_TIMEOUT_MS
            } else {
                match serde_json::from_slice::<StepDownBody>(&req.body) {
                    Ok(parsed) => parsed
                        .timeout_ms
                        .unwrap_or(DEFAULT_STEP_DOWN_TIMEOUT_MS)
                        .clamp(MIN_STEP_DOWN_TIMEOUT_MS, MAX_STEP_DOWN_TIMEOUT_MS),
                    Err(_) => {
                        return HttpResponse::error(
                            400,
                            "Bad Request",
                            "invalid JSON body for /ha/step-down",
                        );
                    }
                }
            };
            match coord.step_down(Duration::from_millis(timeout_ms)).await {
                Ok(handed_off_lsn) => HttpResponse::json(
                    200,
                    "OK",
                    &json!({
                        "ok": true,
                        "handed_off_lsn": handed_off_lsn,
                        "status": coord.status(),
                    }),
                ),
                Err(err) => ha_action_error(err),
            }
        }
        "/ha/promote" => {
            if req.method != "POST" {
                return HttpResponse::error(405, "Method Not Allowed", "use POST /ha/promote");
            }
            if let Err(resp) = verify_admin_auth(admin_token, req.authorization.as_deref()) {
                return resp;
            }
            let Some(coord) = ha else {
                return HttpResponse::error(404, "Not Found", "HA coordinator is not enabled");
            };
            let force = if req.body.is_empty() {
                parse_query_param(req.query.as_deref(), "force") == Some("true")
            } else {
                match serde_json::from_slice::<PromoteBody>(&req.body) {
                    Ok(parsed) => parsed.force,
                    Err(_) => {
                        return HttpResponse::error(
                            400,
                            "Bad Request",
                            "invalid JSON body for /ha/promote",
                        );
                    }
                }
            };
            match tokio::time::timeout(
                Duration::from_millis(MAX_STEP_DOWN_TIMEOUT_MS),
                coord.promote(force),
            )
            .await
            {
                Ok(Ok(term)) => HttpResponse::json(
                    200,
                    "OK",
                    &json!({
                        "ok": true,
                        "term": term,
                        "status": coord.status(),
                    }),
                ),
                Ok(Err(err)) => ha_action_error(err),
                Err(_) => HttpResponse::error(
                    504,
                    "Gateway Timeout",
                    "promotion timed out waiting for ConfigStore/store",
                ),
            }
        }
        _ => HttpResponse::error(404, "Not Found", "unknown endpoint"),
    }
}

fn is_internal_branch(name: &str) -> bool {
    let trimmed = name.trim();
    INTERNAL_BRANCH_PREFIXES.iter().any(|prefix| {
        trimmed
            .get(..prefix.len())
            .is_some_and(|head| head.eq_ignore_ascii_case(prefix))
    })
}

fn finite_non_negative(value: f64) -> f64 {
    if value.is_finite() && value >= 0.0 {
        value
    } else {
        0.0
    }
}

fn render_prometheus_metrics(state: &ServerState) -> String {
    let mut out = String::with_capacity(2048);

    // 1. Server / process metrics
    let uptime_secs = finite_non_negative(state.started_at.elapsed().as_secs_f64());
    let _ = writeln!(
        out,
        "# HELP kvistdb_up Whether the kvistdb HTTP endpoint is up (1 = up)."
    );
    let _ = writeln!(out, "# TYPE kvistdb_up gauge");
    let _ = writeln!(out, "kvistdb_up 1");

    let _ = writeln!(
        out,
        "# HELP kvistdb_uptime_seconds Seconds since the kvistdb HTTP server started."
    );
    let _ = writeln!(out, "# TYPE kvistdb_uptime_seconds gauge");
    let _ = writeln!(out, "kvistdb_uptime_seconds {uptime_secs:.3}");

    let _ = writeln!(
        out,
        "# HELP kvistdb_ha_enabled Whether PacificA high availability is enabled (1 = enabled, 0 = standalone)."
    );
    let _ = writeln!(out, "# TYPE kvistdb_ha_enabled gauge");
    let _ = writeln!(out, "kvistdb_ha_enabled {}", u8::from(state.ha.is_some()));

    // 2. HA coordinator metrics (run on blocking pool because HaCoordinator::status reads current_lsn)
    if let Some(coord) = state.ha.as_deref() {
        let st = coord.status();
        let _ = writeln!(
            out,
            "# HELP kvistdb_ha_role Current PacificA HA role (1 for active role, 0 for others)."
        );
        let _ = writeln!(out, "# TYPE kvistdb_ha_role gauge");
        for (label, role) in [
            ("starting", HaRole::Starting),
            ("primary", HaRole::Primary),
            ("standby", HaRole::Standby),
            ("fenced", HaRole::Fenced),
            ("stopped", HaRole::Stopped),
        ] {
            let _ = writeln!(
                out,
                "kvistdb_ha_role{{role=\"{label}\"}} {}",
                u8::from(st.role == role)
            );
        }

        let _ = writeln!(out, "# HELP kvistdb_ha_term Current PacificA HA term.");
        let _ = writeln!(out, "# TYPE kvistdb_ha_term gauge");
        let _ = writeln!(out, "kvistdb_ha_term {}", st.term);

        let _ = writeln!(
            out,
            "# HELP kvistdb_ha_in_recovery Whether the node is in recovery and rejecting writes (1 = in recovery, 0 = primary read-write)."
        );
        let _ = writeln!(out, "# TYPE kvistdb_ha_in_recovery gauge");
        let _ = writeln!(
            out,
            "kvistdb_ha_in_recovery {}",
            u8::from(st.role != HaRole::Primary)
        );

        let _ = writeln!(
            out,
            "# HELP kvistdb_ha_degraded_s3_wal Whether the node is operating in degraded s3-wal-fallback mode (1 = degraded, 0 = normal)."
        );
        let _ = writeln!(out, "# TYPE kvistdb_ha_degraded_s3_wal gauge");
        let _ = writeln!(
            out,
            "kvistdb_ha_degraded_s3_wal {}",
            u8::from(st.degraded_s3_wal)
        );

        let lease_remaining_secs = finite_non_negative(st.lease_remaining_ms as f64 / 1000.0);
        let _ = writeln!(
            out,
            "# HELP kvistdb_ha_lease_remaining_seconds Remaining safe primary lease duration in seconds (0 when not primary or expired)."
        );
        let _ = writeln!(out, "# TYPE kvistdb_ha_lease_remaining_seconds gauge");
        let _ = writeln!(
            out,
            "kvistdb_ha_lease_remaining_seconds {lease_remaining_secs:.3}"
        );

        let _ = writeln!(
            out,
            "# HELP kvistdb_ha_local_lsn Highest WAL LSN observed locally on this node."
        );
        let _ = writeln!(out, "# TYPE kvistdb_ha_local_lsn gauge");
        let _ = writeln!(out, "kvistdb_ha_local_lsn {}", st.local_lsn);

        let _ = writeln!(
            out,
            "# HELP kvistdb_ha_standby_caught_up_lsn Highest WAL LSN durably acknowledged by the standby."
        );
        let _ = writeln!(out, "# TYPE kvistdb_ha_standby_caught_up_lsn gauge");
        let _ = writeln!(
            out,
            "kvistdb_ha_standby_caught_up_lsn {}",
            st.standby_caught_up_lsn
        );

        let standby_lag = if st.role == HaRole::Primary {
            st.local_lsn.saturating_sub(st.standby_caught_up_lsn)
        } else {
            0
        };
        let _ = writeln!(
            out,
            "# HELP kvistdb_ha_standby_lag_lsn Unacknowledged WAL record LSN lag between primary local_lsn and standby_caught_up_lsn."
        );
        let _ = writeln!(out, "# TYPE kvistdb_ha_standby_lag_lsn gauge");
        let _ = writeln!(out, "kvistdb_ha_standby_lag_lsn {standby_lag}");

        let _ = writeln!(
            out,
            "# HELP kvistdb_ha_s3_wal_durable_lsn Highest WAL LSN durably uploaded to S3 WAL fallback."
        );
        let _ = writeln!(out, "# TYPE kvistdb_ha_s3_wal_durable_lsn gauge");
        let _ = writeln!(
            out,
            "kvistdb_ha_s3_wal_durable_lsn {}",
            st.s3_wal_durable_lsn
        );

        let s3_wal_lag = if st.role == HaRole::Primary && st.degraded_s3_wal {
            st.local_lsn.saturating_sub(st.s3_wal_durable_lsn)
        } else {
            0
        };
        let _ = writeln!(
            out,
            "# HELP kvistdb_ha_s3_wal_lag_lsn Unuploaded WAL record LSN lag between primary local_lsn and s3_wal_durable_lsn while s3-wal-fallback is active."
        );
        let _ = writeln!(out, "# TYPE kvistdb_ha_s3_wal_lag_lsn gauge");
        let _ = writeln!(out, "kvistdb_ha_s3_wal_lag_lsn {s3_wal_lag}");
    }

    // 3. Store metrics (dag.read() + lock-free atomics only)
    let transient_store = if state.store.is_some() {
        None
    } else {
        state.ha.as_deref().and_then(HaCoordinator::store)
    };
    if let Some(store) = state.store.as_ref().or(transient_store.as_ref()) {
        let user_branches = store
            .list_branches()
            .into_iter()
            .filter(|b| !is_internal_branch(&b.name))
            .count();
        let snapshots = store.list_snapshots().len();
        let commits = store.total_commit_count();
        let page_read_ewma_secs = finite_non_negative(store.page_read_ewma_ns() as f64 / 1e9);
        let throttled_protected = u8::from(store.would_throttle(WriteTier::Protected));
        let throttled_standard = u8::from(store.would_throttle(WriteTier::Standard));

        let _ = writeln!(
            out,
            "# HELP kvistdb_branches_total Number of user branches in the local store (excluding internal staging branches)."
        );
        let _ = writeln!(out, "# TYPE kvistdb_branches_total gauge");
        let _ = writeln!(out, "kvistdb_branches_total {user_branches}");

        let _ = writeln!(
            out,
            "# HELP kvistdb_snapshots_total Number of named snapshots in the local store."
        );
        let _ = writeln!(out, "# TYPE kvistdb_snapshots_total gauge");
        let _ = writeln!(out, "kvistdb_snapshots_total {snapshots}");

        let _ = writeln!(
            out,
            "# HELP kvistdb_commits_total Total number of commits currently retained in the Commit DAG."
        );
        let _ = writeln!(out, "# TYPE kvistdb_commits_total gauge");
        let _ = writeln!(out, "kvistdb_commits_total {commits}");

        let _ = writeln!(
            out,
            "# HELP kvistdb_page_read_ewma_seconds Exponential moving average of cold data-page read latency in seconds."
        );
        let _ = writeln!(out, "# TYPE kvistdb_page_read_ewma_seconds gauge");
        let _ = writeln!(
            out,
            "kvistdb_page_read_ewma_seconds {page_read_ewma_secs:.9}"
        );

        let _ = writeln!(
            out,
            "# HELP kvistdb_writeback_throttled Whether dirty-page writeback backpressure is currently active by write tier (1 = throttled, 0 = clear)."
        );
        let _ = writeln!(out, "# TYPE kvistdb_writeback_throttled gauge");
        let _ = writeln!(
            out,
            "kvistdb_writeback_throttled{{tier=\"protected\"}} {throttled_protected}"
        );
        let _ = writeln!(
            out,
            "kvistdb_writeback_throttled{{tier=\"standard\"}} {throttled_standard}"
        );
    }

    // 4. Query admission QoS metrics (lock-free atomic snapshot)
    if let Some(admission) = state.admission.as_deref() {
        let adm = admission.stats();
        let _ = writeln!(
            out,
            "# HELP kvistdb_admission_protected_active Currently executing protected-branch queries."
        );
        let _ = writeln!(out, "# TYPE kvistdb_admission_protected_active gauge");
        let _ = writeln!(
            out,
            "kvistdb_admission_protected_active {}",
            adm.protected_active
        );

        let _ = writeln!(
            out,
            "# HELP kvistdb_admission_standard_active Currently executing standard-branch admitted queries."
        );
        let _ = writeln!(out, "# TYPE kvistdb_admission_standard_active gauge");
        let _ = writeln!(
            out,
            "kvistdb_admission_standard_active {}",
            adm.standard_active
        );

        let _ = writeln!(
            out,
            "# HELP kvistdb_admission_standard_queued Standard-branch queries currently queued in async admission."
        );
        let _ = writeln!(out, "# TYPE kvistdb_admission_standard_queued gauge");
        let _ = writeln!(
            out,
            "kvistdb_admission_standard_queued {}",
            adm.standard_queued
        );

        let _ = writeln!(
            out,
            "# HELP kvistdb_admission_standard_throttled_total Cumulative standard-branch queries queued by admission."
        );
        let _ = writeln!(
            out,
            "# TYPE kvistdb_admission_standard_throttled_total counter"
        );
        let _ = writeln!(
            out,
            "kvistdb_admission_standard_throttled_total {}",
            adm.standard_throttled_total
        );

        let _ = writeln!(
            out,
            "# HELP kvistdb_admission_lock_bypass_total Cumulative standard-branch queries that bypassed queuing as lock-holders."
        );
        let _ = writeln!(out, "# TYPE kvistdb_admission_lock_bypass_total counter");
        let _ = writeln!(
            out,
            "kvistdb_admission_lock_bypass_total {}",
            adm.lock_bypass_total
        );
    }

    // 5. Query memory budget & OOM shedding metrics (lock-free atomic snapshot)
    if let Some(memory_budget) = state.memory_budget.as_deref() {
        let mem = memory_budget.stats();
        let _ = writeln!(
            out,
            "# HELP kvistdb_query_memory_bytes Current tracked query memory bytes by branch tier."
        );
        let _ = writeln!(out, "# TYPE kvistdb_query_memory_bytes gauge");
        let _ = writeln!(
            out,
            "kvistdb_query_memory_bytes{{tier=\"protected\"}} {}",
            mem.protected_used_bytes
        );
        let _ = writeln!(
            out,
            "kvistdb_query_memory_bytes{{tier=\"standard\"}} {}",
            mem.standard_used_bytes
        );

        let _ = writeln!(
            out,
            "# HELP kvistdb_query_memory_peak_bytes High-water mark of tracked query memory in bytes."
        );
        let _ = writeln!(out, "# TYPE kvistdb_query_memory_peak_bytes gauge");
        let _ = writeln!(
            out,
            "kvistdb_query_memory_peak_bytes {}",
            mem.peak_used_bytes
        );

        let _ = writeln!(
            out,
            "# HELP kvistdb_query_memory_limit_bytes Configured global query memory limit in bytes (0 = unlimited)."
        );
        let _ = writeln!(out, "# TYPE kvistdb_query_memory_limit_bytes gauge");
        let _ = writeln!(out, "kvistdb_query_memory_limit_bytes {}", mem.limit_bytes);

        let _ = writeln!(
            out,
            "# HELP kvistdb_query_oom_rejected_total Cumulative SQLSTATE 53200 out-of-memory rejections by branch tier."
        );
        let _ = writeln!(out, "# TYPE kvistdb_query_oom_rejected_total counter");
        let _ = writeln!(
            out,
            "kvistdb_query_oom_rejected_total{{tier=\"protected\"}} {}",
            mem.oom_rejected_protected_total
        );
        let _ = writeln!(
            out,
            "kvistdb_query_oom_rejected_total{{tier=\"standard\"}} {}",
            mem.oom_rejected_standard_total
        );

        let _ = writeln!(
            out,
            "# HELP kvistdb_standard_memory_shed_total Cumulative standard-branch queries shed under global query memory pressure."
        );
        let _ = writeln!(out, "# TYPE kvistdb_standard_memory_shed_total counter");
        let _ = writeln!(
            out,
            "kvistdb_standard_memory_shed_total {}",
            mem.standard_shed_total
        );
    }

    out
}

fn parse_query_param<'a>(query: Option<&'a str>, key: &str) -> Option<&'a str> {
    query?.split('&').find_map(|pair| {
        let (k, v) = pair.split_once('=')?;
        (k == key).then_some(v)
    })
}

fn verify_admin_auth(
    expected_token: Option<&str>,
    auth_header: Option<&str>,
) -> Result<(), HttpResponse> {
    let Some(expected) = expected_token.filter(|t| !t.is_empty()) else {
        return Err(HttpResponse::error(
            403,
            "Forbidden",
            "HA admin actions are disabled; configure KVIST_ADMIN_TOKEN to enable them",
        ));
    };
    let provided = auth_header
        .and_then(|h| {
            let (scheme, token) = h.split_once(' ')?;
            scheme
                .eq_ignore_ascii_case("bearer")
                .then_some(token.trim())
        })
        .filter(|t| !t.is_empty());

    match provided {
        Some(token) if constant_time_token_eq(expected, token) => Ok(()),
        _ => Err(HttpResponse::error(401, "Unauthorized", "unauthorized")),
    }
}

fn constant_time_token_eq(expected: &str, provided: &str) -> bool {
    let a = Sha256::digest(expected.as_bytes());
    let b = Sha256::digest(provided.as_bytes());
    let mut diff = 0u8;
    for (x, y) in a.iter().zip(b.iter()) {
        diff |= x ^ y;
    }
    diff == 0
}

fn ha_action_error(err: io::Error) -> HttpResponse {
    match err.kind() {
        io::ErrorKind::InvalidInput
        | io::ErrorKind::PermissionDenied
        | io::ErrorKind::AlreadyExists
        | io::ErrorKind::WouldBlock => HttpResponse::error(409, "Conflict", err.to_string()),
        _ => HttpResponse::error(503, "Service Unavailable", err.to_string()),
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn constant_time_token_comparison_matches_exact_only() {
        assert!(constant_time_token_eq(
            "secret-token-123",
            "secret-token-123"
        ));
        assert!(!constant_time_token_eq(
            "secret-token-123",
            "secret-token-124"
        ));
        assert!(!constant_time_token_eq("secret-token-123", ""));
        assert!(!constant_time_token_eq(
            "secret-token-123",
            "secret-token-1234"
        ));
    }

    #[test]
    fn admin_auth_fails_closed_when_token_unset() {
        let err = verify_admin_auth(None, Some("Bearer anything")).unwrap_err();
        assert_eq!(err.status, 403);
        let err = verify_admin_auth(Some("tok"), None).unwrap_err();
        assert_eq!(err.status, 401);
        let err = verify_admin_auth(Some("tok"), Some("Bearer wrong")).unwrap_err();
        assert_eq!(err.status, 401);
        assert!(verify_admin_auth(Some("tok"), Some("Bearer tok")).is_ok());
        assert!(verify_admin_auth(Some("tok"), Some("bearer tok")).is_ok());
    }

    #[test]
    fn active_lease_error_maps_to_http_conflict() {
        let resp = ha_action_error(io::Error::new(
            io::ErrorKind::WouldBlock,
            "primary lease has not expired (4000 ms remaining)",
        ));
        assert_eq!(resp.status, 409);
        assert_eq!(resp.reason, "Conflict");
    }

    #[tokio::test]
    async fn http_parser_rejects_smuggling_and_malformed_framing() {
        let srv = HaHttpServer::bind("127.0.0.1:0".parse().unwrap(), None, Some("tok".into()))
            .await
            .unwrap();
        let addr = srv.local_addr().unwrap();
        let (stop_tx, stop_rx) = watch::channel(false);
        let task = tokio::spawn(srv.serve(stop_rx));

        for raw in [
            "GET /healthz HTTP/1.1\r\nX-A: b\nTransfer-Encoding: chunked\r\n\r\n",
            "GET /healthz HTTP/1.1\r\nContent-Length : 0\r\n\r\n",
            "POST /ha/step-down HTTP/1.1\r\nContent-Length: +2\r\n\r\n{}",
            "POST /ha/step-down HTTP/1.1\r\nContent-Length: 2\r\n\r\n{}extra",
            "GET  /healthz HTTP/1.1\r\n\r\n",
        ] {
            let mut s = TcpStream::connect(addr).await.unwrap();
            s.write_all(raw.as_bytes()).await.unwrap();
            let mut resp = String::new();
            s.read_to_string(&mut resp).await.unwrap();
            assert!(
                resp.starts_with("HTTP/1.1 400 "),
                "expected 400 for {raw:?}, got {resp:?}"
            );
        }

        let _ = stop_tx.send(true);
        task.await.unwrap();
    }

    #[tokio::test]
    async fn metrics_endpoint_standalone_content_type_methods_and_sources() {
        use kvist_store::{SimClock, SimIo, StoreConfig};

        let store = KvistStore::open_with_io(
            Arc::new(SimIo::new()),
            Arc::new(SimIo::new()),
            Arc::new(SimClock::new(1_700_000_000_000)),
            StoreConfig::default(),
        )
        .unwrap();
        store.create_branch("feature-1", "main").unwrap();
        store.create_branch("_restore_stage_tmp", "main").unwrap();
        store.create_branch("__kvist_mask_tmp", "main").unwrap();
        store.create_branch("__KVIST_MASK_UPPER", "main").unwrap();
        store.create_snapshot("snap-1", "main").unwrap();

        let admission = Arc::new(QueryAdmission::default());
        let _prot = admission.acquire_protected();
        let _bypass = admission.acquire_lock_bypass();
        let memory_budget = Arc::new(GlobalMemoryBudget::new(64 * 1024 * 1024));

        let secret = "super-secret-admin-token-never-in-metrics";
        let srv = HaHttpServer::bind("127.0.0.1:0".parse().unwrap(), None, Some(secret.into()))
            .await
            .unwrap()
            .with_store(store)
            .with_admission(Arc::clone(&admission))
            .with_memory_budget(Arc::clone(&memory_budget));
        let addr = srv.local_addr().unwrap();
        let (stop_tx, stop_rx) = watch::channel(false);
        let task = tokio::spawn(srv.serve(stop_rx));

        // 1. GET /metrics without Authorization returns 200 with Prometheus Content-Type.
        let mut s = TcpStream::connect(addr).await.unwrap();
        s.write_all(b"GET /metrics HTTP/1.1\r\nHost: localhost\r\n\r\n")
            .await
            .unwrap();
        let mut resp = String::new();
        s.read_to_string(&mut resp).await.unwrap();
        let (headers, body) = resp.split_once("\r\n\r\n").unwrap();
        assert!(headers.starts_with("HTTP/1.1 200 OK\r\n"), "{headers}");
        assert!(
            headers.contains("Content-Type: text/plain; version=0.0.4; charset=utf-8\r\n"),
            "{headers}"
        );
        assert!(!body.contains(secret), "admin token leaked in /metrics");
        assert!(body.contains("kvistdb_up 1\n"), "{body}");
        assert!(body.contains("kvistdb_ha_enabled 0\n"), "{body}");
        assert!(body.contains("kvistdb_uptime_seconds "), "{body}");
        assert!(
            !body.contains("kvistdb_ha_role"),
            "standalone mode must not emit HA metrics:\n{body}"
        );
        // `main` + `feature-1` = 2 user branches (staging prefixes excluded).
        assert!(body.contains("kvistdb_branches_total 2\n"), "{body}");
        assert!(body.contains("kvistdb_snapshots_total 1\n"), "{body}");
        assert!(body.contains("kvistdb_commits_total "), "{body}");
        assert!(body.contains("kvistdb_page_read_ewma_seconds "), "{body}");
        assert!(
            body.contains("kvistdb_writeback_throttled{tier=\"protected\"} 0\n"),
            "{body}"
        );
        assert!(
            body.contains("kvistdb_writeback_throttled{tier=\"standard\"} 0\n"),
            "{body}"
        );
        assert!(
            body.contains("kvistdb_admission_protected_active 1\n"),
            "{body}"
        );
        assert!(
            body.contains("kvistdb_admission_lock_bypass_total 1\n"),
            "{body}"
        );
        assert!(
            body.contains("kvistdb_query_memory_limit_bytes 67108864\n"),
            "{body}"
        );

        // 1b. Query strings on /metrics are tolerated.
        let mut s = TcpStream::connect(addr).await.unwrap();
        s.write_all(b"GET /metrics?foo=bar HTTP/1.1\r\nHost: localhost\r\n\r\n")
            .await
            .unwrap();
        let mut qresp = String::new();
        s.read_to_string(&mut qresp).await.unwrap();
        assert!(qresp.starts_with("HTTP/1.1 200 OK\r\n"), "{qresp}");
        assert!(qresp.contains("kvistdb_up 1\n"), "{qresp}");

        // 2. Non-GET methods on /metrics return 405 Method Not Allowed.
        for method in ["POST", "PUT", "DELETE"] {
            let mut s = TcpStream::connect(addr).await.unwrap();
            s.write_all(
                format!("{method} /metrics HTTP/1.1\r\nHost: localhost\r\n\r\n").as_bytes(),
            )
            .await
            .unwrap();
            let mut resp = String::new();
            s.read_to_string(&mut resp).await.unwrap();
            assert!(
                resp.starts_with("HTTP/1.1 405 Method Not Allowed\r\n"),
                "expected 405 for {method} /metrics, got: {resp:?}"
            );
        }

        let _ = stop_tx.send(true);
        task.await.unwrap();
    }
}
