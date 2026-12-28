use std::net::SocketAddr;
use std::path::{Path, PathBuf};
use std::pin::Pin;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::{Arc, RwLock};
use std::task::{Context, Poll};
use std::time::{Duration, Instant};

use async_trait::async_trait;
use chrono::Utc;
use dashmap::DashMap;
use kvist_core::{BranchLifecycleState, KvistError, Result};
use rustls::{ClientConfig, RootCertStore, ServerConfig};
use rustls_pki_types::pem::PemObject;
use rustls_pki_types::{CertificateDer, PrivateKeyDer, ServerName};
use sha2::{Digest, Sha256};
use socket2::{SockRef, TcpKeepalive};
use tokio::io::{AsyncRead, AsyncReadExt, AsyncWrite, AsyncWriteExt, DuplexStream, ReadBuf};
use tokio::net::{TcpListener, TcpStream};
use tokio::sync::{Notify, OwnedSemaphorePermit, Semaphore};
use tokio_rustls::{TlsAcceptor, TlsConnector};
use tokio_util::sync::CancellationToken;

use crate::protocol::{
    CancelRequest, HandshakeStep, KeySniffingStream, MAX_STARTUP_LEN, RouteResolution,
    encode_pg_error, read_handshake_step, reject_unknown_branch_scram, startup_with_branch_route,
    startup_with_client_addr,
};
use crate::router::{
    BranchRouteTable, ConnStart, RemotePrimaryTarget, RouteTarget, validate_ip,
    validate_remote_pg_addr,
};
use crate::sni::route_key_from_sni;

/// PostgreSQL v3 `SSLRequest` packet (length 8, code 80877103).
const PG_SSL_REQUEST: [u8; 8] = [0, 0, 0, 8, 0x04, 0xd2, 0x16, 0x2f];
/// Maximum backoff between transient remote-primary connect retries during failover.
const MAX_REMOTE_RETRY_BACKOFF: Duration = Duration::from_millis(250);

/// How long a client may take to notice that its session has ended. After that the proxy hangs up.
const LINGER: Duration = Duration::from_secs(3);

/// If a client takes no data for this long, look whether its session has ended.
const STALLED: Duration = Duration::from_secs(5);

/// How long a client may take to read the last answers of a session that has ended.
const LAST_ANSWERS: Duration = Duration::from_secs(30);

/// How long a client may take to say what it wants.
const HANDSHAKE: Duration = Duration::from_secs(10);

/// Instead of [`LINGER`] and [`HANDSHAKE`], once the server stops.
const LINGER_AT_STOP: Duration = Duration::from_millis(100);
pub(crate) const HANDSHAKE_AT_STOP: Duration = Duration::from_secs(1);

/// How long sessions that were told to end may take for it.
const GOODBYE: Duration = Duration::from_secs(2);

/// How many clients above `max_connections` are told why they are turned away, at the same time.
/// All others are just disconnected.
const MAX_REJECTIONS: usize = 64;

/// Optional TLS termination settings for PostgreSQL `SSLRequest` connections.
#[derive(Debug, Clone)]
pub struct ProxyTlsConfig {
    pub cert_path: PathBuf,
    pub key_path: PathBuf,
    /// When true, plaintext v3 `StartupMessage` without `SSLRequest` is rejected with SQLSTATE 28000.
    pub require_tls: bool,
    /// Optional base domain for SNI branch routing (e.g. `db.example.com` -> `pr-42.db.example.com`).
    pub sni_base_domain: Option<String>,
}

impl ProxyTlsConfig {
    pub fn load_acceptor(&self) -> Result<TlsAcceptor> {
        let (acceptor, _) = self.load_acceptor_with_fingerprint()?;
        Ok(acceptor)
    }

    pub(crate) fn load_acceptor_with_fingerprint(&self) -> Result<(TlsAcceptor, [u8; 32])> {
        let cert_bytes = std::fs::read(&self.cert_path).map_err(|e| {
            KvistError::Proxy(format!(
                "failed reading TLS cert {}: {e}",
                self.cert_path.display()
            ))
        })?;
        let key_bytes = std::fs::read(&self.key_path).map_err(|e| {
            KvistError::Proxy(format!(
                "failed reading TLS private key {}: {e}",
                self.key_path.display()
            ))
        })?;
        let fingerprint = fingerprint_pem_pair(&cert_bytes, &key_bytes);
        let acceptor = self.build_acceptor_from_bytes(&cert_bytes, &key_bytes)?;
        Ok((acceptor, fingerprint))
    }

    pub(crate) fn build_acceptor_from_bytes(
        &self,
        cert_bytes: &[u8],
        key_bytes: &[u8],
    ) -> Result<TlsAcceptor> {
        let certs: Vec<CertificateDer<'static>> = CertificateDer::pem_slice_iter(cert_bytes)
            .collect::<std::result::Result<Vec<_>, _>>()
            .map_err(|e| {
                KvistError::Proxy(format!(
                    "invalid PEM certificate in {}: {e}",
                    self.cert_path.display()
                ))
            })?;

        if certs.is_empty() {
            return Err(KvistError::Proxy(format!(
                "no certificates found in {}",
                self.cert_path.display()
            )));
        }

        let key = PrivateKeyDer::from_pem_slice(key_bytes).map_err(|e| {
            KvistError::Proxy(format!(
                "failed reading TLS private key {}: {e}",
                self.key_path.display()
            ))
        })?;

        #[allow(deprecated)]
        let provider = Arc::new(rustls::crypto::ring::default_provider());
        let server_cfg = ServerConfig::builder_with_provider(provider)
            .with_safe_default_protocol_versions()
            .map_err(|e| KvistError::Proxy(format!("TLS protocol config error: {e}")))?
            .with_no_client_auth()
            .with_single_cert(certs, key)
            .map_err(|e| KvistError::Proxy(format!("invalid TLS cert/key pair: {e}")))?;

        Ok(TlsAcceptor::from(Arc::new(server_cfg)))
    }
}

fn fingerprint_pem_pair(cert_bytes: &[u8], key_bytes: &[u8]) -> [u8; 32] {
    let mut hasher = Sha256::new();
    hasher.update((cert_bytes.len() as u64).to_le_bytes());
    hasher.update(cert_bytes);
    hasher.update((key_bytes.len() as u64).to_le_bytes());
    hasher.update(key_bytes);
    hasher.finalize().into()
}

#[derive(Debug, Clone)]
pub struct ProxyConfig {
    pub bind_addr: SocketAddr,
    /// Tier-1 scale-to-zero: freeze idle branch to 0% CPU (< 2ms wake). `None` disables Tier-1.
    pub freeze_after: Option<Duration>,
    /// Tier-2 scale-to-zero: cleanly stop idle branch to 0 MB RAM (~70ms wake). `None` disables Tier-2.
    pub stop_after: Option<Duration>,
    pub idle_check_interval: Duration,
    /// Optional TLS termination on PostgreSQL `SSLRequest`.
    pub tls: Option<ProxyTlsConfig>,
    /// Periodic interval to check TLS cert/key files for live certificate rotation.
    /// Set to `Duration::ZERO` to disable periodic checks (`SIGHUP` still triggers reload on Unix).
    pub tls_reload_interval: Duration,
    /// Maximum concurrent TCP connections accepted by the proxy globally.
    pub max_connections: usize,
    /// Maximum concurrent TCP connections allowed to a single branch.
    pub max_connections_per_branch: usize,
    /// On shutdown, how long transactions and running queries may take to finish.
    pub drain_timeout: Duration,
    /// When true (default), unknown branch routes run a dummy SCRAM-SHA-256 handshake and reject
    /// with SQLSTATE `28P01` so clients cannot enumerate existing branches.
    pub require_branch_auth: bool,
}

impl Default for ProxyConfig {
    fn default() -> Self {
        Self {
            bind_addr: "127.0.0.1:54320".parse().unwrap(),
            freeze_after: Some(Duration::from_secs(60)),
            stop_after: Some(Duration::from_secs(300)),
            idle_check_interval: Duration::from_secs(5),
            tls: None,
            tls_reload_interval: Duration::from_secs(30),
            max_connections: 1024,
            max_connections_per_branch: 256,
            drain_timeout: Duration::from_secs(5),
            require_branch_auth: true,
        }
    }
}

#[derive(Debug, Clone)]
pub struct WakeOutcome {
    pub wake_ms: f64,
    pub was_frozen: bool,
}

/// Callback interface implemented by the control plane / engine to connect to, wake, freeze, and
/// stop branches.
#[async_trait]
pub trait BranchLifecycleController: Send + Sync {
    /// Open a connection to the Postgres server of a branch, which runs in this process. Fails if
    /// the branch is not running.
    fn connect_branch(&self, branch_id: &str) -> Result<DuplexStream>;
    async fn wake_branch(&self, branch_id: &str) -> Result<WakeOutcome>;
    async fn freeze_branch(&self, branch_id: &str) -> Result<()>;
    async fn stop_branch(&self, branch_id: &str) -> Result<()>;
    /// The server stops: end every session of a client as soon as it is idle.
    fn start_drain(&self) {}
    /// End the sessions that are left.
    fn end_sessions(&self) {}
}

/// Configuration for forwarding PostgreSQL wire sessions to a remote primary during HA failover.
#[derive(Clone)]
pub struct RemoteForwardConfig {
    /// Timeout for a single TCP + optional upstream TLS handshake attempt.
    pub connect_timeout: Duration,
    /// Total retry budget when a remote primary is briefly unreachable during failover.
    pub retry_window: Duration,
    /// Initial backoff between retry attempts (exponentially doubles up to 250ms).
    pub retry_initial_backoff: Duration,
    /// Optional allowlist of permitted remote primary `host:port` endpoints (SSRF defense).
    /// When `Some`, forwarding to any endpoint not in this list is refused with SQLSTATE `08006`.
    pub allowed_primaries: Option<Vec<String>>,
    /// Optional verified `rustls::ClientConfig` used when a [`RemotePrimaryTarget`] sets `use_tls = true`.
    pub upstream_tls: Option<Arc<ClientConfig>>,
}

impl std::fmt::Debug for RemoteForwardConfig {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("RemoteForwardConfig")
            .field("connect_timeout", &self.connect_timeout)
            .field("retry_window", &self.retry_window)
            .field("retry_initial_backoff", &self.retry_initial_backoff)
            .field("allowed_primaries", &self.allowed_primaries)
            .field("upstream_tls", &self.upstream_tls.is_some())
            .finish()
    }
}

impl Default for RemoteForwardConfig {
    fn default() -> Self {
        Self {
            connect_timeout: Duration::from_secs(3),
            retry_window: Duration::from_secs(2),
            retry_initial_backoff: Duration::from_millis(50),
            allowed_primaries: None,
            upstream_tls: None,
        }
    }
}

impl RemoteForwardConfig {
    /// Restrict remote-primary forwarding to an explicit allowlist of `host:port` endpoints.
    pub fn with_allowed_primaries(mut self, primaries: Vec<String>) -> Self {
        self.allowed_primaries = Some(primaries);
        self
    }

    /// Supply a custom `rustls::ClientConfig` for verified upstream TLS connections.
    pub fn with_upstream_tls(mut self, cfg: Arc<ClientConfig>) -> Self {
        self.upstream_tls = Some(cfg);
        self
    }

    /// Build a verified `rustls::ClientConfig` trusting PEM-encoded CA certificate(s).
    pub fn with_upstream_ca_pem(mut self, ca_pem: &[u8]) -> Result<Self> {
        let certs: Vec<CertificateDer<'static>> = CertificateDer::pem_slice_iter(ca_pem)
            .collect::<std::result::Result<Vec<_>, _>>()
            .map_err(|e| KvistError::Proxy(format!("invalid upstream CA PEM: {e}")))?;
        if certs.is_empty() {
            return Err(KvistError::Proxy(
                "no certificates found in upstream CA PEM".into(),
            ));
        }
        let mut roots = RootCertStore::empty();
        for cert in certs {
            roots
                .add(cert)
                .map_err(|e| KvistError::Proxy(format!("invalid upstream CA cert: {e}")))?;
        }
        #[allow(deprecated)]
        let provider = Arc::new(rustls::crypto::ring::default_provider());
        let client_cfg = ClientConfig::builder_with_provider(provider)
            .with_safe_default_protocol_versions()
            .map_err(|e| KvistError::Proxy(format!("upstream TLS protocol config error: {e}")))?
            .with_root_certificates(roots)
            .with_no_client_auth();
        self.upstream_tls = Some(Arc::new(client_cfg));
        Ok(self)
    }

    /// Load PEM-encoded CA certificate(s) from disk for verified upstream TLS connections.
    pub fn with_upstream_ca_path(self, path: &Path) -> Result<Self> {
        let pem = std::fs::read(path).map_err(|e| {
            KvistError::Proxy(format!(
                "failed reading upstream CA {}: {e}",
                path.display()
            ))
        })?;
        self.with_upstream_ca_pem(&pem)
    }
}

#[derive(Clone)]
enum CancelTarget {
    Local { branch_id: String },
    Remote { target: RemotePrimaryTarget },
}

struct SharedProxyRuntime {
    routes: Arc<BranchRouteTable>,
    controller: Arc<dyn BranchLifecycleController>,
    /// Maps `(backend_pid, secret_key) -> cancel target` for `CancelRequest` forwarding.
    cancel_keys: DashMap<(i32, i32), CancelTarget>,
    tls_acceptor: Option<Arc<RwLock<TlsAcceptor>>>,
    require_tls: bool,
    sni_base_domain: Option<String>,
    remote_forward: RemoteForwardConfig,
    local_listen_addr: Option<SocketAddr>,
    global_semaphore: Arc<Semaphore>,
    max_connections_per_branch: usize,
    require_branch_auth: bool,
    in_flight: AtomicUsize,
    drain_notify: Notify,
    stopping: CancellationToken,
    /// Cancelled after `drain_timeout` expires so remote-forwarded sessions never leak tasks/FDs.
    force_close: CancellationToken,
}

impl SharedProxyRuntime {
    async fn no_connections(&self) {
        loop {
            // Listen before looking, or the last connection can end in between.
            let mut ended = std::pin::pin!(self.drain_notify.notified());
            ended.as_mut().enable();
            if self.in_flight.load(Ordering::SeqCst) == 0 {
                return;
            }
            ended.await;
        }
    }

    /// Part of a handshake, which the client has to finish in time.
    async fn in_time<T>(&self, step: impl Future<Output = T>) -> Option<T> {
        tokio::select! {
            biased;
            done = step => Some(done),
            () = time_up(HANDSHAKE, &self.stopping, HANDSHAKE_AT_STOP) => None,
        }
    }
}

/// Resolves after `limit`, or already `at_stop` after the server began to stop.
pub(crate) async fn time_up(limit: Duration, stopping: &CancellationToken, at_stop: Duration) {
    tokio::select! {
        () = tokio::time::sleep(limit) => {}
        () = async {
            stopping.cancelled().await;
            tokio::time::sleep(at_stop).await;
        } => {}
    }
}

/// Single-port PostgreSQL wire-protocol proxy server.
pub struct ProxyServer {
    config: ProxyConfig,
    routes: Arc<BranchRouteTable>,
    controller: Arc<dyn BranchLifecycleController>,
    remote_forward: RemoteForwardConfig,
}

impl ProxyServer {
    pub fn new(
        config: ProxyConfig,
        routes: Arc<BranchRouteTable>,
        controller: Arc<dyn BranchLifecycleController>,
    ) -> Self {
        Self {
            config,
            routes,
            controller,
            remote_forward: RemoteForwardConfig::default(),
        }
    }

    /// Configure timeouts, failover retry window, allowlist, and upstream TLS for
    /// remote-primary forwarding.
    pub fn with_remote_forward(mut self, remote_forward: RemoteForwardConfig) -> Self {
        self.remote_forward = remote_forward;
        self
    }

    pub fn routes(&self) -> &Arc<BranchRouteTable> {
        &self.routes
    }

    /// Bind the TCP listener and serve it, see [`Self::serve_listener`].
    pub async fn run(&self, shutdown: CancellationToken) -> Result<SocketAddr> {
        let listener = TcpListener::bind(self.config.bind_addr)
            .await
            .map_err(|e| {
                KvistError::Proxy(format!(
                    "failed to bind Postgres proxy on {}: {e}",
                    self.config.bind_addr
                ))
            })?;
        let local_addr = listener.local_addr()?;
        tracing::info!(
            %local_addr,
            tls = self.config.tls.is_some(),
            max_connections = self.config.max_connections,
            "kvist postgres wire proxy listening"
        );

        self.serve_listener(listener, shutdown).await?;
        Ok(local_addr)
    }

    /// Run accept + idle reaper loops until `shutdown` fires. Then close the listener, and return
    /// once the sessions have finished, or shortly after the drain timeout.
    pub async fn serve_listener(
        &self,
        listener: TcpListener,
        shutdown: CancellationToken,
    ) -> Result<()> {
        let (tls_acceptor, initial_tls_fp, require_tls, sni_base_domain) = match &self.config.tls {
            Some(tls_cfg) => {
                let (acceptor, fp) = tls_cfg.load_acceptor_with_fingerprint()?;
                (
                    Some(Arc::new(RwLock::new(acceptor))),
                    Some(fp),
                    tls_cfg.require_tls,
                    tls_cfg.sni_base_domain.clone(),
                )
            }
            None => (None, None, false, None),
        };

        if let (Some(tls_cfg), Some(acceptor_lock), Some(fp)) = (
            self.config.tls.clone(),
            tls_acceptor.clone(),
            initial_tls_fp,
        ) {
            // Register SIGHUP synchronously before entering the accept loop so signals arriving
            // right after startup cannot race with task scheduling.
            #[cfg(unix)]
            let sighup =
                tokio::signal::unix::signal(tokio::signal::unix::SignalKind::hangup()).ok();
            let reload_interval = self.config.tls_reload_interval;
            let reload_shutdown = shutdown.clone();
            tokio::spawn(async move {
                run_tls_reloader(
                    tls_cfg,
                    acceptor_lock,
                    fp,
                    reload_interval,
                    #[cfg(unix)]
                    sighup,
                    reload_shutdown,
                )
                .await;
            });
        }

        let local_listen_addr = listener.local_addr().ok();
        let force_close = CancellationToken::new();
        let runtime = Arc::new(SharedProxyRuntime {
            routes: Arc::clone(&self.routes),
            controller: Arc::clone(&self.controller),
            cancel_keys: DashMap::new(),
            tls_acceptor,
            require_tls,
            sni_base_domain,
            remote_forward: self.remote_forward.clone(),
            local_listen_addr,
            global_semaphore: Arc::new(Semaphore::new(self.config.max_connections.max(1))),
            max_connections_per_branch: self.config.max_connections_per_branch.max(1),
            require_branch_auth: self.config.require_branch_auth,
            in_flight: AtomicUsize::new(0),
            drain_notify: Notify::new(),
            stopping: shutdown.clone(),
            force_close: force_close.clone(),
        });
        let rejections = Arc::new(Semaphore::new(MAX_REJECTIONS));

        let reaper_routes = Arc::clone(&self.routes);
        let reaper_ctrl = Arc::clone(&self.controller);
        let reaper_cfg = self.config.clone();
        let reaper_shutdown = shutdown.clone();

        tokio::spawn(async move {
            run_idle_reaper(reaper_routes, reaper_ctrl, reaper_cfg, reaper_shutdown).await;
        });

        loop {
            tokio::select! {
                _ = shutdown.cancelled() => break,
                accepted = listener.accept() => {
                    match accepted {
                        Ok((mut stream, peer)) => {
                            let Ok(permit) = Arc::clone(&runtime.global_semaphore).try_acquire_owned() else {
                                tracing::warn!(%peer, "proxy rejected connection: global max_connections reached");
                                let Ok(rejection) = Arc::clone(&rejections).try_acquire_owned() else {
                                    continue;
                                };
                                tokio::spawn(async move {
                                    let _rejection = rejection;
                                    let _ = reject_before_startup(
                                        &mut stream,
                                        "53300",
                                        "Kvist proxy max_connections limit reached. Try again shortly.",
                                    )
                                    .await;
                                });
                                continue;
                            };

                            let rt = Arc::clone(&runtime);
                            rt.in_flight.fetch_add(1, Ordering::SeqCst);
                            tokio::spawn(async move {
                                let _task_guard = InFlightGuard {
                                    runtime: Arc::clone(&rt),
                                    _permit: permit,
                                };
                                if let Err(err) = handle_client(stream, rt).await {
                                    tracing::debug!(%peer, error = %err, "proxy connection ended with error");
                                }
                            });
                        }
                        Err(err) => {
                            tracing::warn!(error = %err, "proxy accept error");
                            tokio::time::sleep(Duration::from_millis(50)).await;
                        }
                    }
                }
            }
        }

        // Another process may want the address.
        drop(listener);
        let limit = self.config.drain_timeout;
        tracing::info!(
            active = runtime.in_flight.load(Ordering::SeqCst),
            timeout_ms = limit.as_millis(),
            "kvist postgres wire proxy draining active connections"
        );
        self.controller.start_drain();
        let drained = tokio::time::timeout(limit, runtime.no_connections()).await;
        if drained.is_err() {
            self.controller.end_sessions();
            force_close.cancel();
            let _ = tokio::time::timeout(GOODBYE, runtime.no_connections()).await;
        }
        tracing::info!("kvist postgres wire proxy stopped");
        Ok(())
    }
}

struct InFlightGuard {
    runtime: Arc<SharedProxyRuntime>,
    _permit: OwnedSemaphorePermit,
}

impl Drop for InFlightGuard {
    fn drop(&mut self) {
        if self.runtime.in_flight.fetch_sub(1, Ordering::SeqCst) == 1 {
            self.runtime.drain_notify.notify_waiters();
        }
    }
}

struct CancelKeyGuard {
    runtime: Arc<SharedProxyRuntime>,
    key: std::sync::Mutex<Option<(i32, i32)>>,
}

impl Drop for CancelKeyGuard {
    fn drop(&mut self) {
        if let Ok(mut g) = self.key.lock()
            && let Some(k) = g.take()
        {
            self.runtime.cancel_keys.remove(&k);
        }
    }
}

/// Read the client's initial packet so `psql`/`tokio-postgres` cleanly parses the FATAL ErrorResponse
/// even if the client first sent `SSLRequest`.
async fn reject_before_startup(
    client: &mut TcpStream,
    sqlstate: &str,
    message: &str,
) -> Result<()> {
    let _ = tokio::time::timeout(Duration::from_secs(3), async {
        if let Ok(HandshakeStep::SslRequested) = read_handshake_step(client).await {
            let _ = client.write_all(b"N").await;
            let _ = read_handshake_step(client).await;
        }
    })
    .await;
    turn_away(client, sqlstate, message).await;
    Ok(())
}

/// Tell a client why it can't log in. One that does not read must not keep its connection slot:
/// what it was sent before, like the answer to its protocol options, can fill the buffers.
pub(crate) async fn turn_away<S: AsyncWrite + Unpin>(
    client: &mut S,
    sqlstate: &str,
    message: &str,
) {
    let error = encode_pg_error(sqlstate, message);
    let _ = tokio::time::timeout(LINGER, client.write_all(&error)).await;
}

/// Notice clients whose machine or network disappeared without a word: within two minutes if they
/// were idle. If data was on its way, the system decides for how long to send it again.
fn detect_dead_peer(client: &TcpStream) -> std::io::Result<()> {
    let keepalive = TcpKeepalive::new()
        .with_time(Duration::from_secs(60))
        .with_interval(Duration::from_secs(10))
        .with_retries(6);
    SockRef::from(client).set_tcp_keepalive(&keepalive)
}

async fn handle_client(mut client: TcpStream, runtime: Arc<SharedProxyRuntime>) -> Result<()> {
    let _ = client.set_nodelay(true);
    if let Err(err) = detect_dead_peer(&client) {
        tracing::debug!(error = %err, "failed to enable TCP keepalive");
    }
    let peer = client.peer_addr().ok();

    // Step 1: negotiate optional TLS via PostgreSQL `SSLRequest`
    let late = || KvistError::Proxy("client startup handshake timed out".into());
    let first = (runtime.in_time(read_handshake_step(&mut client)).await).ok_or_else(late)??;

    match first {
        HandshakeStep::Eof => Ok(()),
        HandshakeStep::Cancel(cancel) => forward_cancel_request(&runtime, cancel).await,
        HandshakeStep::SslRequested => {
            let acceptor = runtime
                .tls_acceptor
                .as_ref()
                .map(|lock| lock.read().unwrap_or_else(|e| e.into_inner()).clone());
            if let Some(acceptor) = acceptor {
                client
                    .write_all(b"S")
                    .await
                    .map_err(|e| KvistError::Proxy(format!("failed accepting SSL: {e}")))?;
                let mut tls_stream = (runtime.in_time(acceptor.accept(client)).await)
                    .ok_or_else(|| KvistError::Proxy("TLS handshake timed out".into()))?
                    .map_err(|e| KvistError::Proxy(format!("TLS handshake failed: {e}")))?;
                let sni = tls_stream.get_ref().1.server_name().map(ToOwned::to_owned);

                let next = (runtime.in_time(read_handshake_step(&mut tls_stream)).await)
                    .ok_or_else(|| {
                        KvistError::Proxy("post-TLS startup handshake timed out".into())
                    })??;

                match next {
                    HandshakeStep::Eof => Ok(()),
                    HandshakeStep::Cancel(cancel) => forward_cancel_request(&runtime, cancel).await,
                    HandshakeStep::Startup(startup) => {
                        proxy_startup_stream(tls_stream, peer, startup, sni, runtime).await
                    }
                    HandshakeStep::SslRequested => Err(KvistError::Proxy(
                        "unexpected repeated SSLRequest inside TLS stream".into(),
                    )),
                }
            } else {
                client
                    .write_all(b"N")
                    .await
                    .map_err(|e| KvistError::Proxy(format!("failed declining SSL: {e}")))?;
                let next = (runtime.in_time(read_handshake_step(&mut client)).await)
                    .ok_or_else(late)??;
                match next {
                    HandshakeStep::Eof => Ok(()),
                    HandshakeStep::Cancel(cancel) => forward_cancel_request(&runtime, cancel).await,
                    HandshakeStep::Startup(startup) => {
                        proxy_startup_stream(client, peer, startup, None, runtime).await
                    }
                    HandshakeStep::SslRequested => {
                        Err(KvistError::Proxy("unexpected repeated SSLRequest".into()))
                    }
                }
            }
        }
        HandshakeStep::Startup(startup) => {
            if runtime.require_tls {
                turn_away(
                    &mut client,
                    "28000",
                    "TLS is required by Kvist proxy. Reconnect with sslmode=require.",
                )
                .await;
                return Ok(());
            }
            proxy_startup_stream(client, peer, startup, None, runtime).await
        }
    }
}

async fn forward_cancel_request(runtime: &SharedProxyRuntime, cancel: CancelRequest) -> Result<()> {
    let Some(entry) = runtime.cancel_keys.get(&(cancel.pid, cancel.secret_key)) else {
        tracing::debug!(
            pid = cancel.pid,
            "ignoring CancelRequest for unknown backend key"
        );
        return Ok(());
    };
    let target = entry.value().clone();
    drop(entry);

    match target {
        CancelTarget::Local { branch_id } => {
            let mut backend = runtime.controller.connect_branch(&branch_id)?;
            backend
                .write_all(&cancel.raw_bytes)
                .await
                .map_err(|e| KvistError::Proxy(format!("failed forwarding CancelRequest: {e}")))?;
            let _ = backend.flush().await;
            tracing::debug!(
                pid = cancel.pid,
                branch_id,
                "forwarded PostgreSQL CancelRequest to local branch backend"
            );
        }
        CancelTarget::Remote { target } => {
            let deadline = Instant::now() + runtime.remote_forward.connect_timeout;
            let cancel_fut = async {
                let mut backend = connect_remote_primary(&target, runtime, deadline)
                    .await
                    .map_err(|e| {
                        KvistError::Proxy(format!("failed forwarding CancelRequest: {e}"))
                    })?;
                let rem = deadline.saturating_duration_since(Instant::now());
                if rem.is_zero() {
                    return Err(KvistError::Proxy(
                        "timed out forwarding CancelRequest to remote primary".into(),
                    ));
                }
                tokio::time::timeout(rem, async {
                    backend.write_all(&cancel.raw_bytes).await?;
                    backend.flush().await?;
                    let _ = backend.shutdown().await;
                    Ok::<(), std::io::Error>(())
                })
                .await
                .map_err(|_| {
                    KvistError::Proxy("timed out writing CancelRequest to remote primary".into())
                })?
                .map_err(|e| KvistError::Proxy(format!("failed forwarding CancelRequest: {e}")))?;
                Ok::<(), KvistError>(())
            };
            tokio::select! {
                biased;
                () = runtime.force_close.cancelled() => return Ok(()),
                res = cancel_fut => res?,
            }
            tracing::debug!(
                pid = cancel.pid,
                remote = %target.pg_addr,
                "forwarded PostgreSQL CancelRequest to remote primary"
            );
        }
    }
    Ok(())
}

async fn proxy_startup_stream<S>(
    mut client: S,
    peer: Option<SocketAddr>,
    startup: crate::protocol::ParsedStartup,
    sni: Option<String>,
    runtime: Arc<SharedProxyRuntime>,
) -> Result<()>
where
    S: AsyncRead + AsyncWrite + Unpin,
{
    let local_packet = match &peer {
        Some(addr) => startup_with_client_addr(&startup.rewritten_bytes, addr),
        None => startup.rewritten_bytes.clone(),
    };
    if local_packet.len() > MAX_STARTUP_LEN {
        return Err(KvistError::Proxy(format!(
            "startup packet too long for a branch: {}",
            local_packet.len()
        )));
    }

    // Only derive a branch route from TLS SNI when `sni_base_domain` is explicitly configured;
    // otherwise TLS to `db.example.com` would misroute the default branch to a branch named `"db"`.
    let sni_route = runtime.sni_base_domain.as_deref().and_then(|base| {
        sni.as_deref()
            .and_then(|host| route_key_from_sni(host, Some(base)))
    });

    let route_token = match &startup.route {
        RouteResolution::Options(t) | RouteResolution::UserSuffix(t) => Some(t.as_str()),
        RouteResolution::Default => sni_route.as_deref(),
    };

    let Some(route) = runtime.routes.resolve(route_token) else {
        if runtime.require_branch_auth {
            let _ =
                reject_unknown_branch_scram(&mut client, &startup.user, &runtime.stopping).await;
            return Ok(());
        }
        let requested = route_token.unwrap_or("<default>");
        turn_away(
            &mut client,
            "3D000",
            &format!(
                "Kvist branch '{requested}' was not found. Check branch slug or create it first."
            ),
        )
        .await;
        return Ok(());
    };

    let branch_id = route.branch_id.clone();

    let started = (runtime.routes).try_conn_start(&branch_id, runtime.max_connections_per_branch);
    let ConnStart::Counted(_guard) = started else {
        tracing::warn!(
            branch = %route.branch_slug,
            limit = runtime.max_connections_per_branch,
            "proxy rejected connection: branch max_connections reached"
        );
        let msg = if runtime.require_branch_auth {
            "Kvist proxy connection limit reached. Try again shortly.".to_string()
        } else {
            format!(
                "Kvist branch '{}' reached max_connections ({}).",
                route.branch_slug, runtime.max_connections_per_branch
            )
        };
        turn_away(&mut client, "53300", &msg).await;
        return Ok(());
    };

    let connected = match runtime.routes.resolve_target(&branch_id) {
        RouteTarget::Local => match open_backend(&branch_id, &runtime).await {
            Ok(stream) => ConnectedBackend::Local(stream),
            Err(err) => {
                tracing::warn!(branch = %route.branch_slug, error = %err, "proxy failed to wake branch");
                let msg = if runtime.require_branch_auth {
                    "Kvist database backend temporarily unavailable.".to_string()
                } else {
                    format!("Kvist failed to wake branch: {err}")
                };
                turn_away(&mut client, "57P03", &msg).await;
                return Err(err);
            }
        },
        RouteTarget::RemotePrimary(_) => match open_remote_or_local(&branch_id, &runtime).await {
            Ok(backend) => backend,
            Err(err) => {
                let sqlstate = err.sqlstate();
                tracing::warn!(
                    branch = %route.branch_slug,
                    sqlstate,
                    error = %err,
                    "proxy failed to reach remote primary"
                );
                let msg = if runtime.require_branch_auth {
                    "Kvist database primary temporarily unavailable.".to_string()
                } else {
                    format!("Kvist remote primary unavailable: {err}")
                };
                turn_away(&mut client, sqlstate, &msg).await;
                return Err(KvistError::Proxy(err.to_string()));
            }
        },
    };

    let cancel_guard = Arc::new(CancelKeyGuard {
        runtime: Arc::clone(&runtime),
        key: std::sync::Mutex::new(None),
    });
    let cancel_guard_cb = Arc::clone(&cancel_guard);
    let runtime_cb = Arc::clone(&runtime);

    match connected {
        ConnectedBackend::Local(mut backend) => {
            backend
                .write_all(&local_packet)
                .await
                .map_err(|e| KvistError::Proxy(format!("failed forwarding startup packet: {e}")))?;

            let mut wrapped_client = KeySniffingStream::new(client, move |pid, secret_key| {
                runtime_cb.cancel_keys.insert(
                    (pid, secret_key),
                    CancelTarget::Local {
                        branch_id: branch_id.clone(),
                    },
                );
                if let Ok(mut g) = cancel_guard_cb.key.lock() {
                    *g = Some((pid, secret_key));
                }
            });

            relay(&mut wrapped_client, backend, &runtime.stopping).await;
        }
        ConnectedBackend::Remote {
            mut stream,
            target: remote_target,
        } => {
            // Replay the standard PG v3 StartupMessage (optionally re-injecting `kvist.branch`
            // when configured for a multi-branch remote `kvistdb` primary).
            let remote_packet = match remote_target.forward_branch.as_deref() {
                Some(branch) => startup_with_branch_route(&startup.rewritten_bytes, branch)?,
                None => startup.rewritten_bytes,
            };
            let send_startup = async {
                stream.write_all(&remote_packet).await?;
                stream.flush().await
            };
            tokio::select! {
                biased;
                () = runtime.force_close.cancelled() => return Ok(()),
                res = tokio::time::timeout(runtime.remote_forward.connect_timeout, send_startup) => {
                    res.map_err(|_| {
                        KvistError::Proxy(
                            "timed out forwarding startup packet to remote primary".into(),
                        )
                    })?
                    .map_err(|e| {
                        KvistError::Proxy(format!(
                            "failed forwarding startup packet to remote primary: {e}"
                        ))
                    })?;
                }
            }

            let mut wrapped_client = KeySniffingStream::new(client, move |pid, secret_key| {
                runtime_cb.cancel_keys.insert(
                    (pid, secret_key),
                    CancelTarget::Remote {
                        target: remote_target.clone(),
                    },
                );
                if let Ok(mut g) = cancel_guard_cb.key.lock() {
                    *g = Some((pid, secret_key));
                }
            });

            relay_stream(
                &mut wrapped_client,
                stream,
                &runtime.stopping,
                Some(&runtime.force_close),
            )
            .await;
        }
    }
    Ok(())
}

/// Why nothing more comes from the client.
enum NoMoreRequests {
    /// It may still want the answers.
    ClientDone,
    ClientLost,
    /// Its last answers may still be on their way.
    BackendGone,
}

/// Copy in both directions until the session is over.
///
/// It is over when the backend closes it, whatever the client does then: one that never hangs up,
/// or never reads, must not keep its connection slot. It is not over when only the client stops
/// sending.
pub(crate) async fn relay<C: AsyncRead + AsyncWrite + Unpin>(
    client: &mut C,
    backend: DuplexStream,
    stopping: &CancellationToken,
) {
    relay_stream(client, backend, stopping, None).await;
}

async fn relay_stream<C, B>(
    client: &mut C,
    backend: B,
    stopping: &CancellationToken,
    force_close: Option<&CancellationToken>,
) where
    C: AsyncRead + AsyncWrite + Unpin,
    B: AsyncRead + AsyncWrite + Unpin,
{
    let (mut from_client, mut to_client) = tokio::io::split(client);
    let (mut from_backend, mut to_backend) = tokio::io::split(backend);
    // The client did not take an answer for a while.
    let stalled = Notify::new();
    let forced = || async {
        match force_close {
            Some(tok) => tok.cancelled().await,
            None => std::future::pending().await,
        }
    };

    {
        let mut requests = std::pin::pin!(async {
            let mut buf = vec![0; 8 * 1024];
            loop {
                let read = tokio::select! {
                    read = from_client.read(&mut buf) => read,
                    // Writing nothing only fails if the other side is gone.
                    () = stalled.notified() => match to_backend.write(&[]).await {
                        Ok(_) => continue,
                        Err(_) => return NoMoreRequests::BackendGone,
                    },
                };
                let len = match read {
                    Ok(0) => break,
                    Ok(len) => len,
                    Err(_) => return NoMoreRequests::ClientLost,
                };
                if to_backend.write_all(&buf[..len]).await.is_err() {
                    return NoMoreRequests::BackendGone;
                }
            }
            let _ = to_backend.shutdown().await;
            NoMoreRequests::ClientDone
        });
        let mut answers = std::pin::pin!(async {
            let mut buf = vec![0; 8 * 1024];
            let enforce_write_ceiling = force_close.is_some();
            loop {
                let len = match from_backend.read(&mut buf).await {
                    Ok(0) | Err(_) => return true,
                    Ok(len) => len,
                };
                let mut sending = std::pin::pin!(async {
                    to_client.write_all(&buf[..len]).await?;
                    to_client.flush().await
                });
                let write_started = Instant::now();
                let sent = loop {
                    match tokio::time::timeout(STALLED, &mut sending).await {
                        Ok(sent) => break sent,
                        Err(_) => {
                            // On TCP/TLS remote backends `to_backend.write(&[])` does not probe
                            // peer EOF, so cap a stalled non-reading client at `LAST_ANSWERS`.
                            if enforce_write_ceiling && write_started.elapsed() >= LAST_ANSWERS {
                                return false;
                            }
                            stalled.notify_one();
                        }
                    }
                };
                if sent.is_err() {
                    return false;
                }
            }
        });
        let client_is_there = tokio::select! {
            biased;
            () = forced() => return,
            sent = &mut answers => sent,
            why = &mut requests => match why {
                NoMoreRequests::ClientDone => tokio::select! {
                    biased;
                    () = forced() => false,
                    sent = answers => sent,
                },
                NoMoreRequests::ClientLost => false,
                NoMoreRequests::BackendGone => tokio::select! {
                    biased;
                    () = forced() => false,
                    res = tokio::time::timeout(LAST_ANSWERS, answers) => res.unwrap_or(false),
                },
            },
        };
        if !client_is_there {
            return;
        }
    }

    // Closing a socket with unread data would throw away what the client did not read yet.
    let hang_up = async {
        to_client.shutdown().await?;
        tokio::io::copy(&mut from_client, &mut tokio::io::sink()).await
    };
    tokio::select! {
        biased;
        () = forced() => {}
        _ = hang_up => {}
        () = time_up(LINGER, stopping, LINGER_AT_STOP) => {}
    }
}

enum RemoteStream {
    Plain(TcpStream),
    Tls(Box<tokio_rustls::client::TlsStream<TcpStream>>),
}

impl AsyncRead for RemoteStream {
    fn poll_read(
        self: Pin<&mut Self>,
        cx: &mut Context<'_>,
        buf: &mut ReadBuf<'_>,
    ) -> Poll<std::io::Result<()>> {
        match self.get_mut() {
            RemoteStream::Plain(s) => Pin::new(s).poll_read(cx, buf),
            RemoteStream::Tls(s) => Pin::new(s).poll_read(cx, buf),
        }
    }
}

impl AsyncWrite for RemoteStream {
    fn poll_write(
        self: Pin<&mut Self>,
        cx: &mut Context<'_>,
        buf: &[u8],
    ) -> Poll<std::io::Result<usize>> {
        match self.get_mut() {
            RemoteStream::Plain(s) => Pin::new(s).poll_write(cx, buf),
            RemoteStream::Tls(s) => Pin::new(s).poll_write(cx, buf),
        }
    }

    fn poll_flush(self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<std::io::Result<()>> {
        match self.get_mut() {
            RemoteStream::Plain(s) => Pin::new(s).poll_flush(cx),
            RemoteStream::Tls(s) => Pin::new(s).poll_flush(cx),
        }
    }

    fn poll_shutdown(self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<std::io::Result<()>> {
        match self.get_mut() {
            RemoteStream::Plain(s) => Pin::new(s).poll_shutdown(cx),
            RemoteStream::Tls(s) => Pin::new(s).poll_shutdown(cx),
        }
    }
}

enum ConnectedBackend {
    Local(DuplexStream),
    Remote {
        stream: RemoteStream,
        target: RemotePrimaryTarget,
    },
}

enum RemoteConnectError {
    /// Transient failure (unreachable/timeout/reset) during failover; maps to SQLSTATE `57P03`.
    Transient(String),
    /// Policy, address validation, or TLS failure; maps to SQLSTATE `08006`.
    Permanent(String),
}

impl RemoteConnectError {
    fn sqlstate(&self) -> &'static str {
        match self {
            Self::Transient(_) => "57P03",
            Self::Permanent(_) => "08006",
        }
    }
}

impl std::fmt::Display for RemoteConnectError {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            Self::Transient(msg) | Self::Permanent(msg) => f.write_str(msg),
        }
    }
}

fn is_self_loop(candidate: SocketAddr, local: Option<SocketAddr>) -> bool {
    let Some(local) = local else {
        return false;
    };
    if candidate.port() != local.port() {
        return false;
    }
    let cand_ip = candidate.ip().to_canonical();
    let local_ip = local.ip().to_canonical();
    cand_ip == local_ip || (local_ip.is_unspecified() && cand_ip.is_loopback())
}

fn is_allowed_primary(host: &str, port: u16, allowed: &Option<Vec<String>>) -> bool {
    let Some(list) = allowed else {
        return true;
    };
    list.iter().any(|entry| {
        validate_remote_pg_addr(entry)
            .map(|(h, p)| h == host && p == port)
            .unwrap_or(false)
    })
}

fn remaining_until(
    deadline: Instant,
    context: &str,
) -> std::result::Result<Duration, RemoteConnectError> {
    let rem = deadline.saturating_duration_since(Instant::now());
    if rem.is_zero() {
        return Err(RemoteConnectError::Transient(format!(
            "{context} timed out"
        )));
    }
    Ok(rem)
}

/// Establish a single TCP (+ optional PostgreSQL `SSLRequest` + verified TLS) connection to
/// `target` within a single shared `deadline`, enforcing address validation, allowlist checks,
/// link-local/unspecified/multicast/IPv4-mapped IPv6 filtering, and self-loop protection.
async fn connect_remote_primary(
    target: &RemotePrimaryTarget,
    runtime: &SharedProxyRuntime,
    deadline: Instant,
) -> std::result::Result<RemoteStream, RemoteConnectError> {
    let (host, port) = validate_remote_pg_addr(&target.pg_addr)
        .map_err(|e| RemoteConnectError::Permanent(e.to_string()))?;
    if !is_allowed_primary(&host, port, &runtime.remote_forward.allowed_primaries) {
        return Err(RemoteConnectError::Permanent(format!(
            "remote primary '{}' is not in allowed_primaries",
            target.pg_addr
        )));
    }

    let lookup_rem = remaining_until(
        deadline,
        &format!("DNS lookup for remote primary '{}'", target.pg_addr),
    )?;
    let resolved: Vec<SocketAddr> = tokio::select! {
        biased;
        () = runtime.force_close.cancelled() => {
            return Err(RemoteConnectError::Transient("proxy shutting down".into()));
        }
        res = tokio::time::timeout(lookup_rem, tokio::net::lookup_host((host.as_str(), port))) => {
            res.map_err(|_| {
                RemoteConnectError::Transient(format!(
                    "DNS lookup timed out for remote primary '{}'",
                    target.pg_addr
                ))
            })?
            .map_err(|e| {
                RemoteConnectError::Transient(format!(
                    "DNS lookup failed for remote primary '{}': {e}",
                    target.pg_addr
                ))
            })?
            .collect()
        }
    };

    if resolved.is_empty() {
        return Err(RemoteConnectError::Transient(format!(
            "no addresses resolved for remote primary '{}'",
            target.pg_addr
        )));
    }

    let mut permitted = Vec::with_capacity(resolved.len());
    for addr in resolved {
        if validate_ip(addr.ip(), &target.pg_addr).is_err() {
            continue;
        }
        if is_self_loop(addr, runtime.local_listen_addr) {
            return Err(RemoteConnectError::Permanent(format!(
                "refusing to forward remote primary '{}' to proxy's own listener {addr}",
                target.pg_addr
            )));
        }
        permitted.push(addr);
    }
    if permitted.is_empty() {
        return Err(RemoteConnectError::Permanent(format!(
            "all resolved addresses for '{}' are disallowed",
            target.pg_addr
        )));
    }

    let mut last_err = None;
    let mut tcp_opt = None;
    for addr in permitted {
        let Ok(rem) = remaining_until(deadline, &format!("connect to {addr}")) else {
            last_err = Some(format!("connect to {addr} timed out"));
            break;
        };
        let connected = tokio::select! {
            biased;
            () = runtime.force_close.cancelled() => {
                return Err(RemoteConnectError::Transient("proxy shutting down".into()));
            }
            res = tokio::time::timeout(rem, TcpStream::connect(addr)) => res,
        };
        match connected {
            Ok(Ok(stream)) => {
                tcp_opt = Some(stream);
                break;
            }
            Ok(Err(e)) => last_err = Some(format!("connect to {addr} failed: {e}")),
            Err(_) => {
                last_err = Some(format!("connect to {addr} timed out"));
                break;
            }
        }
    }
    let mut tcp = tcp_opt.ok_or_else(|| {
        RemoteConnectError::Transient(
            last_err.unwrap_or_else(|| format!("unable to reach '{}'", target.pg_addr)),
        )
    })?;

    let _ = tcp.set_nodelay(true);
    if let Err(err) = detect_dead_peer(&tcp) {
        tracing::debug!(error = %err, "failed to enable TCP keepalive on upstream primary socket");
    }

    if !target.use_tls {
        return Ok(RemoteStream::Plain(tcp));
    }

    let tls_cfg = runtime
        .remote_forward
        .upstream_tls
        .as_ref()
        .ok_or_else(|| {
            RemoteConnectError::Permanent(
                "remote primary requested TLS, but ProxyServer has no upstream_tls ClientConfig"
                    .into(),
            )
        })?;

    let sni_name = target.tls_server_name.as_deref().unwrap_or(&host);
    let server_name = ServerName::try_from(sni_name.to_string()).map_err(|_| {
        RemoteConnectError::Permanent(format!("invalid upstream TLS server name '{sni_name}'"))
    })?;

    let tls_rem = remaining_until(
        deadline,
        &format!("upstream TLS handshake for '{}'", target.pg_addr),
    )?;
    let tls_fut = async {
        tcp.write_all(&PG_SSL_REQUEST).await.map_err(|e| {
            RemoteConnectError::Transient(format!("failed sending upstream SSLRequest: {e}"))
        })?;
        let mut resp = [0u8; 1];
        tcp.read_exact(&mut resp).await.map_err(|e| {
            RemoteConnectError::Transient(format!("failed reading upstream SSLRequest reply: {e}"))
        })?;
        if resp[0] != b'S' {
            return Err(RemoteConnectError::Permanent(format!(
                "remote primary '{}' declined TLS (replied {:?})",
                target.pg_addr, resp[0] as char
            )));
        }
        let connector = TlsConnector::from(Arc::clone(tls_cfg));
        let tls = connector.connect(server_name, tcp).await.map_err(|e| {
            RemoteConnectError::Permanent(format!("upstream TLS handshake failed: {e}"))
        })?;
        Ok(RemoteStream::Tls(Box::new(tls)))
    };

    tokio::select! {
        biased;
        () = runtime.force_close.cancelled() => {
            Err(RemoteConnectError::Transient("proxy shutting down".into()))
        }
        res = tokio::time::timeout(tls_rem, tls_fut) => {
            res.map_err(|_| {
                RemoteConnectError::Transient(format!(
                    "upstream TLS handshake timed out for '{}'",
                    target.pg_addr
                ))
            })?
        }
    }
}

/// Connect to a remote primary with bounded retry during brief failover transitions.
/// Re-evaluates `routes.resolve_target(branch_id)` on each retry so promotion to a new peer
/// (or back to local) takes effect immediately.
async fn open_remote_or_local(
    branch_id: &str,
    runtime: &SharedProxyRuntime,
) -> std::result::Result<ConnectedBackend, RemoteConnectError> {
    let started = Instant::now();
    let retry_window = runtime.remote_forward.retry_window;
    let retry_deadline = started + retry_window;
    let mut backoff = runtime
        .remote_forward
        .retry_initial_backoff
        .max(Duration::from_millis(10));
    let mut attempt = 0u32;

    loop {
        if runtime.stopping.is_cancelled() || runtime.force_close.is_cancelled() {
            return Err(RemoteConnectError::Transient("proxy shutting down".into()));
        }
        match runtime.routes.resolve_target(branch_id) {
            RouteTarget::Local => {
                let local = open_backend(branch_id, runtime)
                    .await
                    .map_err(|e| RemoteConnectError::Transient(e.to_string()))?;
                return Ok(ConnectedBackend::Local(local));
            }
            RouteTarget::RemotePrimary(target) => {
                let now = Instant::now();
                let attempt_deadline = if retry_window.is_zero() {
                    now + runtime.remote_forward.connect_timeout
                } else if attempt == 0 {
                    (now + runtime.remote_forward.connect_timeout).min(retry_deadline)
                } else {
                    if now >= retry_deadline {
                        return Err(RemoteConnectError::Transient(format!(
                            "remote primary '{}' unreachable within retry window",
                            target.pg_addr
                        )));
                    }
                    (now + runtime.remote_forward.connect_timeout).min(retry_deadline)
                };
                attempt += 1;

                match connect_remote_primary(&target, runtime, attempt_deadline).await {
                    Ok(stream) => return Ok(ConnectedBackend::Remote { stream, target }),
                    Err(err @ RemoteConnectError::Permanent(_)) => return Err(err),
                    Err(err @ RemoteConnectError::Transient(_)) => {
                        let now = Instant::now();
                        if runtime.stopping.is_cancelled()
                            || runtime.force_close.is_cancelled()
                            || now >= retry_deadline
                        {
                            return Err(err);
                        }
                        let sleep_for = backoff.min(retry_deadline.saturating_duration_since(now));
                        tokio::select! {
                            biased;
                            () = runtime.force_close.cancelled() => return Err(err),
                            () = runtime.stopping.cancelled() => return Err(err),
                            () = tokio::time::sleep(sleep_for) => {}
                        }
                        backoff = (backoff * 2).min(MAX_REMOTE_RETRY_BACKOFF);
                    }
                }
            }
        }
    }
}

/// Connect to a branch, waking it first if necessary.
async fn open_backend(branch_id: &str, runtime: &SharedProxyRuntime) -> Result<DuplexStream> {
    let (routes, controller) = (&runtime.routes, &runtime.controller);
    ensure_branch_awake(branch_id, routes, controller, false).await?;
    if let Ok(stream) = controller.connect_branch(branch_id) {
        return Ok(stream);
    }
    // It was stopped without the route table knowing.
    ensure_branch_awake(branch_id, routes, controller, true).await?;
    controller.connect_branch(branch_id)
}

/// Coalesced wake-on-connect: if 50 connections hit a frozen/stopped branch at once,
/// only one wakes Postgres while the rest await the branch's mutex.
async fn ensure_branch_awake(
    branch_id: &str,
    routes: &Arc<BranchRouteTable>,
    controller: &Arc<dyn BranchLifecycleController>,
    force: bool,
) -> Result<()> {
    if !force
        && let Some(current) = routes.get_by_id(branch_id)
        && current.state == BranchLifecycleState::Running
    {
        return Ok(());
    }

    let lock = routes
        .wake_lock(branch_id)
        .ok_or_else(|| KvistError::NotFound(format!("branch {branch_id} disappeared")))?;
    let _guard = lock.lock().await;

    if !force
        && let Some(current) = routes.get_by_id(branch_id)
        && current.state == BranchLifecycleState::Running
    {
        return Ok(());
    }

    let outcome = controller.wake_branch(branch_id).await?;
    routes.mark_running(branch_id, Some(outcome.wake_ms));
    tracing::info!(
        branch_id,
        wake_ms = outcome.wake_ms,
        was_frozen = outcome.was_frozen,
        "woke branch on incoming connection"
    );
    Ok(())
}

async fn reload_tls_if_changed(
    tls_cfg: &ProxyTlsConfig,
    acceptor_lock: &Arc<RwLock<TlsAcceptor>>,
    last_fingerprint: &mut [u8; 32],
    force: bool,
) {
    let cert_bytes = match tokio::fs::read(&tls_cfg.cert_path).await {
        Ok(b) => b,
        Err(err) => {
            tracing::warn!(
                cert = %tls_cfg.cert_path.display(),
                error = %err,
                "TLS cert reload failed reading certificate file; keeping previous certificate"
            );
            return;
        }
    };
    let key_bytes = match tokio::fs::read(&tls_cfg.key_path).await {
        Ok(b) => b,
        Err(err) => {
            tracing::warn!(
                key = %tls_cfg.key_path.display(),
                error = %err,
                "TLS cert reload failed reading private key file; keeping previous certificate"
            );
            return;
        }
    };

    let fp = fingerprint_pem_pair(&cert_bytes, &key_bytes);
    if !force && fp == *last_fingerprint {
        return;
    }

    match tls_cfg.build_acceptor_from_bytes(&cert_bytes, &key_bytes) {
        Ok(next_acceptor) => {
            {
                let mut guard = acceptor_lock.write().unwrap_or_else(|e| e.into_inner());
                *guard = next_acceptor;
            }
            *last_fingerprint = fp;
            tracing::info!(
                cert = %tls_cfg.cert_path.display(),
                key = %tls_cfg.key_path.display(),
                forced = force,
                "reloaded proxy TLS certificate"
            );
        }
        Err(err) => {
            tracing::warn!(
                cert = %tls_cfg.cert_path.display(),
                key = %tls_cfg.key_path.display(),
                error = %err,
                "TLS cert reload failed validation (mid-write or mismatched pair); keeping previous valid certificate"
            );
        }
    }
}

async fn run_tls_reloader(
    tls_cfg: ProxyTlsConfig,
    acceptor_lock: Arc<RwLock<TlsAcceptor>>,
    mut last_fingerprint: [u8; 32],
    reload_interval: Duration,
    #[cfg(unix)] mut sighup: Option<tokio::signal::unix::Signal>,
    shutdown: CancellationToken,
) {
    let mut ticker = if !reload_interval.is_zero() {
        let mut interval = tokio::time::interval(reload_interval);
        interval.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Skip);
        interval.tick().await; // consume immediate first tick
        Some(interval)
    } else {
        None
    };

    loop {
        #[cfg(unix)]
        {
            tokio::select! {
                _ = shutdown.cancelled() => return,
                Some(()) = async {
                    match sighup.as_mut() {
                        Some(sig) => sig.recv().await,
                        None => std::future::pending().await,
                    }
                } => {
                    reload_tls_if_changed(&tls_cfg, &acceptor_lock, &mut last_fingerprint, true).await;
                }
                _ = async {
                    match ticker.as_mut() {
                        Some(t) => t.tick().await,
                        None => std::future::pending().await,
                    }
                } => {
                    reload_tls_if_changed(&tls_cfg, &acceptor_lock, &mut last_fingerprint, false).await;
                }
            }
        }
        #[cfg(not(unix))]
        {
            tokio::select! {
                _ = shutdown.cancelled() => return,
                _ = async {
                    match ticker.as_mut() {
                        Some(t) => t.tick().await,
                        None => std::future::pending().await,
                    }
                } => {
                    reload_tls_if_changed(&tls_cfg, &acceptor_lock, &mut last_fingerprint, false).await;
                }
            }
        }
    }
}

async fn run_idle_reaper(
    routes: Arc<BranchRouteTable>,
    controller: Arc<dyn BranchLifecycleController>,
    config: ProxyConfig,
    shutdown: CancellationToken,
) {
    let mut ticker = tokio::time::interval(config.idle_check_interval);
    loop {
        tokio::select! {
            _ = shutdown.cancelled() => return,
            _ = ticker.tick() => {
                let now = Utc::now();
                for (route, active) in routes.idle_candidates() {
                    if !route.auto_scale_to_zero
                        || active > 0
                        || matches!(
                            routes.resolve_target(&route.branch_id),
                            RouteTarget::RemotePrimary(_)
                        )
                    {
                        continue;
                    }
                    let Ok(idle) = (now - route.last_active_at).to_std() else {
                        continue;
                    };

                    // Tier-2: Full stop (0 MB RAM)
                    if let Some(stop_after) = config.stop_after
                        && idle >= stop_after
                            && matches!(
                                route.state,
                                BranchLifecycleState::Running | BranchLifecycleState::Frozen
                            )
                        {
                            let (routes, ctrl) = (Arc::clone(&routes), Arc::clone(&controller));
                            tokio::spawn(async move {
                                let bid = &route.branch_id;
                                let stopped = BranchLifecycleState::Stopped;
                                park_if_idle(&routes, bid, stop_after, stopped, ctrl.stop_branch(bid)).await;
                            });
                            continue;
                        }

                    // Tier-1: Freeze (0% CPU, < 2ms wake)
                    if let Some(freeze_after) = config.freeze_after
                        && idle >= freeze_after && route.state == BranchLifecycleState::Running {
                            let (routes, ctrl) = (Arc::clone(&routes), Arc::clone(&controller));
                            tokio::spawn(async move {
                                let bid = &route.branch_id;
                                let frozen = BranchLifecycleState::Frozen;
                                park_if_idle(&routes, bid, freeze_after, frozen, ctrl.freeze_branch(bid)).await;
                            });
                        }
                }
            }
        }
    }
}

/// Freeze or stop a branch with `work`, unless somebody uses it.
async fn park_if_idle(
    routes: &BranchRouteTable,
    branch_id: &str,
    idle_for: Duration,
    parked: BranchLifecycleState,
    work: impl Future<Output = Result<()>>,
) {
    let Some(lock) = routes.wake_lock(branch_id) else {
        return;
    };
    let _guard = lock.lock().await;
    let Some(before) = routes.park_if_idle(branch_id, idle_for, parked) else {
        return;
    };
    match work.await {
        Ok(()) => tracing::info!(branch_id, state = ?parked, "parked idle branch"),
        Err(err) => {
            tracing::warn!(branch_id, state = ?parked, error = %err, "failed to park idle branch");
            routes.unpark(branch_id, parked, before);
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[tokio::test(start_paused = true)]
    async fn a_client_that_never_reads_does_not_keep_a_session_that_ended() {
        let (client, mut proxy_side) = tokio::io::duplex(1_024);
        let (proxy_backend, mut backend) = tokio::io::duplex(64 * 1024);
        let relayed = tokio::spawn(async move {
            relay(&mut proxy_side, proxy_backend, &CancellationToken::new()).await
        });
        // More than fits into the first buffer, so some of it stays in the second.
        backend.write_all(&[7; 50_000]).await.unwrap();
        drop(backend);
        let ended = tokio::time::timeout(Duration::from_secs(60), relayed).await;
        assert!(ended.is_ok(), "the session holds its slot");
        drop(client);
    }

    #[tokio::test(start_paused = true)]
    async fn a_client_may_take_a_long_break_during_an_answer() {
        let (client, mut proxy_side) = tokio::io::duplex(1_024);
        let (proxy_backend, mut backend) = tokio::io::duplex(64 * 1024);
        let relayed = tokio::spawn(async move {
            relay(&mut proxy_side, proxy_backend, &CancellationToken::new()).await
        });
        let (mut from_proxy, mut to_proxy) = tokio::io::split(client);
        to_proxy.write_all(b"query").await.unwrap();
        let session = tokio::spawn(async move {
            backend.write_all(&vec![7; 500_000]).await.unwrap();
            let mut asked = [0; 5];
            backend.read_exact(&mut asked).await.unwrap();
            asked
        });
        tokio::time::sleep(Duration::from_secs(3_600)).await;
        let mut answer = Vec::new();
        from_proxy.read_to_end(&mut answer).await.unwrap();
        assert!(answer == vec![7; 500_000], "{} bytes", answer.len());
        assert_eq!(&session.await.unwrap(), b"query");
        drop((from_proxy, to_proxy));
        relayed.await.unwrap();
    }

    #[tokio::test(start_paused = true)]
    async fn a_client_that_never_reads_is_turned_away() {
        let (_client, mut proxy_side) = tokio::io::duplex(16);
        let turned_away = turn_away(&mut proxy_side, "53300", "too many connections");
        let ended = tokio::time::timeout(Duration::from_secs(60), turned_away).await;
        assert!(ended.is_ok(), "it holds its slot");
    }

    #[tokio::test]
    async fn a_dead_peer_is_noticed() {
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let _client = TcpStream::connect(listener.local_addr().unwrap()).await;
        let (accepted, _) = listener.accept().await.unwrap();
        detect_dead_peer(&accepted).unwrap();
        let socket = SockRef::from(&accepted);
        assert!(socket.keepalive().unwrap());
        assert_eq!(socket.tcp_keepalive_time().unwrap().as_secs(), 60);
        assert_eq!(socket.tcp_keepalive_interval().unwrap().as_secs(), 10);
        assert_eq!(socket.tcp_keepalive_retries().unwrap(), 6);
    }
}
