//! CoW Page-Stream Replication: Primary → Zero-Replay Read Replicas over TCP!
//!
//! Inspired by Neon's Pageserver architecture: because every committed 4KB page in KvistDB is
//! strictly Copy-on-Write immutable, a primary node streams ONLY newly minted 4KB pages over TCP.
//! Read replicas write the delta pages and atomically swap to the latest dual-superblock root —
//! **zero WAL replay, microsecond catch-up, and instant multi-branch visibility on every replica!**

use std::collections::HashMap;
use std::fs::{self, File, OpenOptions};
use std::io::{Read, Seek, SeekFrom, Write};
use std::net::SocketAddr;
use std::path::{Path, PathBuf};
use std::sync::Arc;
use std::sync::atomic::{AtomicU64, Ordering};
use std::time::Duration;

use kvist_store::superblock::Superblock;
use kvist_store::{
    DirLock, FIRST_DATA_PAGE, KvistStore, OsFileIo, PAGE_SIZE, PageId, SimIo, StoreConfig,
    SystemClock,
};
use rustls::pki_types::pem::PemObject;
use rustls::pki_types::{CertificateDer, PrivateKeyDer, ServerName};
use rustls::{ClientConfig, RootCertStore, ServerConfig};
use sha2::{Digest, Sha256};
use tokio::io::{AsyncRead, AsyncReadExt, AsyncWrite, AsyncWriteExt};
use tokio::net::{TcpListener, TcpStream};
use tokio::sync::watch;
use tokio_rustls::{TlsAcceptor, TlsConnector};

use crate::tiering::hmac_sha256;

const REPL_MAGIC: &[u8; 4] = b"KREP";
const ACK_MAGIC: &[u8; 4] = b"KACK";
/// Wire size of a replica durable confirmation frame: `[4B "KACK"][8B generation][32B mac]`.
const ACK_FRAME_LEN: usize = 4 + 8 + 32;
/// A peer that does not finish the handshake in time is dropped.
const HANDSHAKE_TIMEOUT: Duration = Duration::from_secs(10);
/// Post-handshake idle read timeout to prevent Slowloris connections on the primary.
const REQUEST_TIMEOUT: Duration = Duration::from_secs(30);
/// Bounded time the primary waits for a replica's optional durable `KACK` after flushing the page
/// stream. Legacy replicas close immediately (EOF), so they do not incur this wait.
const ACK_TIMEOUT: Duration = Duration::from_secs(10);
/// Minimum initial backoff when a continuous follower encounters a transient sync error.
const MIN_ERROR_BACKOFF: Duration = Duration::from_millis(50);
/// Maximum backoff between follower retries after consecutive sync errors.
const MAX_ERROR_BACKOFF: Duration = Duration::from_secs(5);
/// Before it answers, the primary writes a checkpoint and reads all of its pages. A replica waits
/// this many times longer for that than for anything else.
const PREPARE_FACTOR: u32 = 60;

/// Proof of knowing the shared secret, bound to both nonces and to who is speaking.
fn handshake_mac(secret: &str, role: &[u8], server: &[u8; 32], client: &[u8; 32]) -> [u8; 32] {
    hmac_sha256(secret.as_bytes(), &[role, server, client].concat())
}

/// Covers all bytes of an answer, whose SHA-256 is `digest`. Checksums of TCP miss some errors,
/// and a page can also be fine but arrive with the wrong number.
fn stream_mac(secret: &str, server: &[u8; 32], client: &[u8; 32], digest: Sha256) -> [u8; 32] {
    let digest: [u8; 32] = digest.finalize().into();
    hmac_sha256(
        secret.as_bytes(),
        &[b"stream", server.as_slice(), client, &digest].concat(),
    )
}

/// Proof that a replica durably persisted `confirmed_generation` (after fsync, verification,
/// atomic rename, and directory fsync), bound to the session nonces and shared secret.
fn ack_mac(
    secret: &str,
    server: &[u8; 32],
    client: &[u8; 32],
    confirmed_generation: u64,
) -> [u8; 32] {
    hmac_sha256(
        secret.as_bytes(),
        &[
            b"ack".as_slice(),
            server.as_slice(),
            client.as_slice(),
            &confirmed_generation.to_be_bytes(),
        ]
        .concat(),
    )
}

fn mac_matches(a: &[u8; 32], b: &[u8; 32]) -> bool {
    // No early exit, so timing does not reveal how much of a guess was right.
    a.iter().zip(b).fold(0, |acc, (x, y)| acc | (x ^ y)) == 0
}

fn denied(msg: &str) -> std::io::Error {
    std::io::Error::new(std::io::ErrorKind::PermissionDenied, msg)
}

fn tls_crypto_provider() -> Arc<rustls::crypto::CryptoProvider> {
    #[allow(deprecated)]
    Arc::new(rustls::crypto::ring::default_provider())
}

fn load_certs_from_pem_file(path: &Path) -> std::io::Result<Vec<CertificateDer<'static>>> {
    let bad = |e: &dyn std::fmt::Display| std::io::Error::other(format!("{}: {e}", path.display()));
    let certs = CertificateDer::pem_file_iter(path)
        .and_then(Iterator::collect::<Result<Vec<_>, _>>)
        .map_err(|e| bad(&e))?;
    if certs.is_empty() {
        return Err(bad(&"no certificates found"));
    }
    Ok(certs)
}

fn load_private_key_from_pem_file(path: &Path) -> std::io::Result<PrivateKeyDer<'static>> {
    PrivateKeyDer::from_pem_file(path)
        .map_err(|e| std::io::Error::other(format!("{}: {e}", path.display())))
}

fn load_root_store_from_pem_file(path: &Path) -> std::io::Result<RootCertStore> {
    let certs = load_certs_from_pem_file(path)?;
    let mut roots = RootCertStore::empty();
    for cert in certs {
        roots
            .add(cert)
            .map_err(|e| std::io::Error::other(format!("{}: {e}", path.display())))?;
    }
    Ok(roots)
}

fn parse_server_name(name: &str) -> std::io::Result<ServerName<'static>> {
    ServerName::try_from(name.to_string()).map_err(|e| {
        std::io::Error::new(
            std::io::ErrorKind::InvalidInput,
            format!("invalid TLS server name '{name}': {e}"),
        )
    })
}

/// TLS settings for [`ReplicationPrimary`], loaded from PEM files.
#[derive(Debug, Clone)]
pub struct ReplicationServerTls {
    pub cert_path: PathBuf,
    pub key_path: PathBuf,
    /// Optional PEM file of CA certificate(s) used to verify replica client certificates (mTLS).
    pub client_ca_path: Option<PathBuf>,
}

impl ReplicationServerTls {
    pub fn new(cert_path: impl Into<PathBuf>, key_path: impl Into<PathBuf>) -> Self {
        Self {
            cert_path: cert_path.into(),
            key_path: key_path.into(),
            client_ca_path: None,
        }
    }

    /// Require replicas to present a client certificate signed by the CA(s) in `ca_path` (mTLS).
    pub fn with_client_ca(mut self, ca_path: impl Into<PathBuf>) -> Self {
        self.client_ca_path = Some(ca_path.into());
        self
    }

    /// Load PEM files and build a [`rustls::ServerConfig`].
    pub fn build_config(&self) -> std::io::Result<Arc<ServerConfig>> {
        let certs = load_certs_from_pem_file(&self.cert_path)?;
        let key = load_private_key_from_pem_file(&self.key_path)?;
        let provider = tls_crypto_provider();
        let builder = ServerConfig::builder_with_provider(Arc::clone(&provider))
            .with_safe_default_protocol_versions()
            .map_err(std::io::Error::other)?;
        let config = match &self.client_ca_path {
            Some(ca_path) => {
                let roots = load_root_store_from_pem_file(ca_path)?;
                let verifier = rustls::server::WebPkiClientVerifier::builder_with_provider(
                    Arc::new(roots),
                    provider,
                )
                .build()
                .map_err(std::io::Error::other)?;
                builder
                    .with_client_cert_verifier(verifier)
                    .with_single_cert(certs, key)
            }
            None => builder.with_no_client_auth().with_single_cert(certs, key),
        }
        .map_err(|e| std::io::Error::other(format!("{}: {e}", self.cert_path.display())))?;
        Ok(Arc::new(config))
    }
}

/// TLS settings for [`ReplicationReplica`].
#[derive(Debug, Clone, Default)]
pub struct ReplicationClientTls {
    /// Optional PEM file of trusted CA certificate(s) for private or self-signed primary certs.
    /// When `None`, the built-in `webpki-roots` bundle is used.
    pub ca_cert_path: Option<PathBuf>,
    /// Optional TLS server name (SNI and certificate verification). Defaults to the dial host/IP.
    pub server_name: Option<String>,
    /// Optional client certificate and private key PEM paths for mutual TLS (mTLS).
    pub client_identity: Option<(PathBuf, PathBuf)>,
}

impl ReplicationClientTls {
    pub fn new() -> Self {
        Self::default()
    }

    /// Trust the CA certificate(s) in `ca_path` instead of the default `webpki-roots` bundle.
    pub fn with_ca_cert(mut self, ca_path: impl Into<PathBuf>) -> Self {
        self.ca_cert_path = Some(ca_path.into());
        self
    }

    /// Override the TLS server name (SNI and certificate hostname/IP check).
    pub fn with_server_name(mut self, server_name: impl Into<String>) -> Self {
        self.server_name = Some(server_name.into());
        self
    }

    /// Present a client certificate and private key during the TLS handshake (mTLS).
    pub fn with_client_identity(
        mut self,
        cert_path: impl Into<PathBuf>,
        key_path: impl Into<PathBuf>,
    ) -> Self {
        self.client_identity = Some((cert_path.into(), key_path.into()));
        self
    }

    /// Build a [`rustls::ClientConfig`] from these settings.
    pub fn build_config(&self) -> std::io::Result<Arc<ClientConfig>> {
        let roots = match &self.ca_cert_path {
            Some(ca_path) => load_root_store_from_pem_file(ca_path)?,
            None => RootCertStore {
                roots: webpki_roots::TLS_SERVER_ROOTS.to_vec(),
            },
        };
        let provider = tls_crypto_provider();
        let builder = ClientConfig::builder_with_provider(provider)
            .with_safe_default_protocol_versions()
            .map_err(std::io::Error::other)?
            .with_root_certificates(roots);
        let config = match &self.client_identity {
            Some((cert_path, key_path)) => {
                let certs = load_certs_from_pem_file(cert_path)?;
                let key = load_private_key_from_pem_file(key_path)?;
                builder
                    .with_client_auth_cert(certs, key)
                    .map_err(|e| std::io::Error::other(format!("{}: {e}", cert_path.display())))?
            }
            None => builder.with_no_client_auth(),
        };
        Ok(Arc::new(config))
    }
}

#[derive(Debug, Clone)]
enum PrimaryEndpoint {
    Addr(SocketAddr),
    HostPort { host: String, port: u16 },
}

impl PrimaryEndpoint {
    fn parse(endpoint: &str) -> std::io::Result<(Self, bool)> {
        let (use_tls, authority) = match endpoint.split_once("://") {
            Some(("tls", rest)) => (true, rest),
            Some(("tcp", rest)) => (false, rest),
            Some((scheme, _)) => {
                return Err(std::io::Error::new(
                    std::io::ErrorKind::InvalidInput,
                    format!(
                        "unsupported replication scheme '{scheme}://' (expected tls:// or tcp://)"
                    ),
                ));
            }
            None => (false, endpoint),
        };
        if authority.is_empty()
            || authority.contains(['/', '?', '#', '@'])
            || authority.chars().any(char::is_whitespace)
        {
            return Err(std::io::Error::new(
                std::io::ErrorKind::InvalidInput,
                format!("invalid replication endpoint: '{endpoint}'"),
            ));
        }
        if let Ok(addr) = authority.parse::<SocketAddr>() {
            if addr.port() == 0 {
                return Err(std::io::Error::new(
                    std::io::ErrorKind::InvalidInput,
                    format!("replication endpoint port must be non-zero: '{endpoint}'"),
                ));
            }
            return Ok((Self::Addr(addr), use_tls));
        }
        let Some((host, port_str)) = authority.rsplit_once(':') else {
            return Err(std::io::Error::new(
                std::io::ErrorKind::InvalidInput,
                format!("replication endpoint must include host:port: '{endpoint}'"),
            ));
        };
        if host.is_empty() || host.contains(['[', ']', ':']) {
            return Err(std::io::Error::new(
                std::io::ErrorKind::InvalidInput,
                format!("invalid replication host in endpoint: '{endpoint}'"),
            ));
        }
        if port_str.is_empty() || !port_str.bytes().all(|b| b.is_ascii_digit()) {
            return Err(std::io::Error::new(
                std::io::ErrorKind::InvalidInput,
                format!("invalid port in replication endpoint: '{endpoint}'"),
            ));
        }
        let port: u16 = port_str.parse().map_err(|_| {
            std::io::Error::new(
                std::io::ErrorKind::InvalidInput,
                format!("invalid port in replication endpoint: '{endpoint}'"),
            )
        })?;
        if port == 0 {
            return Err(std::io::Error::new(
                std::io::ErrorKind::InvalidInput,
                format!("replication endpoint port must be non-zero: '{endpoint}'"),
            ));
        }
        Ok((
            Self::HostPort {
                host: host.to_string(),
                port,
            },
            use_tls,
        ))
    }

    async fn connect(&self) -> std::io::Result<TcpStream> {
        match self {
            Self::Addr(addr) => TcpStream::connect(addr).await,
            Self::HostPort { host, port } => TcpStream::connect((host.as_str(), *port)).await,
        }
    }

    fn default_server_name(&self) -> std::io::Result<ServerName<'static>> {
        match self {
            Self::Addr(addr) => Ok(ServerName::from(addr.ip())),
            Self::HostPort { host, .. } => parse_server_name(host),
        }
    }
}

#[derive(Debug, Clone)]
pub struct ReplicaSyncReport {
    pub generation: u64,
    pub commit_id: u64,
    pub pages_received: usize,
    pub total_pages: u64,
}

#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
struct WatermarkSnapshot {
    generation: u64,
    commit_id: u64,
}

struct StandbyWatermarkInner {
    durable_generation: AtomicU64,
    durable_commit_id: AtomicU64,
    confirmed_syncs: AtomicU64,
    /// Serializes atomic watermark updates with `watch::Sender` updates so concurrent replica
    /// ACKs always publish monotonically non-decreasing `(generation, commit_id)` snapshots.
    update_lock: parking_lot::Mutex<()>,
    tx: watch::Sender<WatermarkSnapshot>,
}

/// Tracks the highest checkpoint generation and commit ID durably acknowledged (`KACK`) by at
/// least one authenticated standby replica.
///
/// Obtain a cloneable handle via [`ReplicationPrimary::standby_watermark`] before calling
/// [`ReplicationPrimary::serve`].
#[derive(Clone)]
pub struct StandbyWatermark {
    inner: Arc<StandbyWatermarkInner>,
}

impl std::fmt::Debug for StandbyWatermark {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("StandbyWatermark")
            .field("durable_generation", &self.durable_generation())
            .field("durable_commit_id", &self.durable_commit_id())
            .field("confirmed_syncs", &self.confirmed_syncs())
            .finish()
    }
}

impl StandbyWatermark {
    fn new() -> Self {
        let (tx, _rx) = watch::channel(WatermarkSnapshot::default());
        Self {
            inner: Arc::new(StandbyWatermarkInner {
                durable_generation: AtomicU64::new(0),
                durable_commit_id: AtomicU64::new(0),
                confirmed_syncs: AtomicU64::new(0),
                update_lock: parking_lot::Mutex::new(()),
                tx,
            }),
        }
    }

    /// Highest checkpoint generation durably confirmed by a standby replica.
    pub fn durable_generation(&self) -> u64 {
        self.inner.durable_generation.load(Ordering::Acquire)
    }

    /// Highest commit ID durably confirmed by a standby replica.
    pub fn durable_commit_id(&self) -> u64 {
        self.inner.durable_commit_id.load(Ordering::Acquire)
    }

    /// Total number of authenticated durable `KACK` confirmations received from standbys.
    pub fn confirmed_syncs(&self) -> u64 {
        self.inner.confirmed_syncs.load(Ordering::Acquire)
    }

    /// Wait until at least one standby has durably acknowledged `commit_id >= target_commit_id`.
    ///
    /// Returns `Ok(durable_commit_id)` once reached, or `Err(ErrorKind::TimedOut)` if `timeout`
    /// elapses before a standby confirms it.
    pub async fn wait_for_commit(
        &self,
        target_commit_id: u64,
        timeout: Duration,
    ) -> std::io::Result<u64> {
        let current = self.durable_commit_id();
        if current >= target_commit_id {
            return Ok(current);
        }
        let mut rx = self.inner.tx.subscribe();
        let current = rx.borrow_and_update().commit_id;
        if current >= target_commit_id {
            return Ok(current);
        }
        match tokio::time::timeout(
            timeout,
            rx.wait_for(|snap| snap.commit_id >= target_commit_id),
        )
        .await
        {
            Ok(Ok(snap)) => Ok(snap.commit_id),
            Ok(Err(_)) => Err(std::io::Error::new(
                std::io::ErrorKind::BrokenPipe,
                "standby watermark channel closed",
            )),
            Err(_) => Err(std::io::Error::new(
                std::io::ErrorKind::TimedOut,
                format!(
                    "timed out waiting for standby commit_id >= {target_commit_id} (durable={})",
                    self.durable_commit_id()
                ),
            )),
        }
    }

    /// Wait until at least one standby has durably acknowledged `generation >= target_generation`.
    ///
    /// Returns `Ok(durable_generation)` once reached, or `Err(ErrorKind::TimedOut)` if `timeout`
    /// elapses before a standby confirms it.
    pub async fn wait_for_generation(
        &self,
        target_generation: u64,
        timeout: Duration,
    ) -> std::io::Result<u64> {
        let current = self.durable_generation();
        if current >= target_generation {
            return Ok(current);
        }
        let mut rx = self.inner.tx.subscribe();
        let current = rx.borrow_and_update().generation;
        if current >= target_generation {
            return Ok(current);
        }
        match tokio::time::timeout(
            timeout,
            rx.wait_for(|snap| snap.generation >= target_generation),
        )
        .await
        {
            Ok(Ok(snap)) => Ok(snap.generation),
            Ok(Err(_)) => Err(std::io::Error::new(
                std::io::ErrorKind::BrokenPipe,
                "standby watermark channel closed",
            )),
            Err(_) => Err(std::io::Error::new(
                std::io::ErrorKind::TimedOut,
                format!(
                    "timed out waiting for standby generation >= {target_generation} (durable={})",
                    self.durable_generation()
                ),
            )),
        }
    }

    fn record_ack(&self, generation: u64, commit_id: u64) {
        let _guard = self.inner.update_lock.lock();
        let new_gen = self
            .inner
            .durable_generation
            .fetch_max(generation, Ordering::AcqRel)
            .max(generation);
        let new_commit = self
            .inner
            .durable_commit_id
            .fetch_max(commit_id, Ordering::AcqRel)
            .max(commit_id);
        self.inner.confirmed_syncs.fetch_add(1, Ordering::AcqRel);
        let next = WatermarkSnapshot {
            generation: new_gen,
            commit_id: new_commit,
        };
        self.inner.tx.send_if_modified(|current| {
            if *current != next {
                *current = next;
                true
            } else {
                false
            }
        });
    }
}

/// Primary replication server: serves incremental 4KB CoW page deltas over TCP (optionally TLS).
pub struct ReplicationPrimary {
    store: KvistStore,
    secret: String,
    tls: Option<TlsAcceptor>,
    watermark: StandbyWatermark,
    ack_timeout: Duration,
}

impl ReplicationPrimary {
    pub fn new(store: KvistStore) -> Self {
        Self {
            store,
            secret: String::new(),
            tls: None,
            watermark: StandbyWatermark::new(),
            ack_timeout: ACK_TIMEOUT,
        }
    }

    /// Cloneable handle tracking the highest checkpoint generation and commit ID durably
    /// acknowledged (`KACK`) by standby replicas.
    pub fn standby_watermark(&self) -> StandbyWatermark {
        self.watermark.clone()
    }

    /// Only serve replicas that know `secret`. Required to listen beyond loopback.
    /// Enable TLS with [`Self::with_tls`] or [`Self::with_tls_config`] to encrypt the page stream.
    pub fn with_secret(mut self, secret: impl Into<String>) -> Self {
        self.secret = secret.into();
        self
    }

    /// Require TLS on all incoming replication connections using PEM certificate/key files
    /// (and optional client CA for mTLS).
    pub fn with_tls(self, tls: &ReplicationServerTls) -> std::io::Result<Self> {
        Ok(self.with_tls_config(tls.build_config()?))
    }

    /// Require TLS on all incoming replication connections using a pre-built `rustls` config.
    pub fn with_tls_config(mut self, config: Arc<ServerConfig>) -> Self {
        self.tls = Some(TlsAcceptor::from(config));
        self
    }

    /// Override how long the primary waits after flushing the page stream for a replica's
    /// optional durable `KACK` frame. Default: 10 seconds.
    pub fn with_ack_timeout(mut self, timeout: Duration) -> Self {
        self.ack_timeout = timeout;
        self
    }

    pub async fn serve(
        &self,
        listener: TcpListener,
        mut shutdown: watch::Receiver<bool>,
    ) -> std::io::Result<()> {
        if self.secret.is_empty() && !listener.local_addr()?.ip().is_loopback() {
            return Err(denied(
                "replication without a secret is only allowed on loopback addresses",
            ));
        }
        loop {
            tokio::select! {
                changed = shutdown.changed() => {
                    if changed.is_err() || *shutdown.borrow() {
                        break;
                    }
                }
                acc = listener.accept() => {
                    let (stream, _) = match acc {
                        Ok(conn) => conn,
                        Err(e) => {
                            tracing::warn!(error = %e, "replication accept failed");
                            tokio::time::sleep(std::time::Duration::from_millis(50)).await;
                            continue;
                        }
                    };
                    let store = self.store.clone();
                    let secret = self.secret.clone();
                    let tls = self.tls.clone();
                    let watermark = self.watermark.clone();
                    let ack_timeout = self.ack_timeout;
                    tokio::spawn(async move {
                        let res = match tls {
                            Some(acceptor) => {
                                match tokio::time::timeout(
                                    HANDSHAKE_TIMEOUT,
                                    acceptor.accept(stream),
                                )
                                .await
                                {
                                    Ok(Ok(tls_stream)) => {
                                        handle_replica_conn(
                                            tls_stream,
                                            store,
                                            &secret,
                                            watermark,
                                            ack_timeout,
                                        )
                                        .await
                                    }
                                    Ok(Err(e)) => Err(e),
                                    Err(elapsed) => Err(elapsed.into()),
                                }
                            }
                            None => {
                                handle_replica_conn(stream, store, &secret, watermark, ack_timeout)
                                    .await
                            }
                        };
                        if let Err(e) = res {
                            tracing::warn!(error = %e, "replication connection failed");
                        }
                    });
                }
            }
        }
        Ok(())
    }
}

enum AckRead {
    /// Peer closed the connection before sending any ACK byte (legacy replica or dropped).
    Eof,
    /// Received a complete 44-byte `KACK` frame.
    Frame([u8; ACK_FRAME_LEN]),
}

async fn read_optional_ack<S>(stream: &mut S) -> std::io::Result<AckRead>
where
    S: AsyncRead + Unpin,
{
    let mut buf = [0u8; ACK_FRAME_LEN];
    let mut read = 0usize;
    while read < ACK_FRAME_LEN {
        match stream.read(&mut buf[read..]).await {
            Ok(0) => {
                if read == 0 {
                    return Ok(AckRead::Eof);
                }
                return Err(std::io::Error::new(
                    std::io::ErrorKind::UnexpectedEof,
                    format!("truncated replica KACK frame ({read}/{ACK_FRAME_LEN} bytes)"),
                ));
            }
            Ok(n) => read += n,
            Err(e) if e.kind() == std::io::ErrorKind::Interrupted => continue,
            Err(e) if read == 0 && e.kind() == std::io::ErrorKind::UnexpectedEof => {
                // TLS peer closed the TCP socket without close_notify before sending any ACK byte.
                return Ok(AckRead::Eof);
            }
            Err(e) => return Err(e),
        }
    }
    Ok(AckRead::Frame(buf))
}

async fn handle_replica_conn<S>(
    mut stream: S,
    store: KvistStore,
    secret: &str,
    watermark: StandbyWatermark,
    ack_timeout: Duration,
) -> std::io::Result<()>
where
    S: AsyncRead + AsyncWrite + Unpin,
{
    // Handshake: -> [32B server nonce]  <- [4B magic] [32B client nonce] [32B mac]  -> [32B mac]
    let server_nonce: [u8; 32] = rand::random();
    tokio::time::timeout(HANDSHAKE_TIMEOUT, async {
        stream.write_all(&server_nonce).await?;
        stream.flush().await
    })
    .await??;
    let mut hello = [0u8; 68];
    tokio::time::timeout(HANDSHAKE_TIMEOUT, stream.read_exact(&mut hello)).await??;
    if &hello[..4] != REPL_MAGIC {
        return Err(std::io::Error::new(
            std::io::ErrorKind::InvalidData,
            "bad replication magic",
        ));
    }
    let client_nonce: [u8; 32] = hello[4..36].try_into().unwrap();
    let mac: [u8; 32] = hello[36..].try_into().unwrap();
    let expected = handshake_mac(secret, b"replica", &server_nonce, &client_nonce);
    if !mac_matches(&mac, &expected) {
        return Err(denied("replica presented a wrong replication secret"));
    }
    let proof = handshake_mac(secret, b"primary", &server_nonce, &client_nonce);
    tokio::time::timeout(HANDSHAKE_TIMEOUT, async {
        stream.write_all(&proof).await?;
        stream.flush().await
    })
    .await??;

    // Request format: [4B known_count] { [8B page_id] [32B sha256] }*
    // Pages that the primary does not have (any more, after a vacuum) are skipped, so the memory
    // for this is limited by the size of the database, whatever the replica sends.
    let next_page_id = store.stats().next_page_id;
    let mut reader = tokio::io::BufReader::with_capacity(64 * 1024, &mut stream);
    let known_count = tokio::time::timeout(REQUEST_TIMEOUT, reader.read_u32()).await??;
    let mut known: HashMap<PageId, [u8; 32]> = HashMap::new();
    let mut digest = Sha256::new();
    digest.update(known_count.to_be_bytes());
    let mut entry_buf = [0u8; 40];
    for _ in 0..known_count {
        tokio::time::timeout(REQUEST_TIMEOUT, reader.read_exact(&mut entry_buf)).await??;
        digest.update(entry_buf);
        let pid = u64::from_be_bytes(entry_buf[0..8].try_into().unwrap());
        if pid < next_page_id {
            known.insert(pid, entry_buf[8..40].try_into().unwrap());
        }
    }
    drop(reader);

    // Stream changed pages from a pinned checkpoint off the Tokio worker thread using a
    // bounded 64-page (256 KiB) channel so concurrent initial syncs use constant memory.
    let (hdr_tx, hdr_rx) = tokio::sync::oneshot::channel::<std::io::Result<(u64, u64, u64, u32)>>();
    let (page_tx, mut page_rx) =
        tokio::sync::mpsc::channel::<std::io::Result<(PageId, [u8; PAGE_SIZE])>>(64);
    let producer = tokio::task::spawn_blocking(move || {
        let other = |e: kvist_store::StoreError| std::io::Error::other(e.to_string());
        let checkpoint = match store.read_checkpoint().map_err(other) {
            Ok(c) => c,
            Err(e) => {
                let _ = hdr_tx.send(Err(e));
                return;
            }
        };
        let active_sb = checkpoint.active_superblock_page();
        let generation = checkpoint.generation();
        let total_pages = checkpoint.total_pages();
        // Extract the exact commit ID covered by THIS pinned checkpoint snapshot from its encoded
        // superblock (`commit_seq`, falling back to `main`'s pinned head for an initial commit-1
        // checkpoint) so we never over-report commits that land after `read_checkpoint()`.
        let sb_page = match checkpoint.read_page(active_sb).map_err(other) {
            Ok(p) => p,
            Err(e) => {
                let _ = hdr_tx.send(Err(e));
                return;
            }
        };
        let sb = match Superblock::decode(&sb_page).map_err(other) {
            Ok(s) => s,
            Err(e) => {
                let _ = hdr_tx.send(Err(e));
                return;
            }
        };
        let max_branch_head = store
            .list_branches()
            .into_iter()
            .filter_map(|b| checkpoint.branch_head(&b.name).ok())
            .map(|c| c.0)
            .max()
            .unwrap_or(0);
        let checkpoint_commit_id = sb.commit_seq.max(max_branch_head);
        let mut changed_pids = Vec::new();
        for pid in 0..total_pages {
            if pid < FIRST_DATA_PAGE && pid != active_sb {
                continue;
            }
            match checkpoint.read_page_checked(pid).map_err(other) {
                Ok(page) => {
                    let hash: [u8; 32] = Sha256::digest(page).into();
                    if known.get(&pid) != Some(&hash) {
                        changed_pids.push(pid);
                    }
                }
                Err(e) => {
                    let _ = hdr_tx.send(Err(e));
                    return;
                }
            }
        }
        if hdr_tx
            .send(Ok((
                generation,
                checkpoint_commit_id,
                total_pages,
                changed_pids.len() as u32,
            )))
            .is_err()
        {
            return;
        }
        for pid in changed_pids {
            let item = checkpoint.read_page(pid).map_err(other).map(|p| (pid, p));
            if page_tx.blocking_send(item).is_err() {
                return;
            }
        }
    });

    let (generation, checkpoint_commit_id, total_pages, delta_count) = hdr_rx
        .await
        .map_err(|_| std::io::Error::other("replication producer aborted"))??;

    // Response format: [4B magic "KREP"] [8B gen] [8B total_pages] [4B delta_count]
    //                  { [8B pid] [4096B page] }* [32B mac of the request and all of this]
    // Enforce per-write timeouts so a stalled replica drops `page_rx`, unblocks the producer,
    // and releases `CheckpointReader`'s GC read lock promptly.
    let mut writer = tokio::io::BufWriter::with_capacity(64 * 1024, &mut stream);
    let header = [
        REPL_MAGIC.as_slice(),
        &generation.to_be_bytes(),
        &total_pages.to_be_bytes(),
        &delta_count.to_be_bytes(),
    ]
    .concat();
    digest.update(&header);
    tokio::time::timeout(REQUEST_TIMEOUT, writer.write_all(&header)).await??;
    while let Some(item) = page_rx.recv().await {
        let (pid, page) = item?;
        digest.update(pid.to_be_bytes());
        digest.update(page);
        tokio::time::timeout(REQUEST_TIMEOUT, async {
            writer.write_u64(pid).await?;
            writer.write_all(&page).await?;
            Ok::<(), std::io::Error>(())
        })
        .await??;
    }
    let mac = stream_mac(secret, &server_nonce, &client_nonce, digest);
    tokio::time::timeout(REQUEST_TIMEOUT, async {
        writer.write_all(&mac).await?;
        writer.flush().await
    })
    .await??;
    drop(writer);
    // Ensure `CheckpointReader` (and its GC read lock) is dropped before waiting for `KACK`.
    let _ = producer.await;

    // Wait for optional authenticated durable confirmation frame from the replica:
    //   [4B "KACK"][8B confirmed_generation][32B mac]
    // Legacy replicas close the stream immediately after verifying the response MAC (EOF),
    // which succeeds without advancing the durable standby watermark.
    let ack_res = match tokio::time::timeout(ack_timeout, read_optional_ack(&mut stream)).await {
        Ok(Ok(AckRead::Eof)) => Ok(()),
        Ok(Ok(AckRead::Frame(frame))) => {
            if &frame[0..4] != ACK_MAGIC {
                Err(invalid("bad replica KACK magic"))
            } else {
                let confirmed_gen = u64::from_be_bytes(frame[4..12].try_into().unwrap());
                let ack_tag: [u8; 32] = frame[12..44].try_into().unwrap();
                let expected = ack_mac(secret, &server_nonce, &client_nonce, confirmed_gen);
                if !mac_matches(&ack_tag, &expected) {
                    Err(denied("replica sent a forged or corrupted KACK MAC"))
                } else if confirmed_gen != generation {
                    Err(invalid(format!(
                        "replica KACK generation mismatch: expected {generation}, got {confirmed_gen}"
                    )))
                } else {
                    watermark.record_ack(generation, checkpoint_commit_id);
                    Ok(())
                }
            }
        }
        Ok(Err(e)) => Err(e),
        Err(_) => {
            tracing::debug!(
                generation,
                "timed out waiting for replica KACK; leaving standby watermark unchanged"
            );
            Ok(())
        }
    };

    let _ = tokio::time::timeout(REQUEST_TIMEOUT, stream.shutdown()).await;
    ack_res
}

/// The next version of the data file. Deleted when dropped, unless it was renamed: also if the sync
/// fails or gets cancelled.
struct StagedFile {
    path: PathBuf,
    file: File,
    renamed: bool,
    /// Until it is gone, nobody else may use the directory.
    _dir_lock: Arc<DirLock>,
}

impl Drop for StagedFile {
    fn drop(&mut self) {
        if !self.renamed {
            let _ = fs::remove_file(&self.path);
        }
    }
}

impl StagedFile {
    /// Start with a copy of the current data file. Also returns the hashes of its pages.
    fn copy_of(
        data_path: &Path,
        dir_lock: Arc<DirLock>,
    ) -> std::io::Result<(Self, HashMap<PageId, [u8; 32]>)> {
        static TMP_SEQ: AtomicU64 = AtomicU64::new(1);
        let seq = TMP_SEQ.fetch_add(1, Ordering::Relaxed);
        let path =
            data_path.with_file_name(format!("kvist.data.sync.{}.{seq}.tmp", std::process::id()));
        let mut opts = OpenOptions::new();
        opts.create(true).read(true).write(true).truncate(true);
        #[cfg(unix)]
        std::os::unix::fs::OpenOptionsExt::mode(&mut opts, 0o600);
        let mut staged = Self {
            file: opts.open(&path)?,
            path,
            renamed: false,
            _dir_lock: dir_lock,
        };
        match File::open(data_path) {
            Ok(mut existing) => std::io::copy(&mut existing, &mut staged.file)?,
            Err(e) if e.kind() == std::io::ErrorKind::NotFound => 0,
            Err(e) => return Err(e),
        };

        // Hash what is really there, instead of remembering what was received. This way a replica
        // can go on after a restart, and gets damaged pages again.
        let mut known = HashMap::new();
        staged.file.seek(SeekFrom::Start(0))?;
        let mut reader = std::io::BufReader::with_capacity(256 * 1024, &staged.file);
        let mut page = [0u8; PAGE_SIZE];
        for pid in 0.. {
            match reader.read_exact(&mut page) {
                Ok(()) => known.insert(pid, Sha256::digest(page).into()),
                Err(e) if e.kind() == std::io::ErrorKind::UnexpectedEof => break,
                Err(e) => return Err(e),
            };
        }
        Ok((staged, known))
    }

    fn write_page(&mut self, pid: PageId, page: &[u8; PAGE_SIZE]) -> std::io::Result<()> {
        self.file.seek(SeekFrom::Start(pid * PAGE_SIZE as u64))?;
        self.file.write_all(page)
    }

    fn mark_renamed(&mut self) {
        self.renamed = true;
    }
}

fn invalid(what: impl Into<String>) -> std::io::Error {
    std::io::Error::new(std::io::ErrorKind::InvalidData, what.into())
}

fn sync_dir(dir: &Path) -> std::io::Result<()> {
    #[cfg(unix)]
    File::open(dir)?.sync_all()?;
    #[cfg(not(unix))]
    let _ = dir;
    Ok(())
}

enum ReplicationStream {
    Plain(TcpStream),
    Tls(Box<tokio_rustls::client::TlsStream<TcpStream>>),
}

impl ReplicationStream {
    async fn write_all(&mut self, buf: &[u8]) -> std::io::Result<()> {
        match self {
            Self::Plain(s) => s.write_all(buf).await,
            Self::Tls(s) => s.write_all(buf).await,
        }
    }

    async fn flush(&mut self) -> std::io::Result<()> {
        match self {
            Self::Plain(s) => s.flush().await,
            Self::Tls(s) => s.flush().await,
        }
    }

    async fn shutdown(&mut self) -> std::io::Result<()> {
        match self {
            Self::Plain(s) => s.shutdown().await,
            Self::Tls(s) => s.shutdown().await,
        }
    }
}

struct PendingAck {
    stream: ReplicationStream,
    server_nonce: [u8; 32],
    client_nonce: [u8; 32],
    generation: u64,
}

async fn send_ack(mut pending: PendingAck, secret: &str, timeout: Duration) -> std::io::Result<()> {
    let tag = ack_mac(
        secret,
        &pending.server_nonce,
        &pending.client_nonce,
        pending.generation,
    );
    let mut frame = [0u8; ACK_FRAME_LEN];
    frame[0..4].copy_from_slice(ACK_MAGIC);
    frame[4..12].copy_from_slice(&pending.generation.to_be_bytes());
    frame[12..44].copy_from_slice(&tag);
    tokio::time::timeout(timeout, async {
        pending.stream.write_all(&frame).await?;
        pending.stream.flush().await?;
        let _ = pending.stream.shutdown().await;
        Ok::<(), std::io::Error>(())
    })
    .await?
}

/// Snapshot of a [`ReplicaFollower`]'s health and replication progress.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct ReplicaStatus {
    pub sync_count: u64,
    pub consecutive_errors: u64,
    pub last_error: Option<String>,
    pub latest_generation: u64,
    pub latest_commit_id: u64,
}

struct ReplicaHandleInner {
    store: std::sync::RwLock<Option<Arc<KvistStore>>>,
    latest_generation: AtomicU64,
    latest_commit_id: AtomicU64,
    commit_tx: watch::Sender<u64>,
    status: std::sync::RwLock<ReplicaStatus>,
}

/// Cloneable reader handle for a continuously running [`ReplicaFollower`].
///
/// Provides lock-free access to commit/generation watermarks, instant snapshots of the latest
/// read-only `Arc<KvistStore>`, and read-your-writes [`Self::wait_for_commit`].
#[derive(Clone)]
pub struct ReplicaHandle {
    inner: Arc<ReplicaHandleInner>,
}

impl std::fmt::Debug for ReplicaHandle {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("ReplicaHandle")
            .field("has_store", &self.store().is_some())
            .field("latest_generation", &self.latest_generation())
            .field("latest_commit_id", &self.latest_commit_id())
            .field("status", &self.status())
            .finish()
    }
}

impl ReplicaHandle {
    fn new(initial_store: Option<KvistStore>, last_commit_id: u64) -> Self {
        let (store, initial_gen, initial_commit) = match initial_store {
            Some(s) => {
                let generation = s.stats().checkpoint_generation;
                let cid = s
                    .latest_commits(1)
                    .first()
                    .map(|c| c.id.0)
                    .unwrap_or(0)
                    .max(last_commit_id);
                (Some(Arc::new(s)), generation, cid)
            }
            None => (None, 0, last_commit_id),
        };
        let (commit_tx, _rx) = watch::channel(initial_commit);
        Self {
            inner: Arc::new(ReplicaHandleInner {
                store: std::sync::RwLock::new(store),
                latest_generation: AtomicU64::new(initial_gen),
                latest_commit_id: AtomicU64::new(initial_commit),
                commit_tx,
                status: std::sync::RwLock::new(ReplicaStatus {
                    sync_count: 0,
                    consecutive_errors: 0,
                    last_error: None,
                    latest_generation: initial_gen,
                    latest_commit_id: initial_commit,
                }),
            }),
        }
    }

    /// Latest atomically installed read-only `KvistStore` snapshot, if at least one sync has
    /// succeeded.
    pub fn store(&self) -> Option<Arc<KvistStore>> {
        self.inner
            .store
            .read()
            .unwrap_or_else(|poisoned| poisoned.into_inner())
            .clone()
    }

    /// Highest commit ID installed in [`Self::store`].
    pub fn latest_commit_id(&self) -> u64 {
        self.inner.latest_commit_id.load(Ordering::Acquire)
    }

    /// Highest checkpoint generation installed in [`Self::store`].
    pub fn latest_generation(&self) -> u64 {
        self.inner.latest_generation.load(Ordering::Acquire)
    }

    /// Current sync health and error counters for the follower.
    pub fn status(&self) -> ReplicaStatus {
        self.inner
            .status
            .read()
            .unwrap_or_else(|poisoned| poisoned.into_inner())
            .clone()
    }

    /// Wait until the follower has atomically installed a snapshot with
    /// `commit_id >= target_commit_id` (providing read-your-writes visibility on [`Self::store`]).
    ///
    /// Valid KvistStore commit IDs start at `1`; passing `0` returns immediately with the current
    /// watermark. Returns `Ok(latest_commit_id)` once reached, or `Err(ErrorKind::TimedOut)` if
    /// `timeout` elapses first.
    pub async fn wait_for_commit(
        &self,
        target_commit_id: u64,
        timeout: Duration,
    ) -> std::io::Result<u64> {
        let current = self.latest_commit_id();
        if current >= target_commit_id {
            return Ok(current);
        }
        let mut rx = self.inner.commit_tx.subscribe();
        let current = *rx.borrow_and_update();
        if current >= target_commit_id {
            return Ok(current);
        }
        match tokio::time::timeout(timeout, rx.wait_for(|&cid| cid >= target_commit_id)).await {
            Ok(Ok(cid)) => Ok(*cid),
            Ok(Err(_)) => Err(std::io::Error::new(
                std::io::ErrorKind::BrokenPipe,
                "replica follower commit channel closed",
            )),
            Err(_) => Err(std::io::Error::new(
                std::io::ErrorKind::TimedOut,
                format!(
                    "timed out waiting for replica commit_id >= {target_commit_id} (latest={})",
                    self.latest_commit_id()
                ),
            )),
        }
    }

    fn record_sync(&self, store: KvistStore, report: &ReplicaSyncReport) {
        // Install the new store snapshot BEFORE advancing commit watermarks or notifying
        // waiters so any caller waking from `wait_for_commit` immediately observes the new store.
        {
            let mut guard = self
                .inner
                .store
                .write()
                .unwrap_or_else(|poisoned| poisoned.into_inner());
            *guard = Some(Arc::new(store));
        }

        let generation = self
            .inner
            .latest_generation
            .fetch_max(report.generation, Ordering::AcqRel)
            .max(report.generation);
        let cid = self
            .inner
            .latest_commit_id
            .fetch_max(report.commit_id, Ordering::AcqRel)
            .max(report.commit_id);

        {
            let mut status = self
                .inner
                .status
                .write()
                .unwrap_or_else(|poisoned| poisoned.into_inner());
            status.sync_count += 1;
            status.consecutive_errors = 0;
            status.last_error = None;
            status.latest_generation = generation;
            status.latest_commit_id = cid;
        }

        self.inner.commit_tx.send_if_modified(|current| {
            if cid > *current {
                *current = cid;
                true
            } else {
                false
            }
        });
    }

    fn record_error(&self, err: &std::io::Error) -> u64 {
        let mut status = self
            .inner
            .status
            .write()
            .unwrap_or_else(|poisoned| poisoned.into_inner());
        status.consecutive_errors += 1;
        status.last_error = Some(err.to_string());
        status.consecutive_errors
    }
}

/// Continuously syncing background replica task created by [`ReplicationReplica::spawn_follower`].
pub struct ReplicaFollower {
    handle: ReplicaHandle,
    task: tokio::task::JoinHandle<()>,
}

impl std::fmt::Debug for ReplicaFollower {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("ReplicaFollower")
            .field("handle", &self.handle)
            .field("finished", &self.task.is_finished())
            .finish()
    }
}

impl ReplicaFollower {
    /// Cloneable handle for querying the replica store, status, and commit watermarks.
    pub fn handle(&self) -> ReplicaHandle {
        self.handle.clone()
    }

    pub fn store(&self) -> Option<Arc<KvistStore>> {
        self.handle.store()
    }

    pub fn latest_commit_id(&self) -> u64 {
        self.handle.latest_commit_id()
    }

    pub fn latest_generation(&self) -> u64 {
        self.handle.latest_generation()
    }

    pub fn status(&self) -> ReplicaStatus {
        self.handle.status()
    }

    pub async fn wait_for_commit(
        &self,
        target_commit_id: u64,
        timeout: Duration,
    ) -> std::io::Result<u64> {
        self.handle.wait_for_commit(target_commit_id, timeout).await
    }

    /// Immediately cancel the background follower task.
    pub fn abort(&self) {
        self.task.abort();
    }

    /// Wait for the follower task to exit cleanly after its shutdown signal fires.
    pub async fn join(self) -> std::io::Result<()> {
        self.task.await.map_err(std::io::Error::other)
    }
}

async fn wait_for_shutdown(shutdown: &mut watch::Receiver<bool>) {
    loop {
        if *shutdown.borrow() {
            return;
        }
        if shutdown.changed().await.is_err() {
            return;
        }
    }
}

async fn wait_or_shutdown(delay: Duration, shutdown: &mut watch::Receiver<bool>) -> bool {
    if *shutdown.borrow() {
        return true;
    }
    if delay.is_zero() {
        tokio::task::yield_now().await;
        return *shutdown.borrow();
    }
    tokio::select! {
        biased;
        () = wait_for_shutdown(shutdown) => true,
        () = tokio::time::sleep(delay) => *shutdown.borrow(),
    }
}

/// Read-Replica client: pulls ONLY changed 4KB CoW pages from a `ReplicationPrimary` over TCP
/// (optionally TLS) and atomically refreshes its local `KvistStore` with zero WAL replay!
///
/// The primary has to confirm what it sent, which older versions do not do: upgrade it first.
pub struct ReplicationReplica {
    endpoint: PrimaryEndpoint,
    local_dir: PathBuf,
    store: Option<KvistStore>,
    last_commit_id: u64,
    secret: String,
    timeout: Duration,
    tls: Option<TlsConnector>,
    server_name: Option<ServerName<'static>>,
}

impl ReplicationReplica {
    pub fn new(primary_addr: SocketAddr, local_dir: impl Into<PathBuf>) -> Self {
        Self {
            endpoint: PrimaryEndpoint::Addr(primary_addr),
            local_dir: local_dir.into(),
            store: None,
            last_commit_id: 0,
            secret: String::new(),
            timeout: REQUEST_TIMEOUT,
            tls: None,
            server_name: None,
        }
    }

    /// Connect to a primary by URL or `host:port`.
    ///
    /// - `tls://host:port` enables TLS using the default `webpki-roots` trust store and `host` as
    ///   the TLS server name (SNI). Call [`Self::with_tls`] to override the CA, SNI, or client cert.
    /// - `tcp://host:port` or `host:port` connects over plaintext unless TLS is configured.
    pub fn from_url(endpoint: &str, local_dir: impl Into<PathBuf>) -> std::io::Result<Self> {
        let (parsed, use_tls) = PrimaryEndpoint::parse(endpoint)?;
        let tls = if use_tls {
            Some(TlsConnector::from(
                ReplicationClientTls::new().build_config()?,
            ))
        } else {
            None
        };
        Ok(Self {
            endpoint: parsed,
            local_dir: local_dir.into(),
            store: None,
            last_commit_id: 0,
            secret: String::new(),
            timeout: REQUEST_TIMEOUT,
            tls,
            server_name: None,
        })
    }

    /// The secret given to [`ReplicationPrimary::with_secret`].
    pub fn with_secret(mut self, secret: impl Into<String>) -> Self {
        self.secret = secret.into();
        self
    }

    /// Enable TLS using [`ReplicationClientTls`] (custom CA or default `webpki-roots`, optional
    /// SNI override, and optional mTLS client certificate/key).
    pub fn with_tls(mut self, tls: &ReplicationClientTls) -> std::io::Result<Self> {
        let config = tls.build_config()?;
        if let Some(name) = &tls.server_name {
            self.server_name = Some(parse_server_name(name)?);
        }
        self.tls = Some(TlsConnector::from(config));
        Ok(self)
    }

    /// Enable TLS using a pre-built [`rustls::ClientConfig`].
    pub fn with_tls_config(mut self, config: Arc<ClientConfig>) -> Self {
        self.tls = Some(TlsConnector::from(config));
        self
    }

    /// Override the TLS server name (SNI and certificate verification) when TLS is enabled.
    pub fn with_server_name(mut self, server_name: impl Into<String>) -> std::io::Result<Self> {
        self.server_name = Some(parse_server_name(&server_name.into())?);
        Ok(self)
    }

    /// Give up on a primary that is silent for this long. It gets 60 times as long to prepare its
    /// answer, for which it reads the whole database. Default: 30 seconds.
    pub fn with_timeout(mut self, timeout: Duration) -> Self {
        self.timeout = timeout;
        self
    }

    pub fn store(&self) -> Option<&KvistStore> {
        self.store.as_ref()
    }

    /// Validate TLS settings before doing any disk or network I/O.
    fn resolve_tls_server_name(&self) -> std::io::Result<Option<ServerName<'static>>> {
        if self.tls.is_none() {
            if self.server_name.is_some() {
                return Err(std::io::Error::new(
                    std::io::ErrorKind::InvalidInput,
                    "TLS server_name is set, but TLS is not enabled on this replica",
                ));
            }
            return Ok(None);
        }
        match &self.server_name {
            Some(name) => Ok(Some(name.clone())),
            None => self.endpoint.default_server_name().map(Some),
        }
    }

    /// Get the changed pages from the primary, write them to `staged`, and return the open
    /// stream so `sync_once` can send the authenticated `KACK` only after local durability.
    async fn receive(
        &self,
        staged: &mut StagedFile,
        known: &HashMap<PageId, [u8; 32]>,
        tls_server_name: Option<ServerName<'static>>,
    ) -> std::io::Result<(ReplicaSyncReport, PendingAck)> {
        let limit = self.timeout;
        let tcp = tokio::time::timeout(limit, self.endpoint.connect()).await??;
        match (&self.tls, tls_server_name) {
            (Some(connector), Some(server_name)) => {
                let tls_stream =
                    tokio::time::timeout(limit, connector.connect(server_name, tcp)).await??;
                let (report, stream, server_nonce, client_nonce) =
                    self.receive_over(tls_stream, staged, known).await?;
                let pending = PendingAck {
                    stream: ReplicationStream::Tls(Box::new(stream)),
                    server_nonce,
                    client_nonce,
                    generation: report.generation,
                };
                Ok((report, pending))
            }
            (None, None) => {
                let (report, stream, server_nonce, client_nonce) =
                    self.receive_over(tcp, staged, known).await?;
                let pending = PendingAck {
                    stream: ReplicationStream::Plain(stream),
                    server_nonce,
                    client_nonce,
                    generation: report.generation,
                };
                Ok((report, pending))
            }
            _ => Err(std::io::Error::new(
                std::io::ErrorKind::InvalidInput,
                "inconsistent TLS configuration on replication replica",
            )),
        }
    }

    async fn receive_over<S>(
        &self,
        mut stream: S,
        staged: &mut StagedFile,
        known: &HashMap<PageId, [u8; 32]>,
    ) -> std::io::Result<(ReplicaSyncReport, S, [u8; 32], [u8; 32])>
    where
        S: AsyncRead + AsyncWrite + Unpin,
    {
        let limit = self.timeout;
        let mut server_nonce = [0u8; 32];
        tokio::time::timeout(limit, stream.read_exact(&mut server_nonce)).await??;
        let client_nonce: [u8; 32] = rand::random();
        let mac = handshake_mac(&self.secret, b"replica", &server_nonce, &client_nonce);
        let hello = [REPL_MAGIC.as_slice(), &client_nonce, &mac].concat();
        tokio::time::timeout(limit, async {
            stream.write_all(&hello).await?;
            stream.flush().await
        })
        .await??;
        let mut proof = [0u8; 32];
        tokio::time::timeout(limit, stream.read_exact(&mut proof))
            .await?
            .map_err(|_| denied("primary rejected the replication secret"))?;
        let expected = handshake_mac(&self.secret, b"primary", &server_nonce, &client_nonce);
        if !mac_matches(&proof, &expected) {
            return Err(denied("primary does not know the replication secret"));
        }

        let mut stream = tokio::io::BufStream::with_capacity(64 * 1024, 64 * 1024, stream);
        let count =
            u32::try_from(known.len()).map_err(|_| invalid("the data file is too large"))?;
        let mut digest = Sha256::new();
        digest.update(count.to_be_bytes());
        tokio::time::timeout(limit, stream.write_u32(count)).await??;
        for (pid, hash) in known {
            let entry = [&pid.to_be_bytes()[..], hash].concat();
            digest.update(&entry);
            tokio::time::timeout(limit, stream.write_all(&entry)).await??;
        }
        tokio::time::timeout(limit, stream.flush()).await??;

        let mut header = [0u8; 24];
        let prepare = limit.saturating_mul(PREPARE_FACTOR);
        tokio::time::timeout(prepare, stream.read_exact(&mut header)).await??;
        digest.update(header);
        if &header[..4] != REPL_MAGIC {
            return Err(invalid("bad replication response magic"));
        }
        let generation = u64::from_be_bytes(header[4..12].try_into().unwrap());
        let total_pages = u64::from_be_bytes(header[12..20].try_into().unwrap());
        let delta_count = u32::from_be_bytes(header[20..].try_into().unwrap());
        let bytes = total_pages.checked_mul(PAGE_SIZE as u64);
        let Some(bytes) = bytes.filter(|_| u64::from(delta_count) <= total_pages) else {
            return Err(invalid("bad replication response header"));
        };
        staged.file.set_len(bytes)?;

        // Only one superblock is sent. The other one is from before, or from someone who opened
        // the replica for writing, and may then be newer.
        let mut superblock = Superblock::initial();
        superblock.generation = generation;
        for pid in (0..FIRST_DATA_PAGE).filter(|pid| *pid != superblock.slot_page_id()) {
            staged.write_page(pid, &[0; PAGE_SIZE])?;
        }
        let mut frame = [0u8; 8 + PAGE_SIZE];
        for _ in 0..delta_count {
            tokio::time::timeout(limit, stream.read_exact(&mut frame)).await??;
            digest.update(frame);
            let (pid, page) = frame.split_first_chunk::<8>().unwrap();
            let pid = u64::from_be_bytes(*pid);
            if pid >= total_pages || (pid < FIRST_DATA_PAGE && pid != superblock.slot_page_id()) {
                return Err(invalid(format!("unexpected page {pid} from the primary")));
            }
            staged.write_page(pid, page.try_into().unwrap())?;
        }
        let mut mac = [0u8; 32];
        tokio::time::timeout(limit, stream.read_exact(&mut mac))
            .await?
            .map_err(|e| {
                let why = "the primary did not confirm the pages; if it runs an older version, upgrade it first";
                std::io::Error::new(e.kind(), format!("{why} ({e})"))
            })?;
        if !mac_matches(
            &mac,
            &stream_mac(&self.secret, &server_nonce, &client_nonce, digest),
        ) {
            return Err(invalid(
                "the pages from the primary were damaged on the way",
            ));
        }
        let inner_stream = stream.into_inner();
        Ok((
            ReplicaSyncReport {
                generation,
                commit_id: 0,
                pages_received: delta_count as usize,
                total_pages,
            },
            inner_stream,
            server_nonce,
            client_nonce,
        ))
    }

    async fn sync_once_internal<F>(
        &mut self,
        mut shutdown: Option<&mut watch::Receiver<bool>>,
        on_installed: F,
    ) -> std::io::Result<Option<ReplicaSyncReport>>
    where
        F: FnOnce(&KvistStore, &ReplicaSyncReport),
    {
        if shutdown.as_deref().is_some_and(|rx| *rx.borrow()) {
            return Ok(None);
        }
        let tls_server_name = self.resolve_tls_server_name()?;
        let data_path = self.local_dir.join("kvist.data");
        let wal_path = self.local_dir.join("kvist.wal");
        let wal_bak = self.local_dir.join("kvist.wal.sync_bak");

        // Copy the existing `kvist.data` BEFORE opening the replication stream so
        // copying a large local file never stalls the primary's response write timeout.
        // Always await this blocking task to completion so `DirLock` is never detached on shutdown.
        let (mut staged, known) = tokio::task::spawn_blocking({
            let (local_dir, data_path) = (self.local_dir.clone(), data_path.clone());
            move || {
                fs::create_dir_all(&local_dir)?;
                // Acquire exclusive directory ownership BEFORE reading the data file so no other
                // writer or replica can replace it between advertising hashes and the final rename.
                let dir_lock = DirLock::acquire(&local_dir)
                    .map_err(|e| std::io::Error::other(e.to_string()))?;
                crate::tiering::remove_stale_tmp_files(&local_dir)?;
                StagedFile::copy_of(&data_path, dir_lock)
            }
        })
        .await
        .map_err(std::io::Error::other)??;

        if shutdown.as_deref().is_some_and(|rx| *rx.borrow()) {
            drop(staged);
            return Ok(None);
        }

        let (mut report, pending_ack) = match shutdown.as_deref_mut() {
            Some(rx) => tokio::select! {
                biased;
                () = wait_for_shutdown(rx) => {
                    drop(staged);
                    return Ok(None);
                }
                res = self.receive(&mut staged, &known, tls_server_name) => res?,
            },
            None => self.receive(&mut staged, &known, tls_server_name).await?,
        };

        if shutdown.as_deref().is_some_and(|rx| *rx.borrow()) {
            drop(pending_ack);
            drop(staged);
            return Ok(None);
        }

        // Complete fsync, openability verification, WAL parking, atomic rename, directory fsync,
        // and read-only reopen BEFORE sending `KACK` to the primary. Always await this blocking
        // task to completion so `DirLock` is released and `local_dir` is quiescent before any
        // graceful shutdown (`follower.join()`) returns.
        let (reopened, commit_id) = tokio::task::spawn_blocking({
            let local_dir = self.local_dir.clone();
            move || -> std::io::Result<(KvistStore, u64)> {
                staged.file.sync_all()?;

                // Never replace a working replica with something that cannot be opened.
                let staged_io = Arc::new(OsFileIo::open(&staged.path).map_err(|e| {
                    invalid(format!("cannot open the pages from the primary: {e}"))
                })?);
                let staged_sb = Superblock::load_latest(&*staged_io).map_err(|e| {
                    invalid(format!("cannot read superblock from the primary: {e}"))
                })?;
                let (wal, clock) = (Arc::new(SimIo::new()), Arc::new(SystemClock));
                let opened =
                    KvistStore::open_with_io(staged_io, wal, clock, StoreConfig::default())
                        .map_err(|e| {
                            invalid(format!("cannot open the pages from the primary: {e}"))
                        })?;
                drop(opened);

                // Park any existing WAL before atomic rename so a crash after rename never replays
                // stale WAL records, while a failed rename restores the prior WAL cleanly.
                let parked_wal = match fs::rename(&wal_path, &wal_bak) {
                    Ok(()) => {
                        sync_dir(&local_dir)?;
                        true
                    }
                    Err(e) if e.kind() == std::io::ErrorKind::NotFound => false,
                    Err(e) => return Err(e),
                };

                if let Err(e) = fs::rename(&staged.path, &data_path) {
                    if parked_wal {
                        let _ = fs::rename(&wal_bak, &wal_path);
                    }
                    return Err(e);
                }
                staged.mark_renamed();
                sync_dir(&local_dir)?;
                if parked_wal {
                    let _ = fs::remove_file(&wal_bak);
                    let _ = sync_dir(&local_dir);
                }

                // Open fresh read-only KvistStore pointing at the newly replicated inode!
                let reopened = KvistStore::open_read_only(&local_dir, StoreConfig::default())
                    .map_err(|e| std::io::Error::other(e.to_string()))?;
                let reopened_latest = reopened
                    .latest_commits(1)
                    .first()
                    .map(|c| c.id.0)
                    .unwrap_or(0);
                let sb_commit_seq = staged_sb.map(|sb| sb.commit_seq).unwrap_or(0);
                let commit_id = sb_commit_seq.max(reopened_latest);
                Ok((reopened, commit_id))
            }
        })
        .await
        .map_err(std::io::Error::other)??;

        report.commit_id = commit_id;
        self.last_commit_id = self.last_commit_id.max(commit_id);
        self.store = Some(reopened.clone());
        on_installed(&reopened, &report);

        // Send authenticated durable `KACK` only after fsync, verification, atomic rename,
        // directory fsync, and handle publication. If the primary already closed or timed out,
        // do NOT fail the already-committed local replica sync.
        match shutdown {
            Some(rx) => {
                tokio::select! {
                    biased;
                    () = wait_for_shutdown(rx) => {}
                    res = send_ack(pending_ack, &self.secret, self.timeout) => {
                        if let Err(e) = res {
                            tracing::debug!(
                                error = %e,
                                generation = report.generation,
                                "failed to send KACK after durable replica swap"
                            );
                        }
                    }
                }
            }
            None => {
                if let Err(e) = send_ack(pending_ack, &self.secret, self.timeout).await {
                    tracing::debug!(
                        error = %e,
                        generation = report.generation,
                        "failed to send KACK after durable replica swap"
                    );
                }
            }
        }

        Ok(Some(report))
    }

    /// Pull incremental 4KB CoW page deltas from primary and reopen the replica `KvistStore`!
    ///
    /// If this fails, or its future is dropped, the replica stays as it was.
    pub async fn sync_once(&mut self) -> std::io::Result<ReplicaSyncReport> {
        self.sync_once_internal(None, |_, _| {})
            .await
            .map(|opt| opt.expect("non-cancellable sync_once always returns a report"))
    }

    /// Spawn a background [`ReplicaFollower`] that continuously pulls deltas on `poll_interval`,
    /// applies bounded exponential backoff on transient errors (resetting on success), installs
    /// each new snapshot atomically, and exits cleanly when `shutdown` fires.
    pub fn spawn_follower(
        mut self,
        poll_interval: Duration,
        mut shutdown: watch::Receiver<bool>,
    ) -> ReplicaFollower {
        let handle = ReplicaHandle::new(self.store.clone(), self.last_commit_id);
        let task_handle = handle.clone();
        let task = tokio::spawn(async move {
            loop {
                if *shutdown.borrow() {
                    break;
                }
                let sync_res = self
                    .sync_once_internal(Some(&mut shutdown), |store, report| {
                        task_handle.record_sync(store.clone(), report);
                    })
                    .await;
                let delay = match sync_res {
                    Ok(Some(_)) => poll_interval,
                    Ok(None) => break,
                    Err(err) => {
                        let consecutive = task_handle.record_error(&err);
                        tracing::warn!(
                            error = %err,
                            consecutive_errors = consecutive,
                            "replica follower sync failed"
                        );
                        let shift = consecutive.saturating_sub(1).min(16) as u32;
                        let base = poll_interval.max(MIN_ERROR_BACKOFF);
                        let max_backoff = MAX_ERROR_BACKOFF.max(poll_interval);
                        base.saturating_mul(1u32 << shift).min(max_backoff)
                    }
                };
                if wait_or_shutdown(delay, &mut shutdown).await {
                    break;
                }
            }
        });
        ReplicaFollower { handle, task }
    }

    pub fn local_dir(&self) -> &Path {
        &self.local_dir
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::KvistDb;

    #[tokio::test]
    async fn cow_page_stream_primary_to_replica_incremental_sync() {
        let base = std::env::temp_dir().join(format!("kvist-repl-test-{}", std::process::id()));
        let _ = fs::remove_dir_all(&base);
        let prim_dir = base.join("primary");
        let repl_dir = base.join("replica");

        // 1. Primary loads 500 rows + creates a branch `staging`
        let prim_db = KvistDb::open(&prim_dir).unwrap();
        prim_db
            .execute(
                "CREATE TABLE ledger (id INT PRIMARY KEY, note TEXT, amt INT);
                 INSERT INTO ledger SELECT i, 'entry-' || i, i * 10 FROM generate_series(1, 500) AS i;",
            )
            .unwrap();
        prim_db.create_branch("staging", "main").unwrap();
        prim_db
            .execute_on("staging", "UPDATE ledger SET amt = 99999 WHERE id = 1;")
            .unwrap();

        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap();
        let (tx, rx) = watch::channel(false);
        let primary = ReplicationPrimary::new(prim_db.store().clone()).with_secret("s3cret");
        tokio::spawn(async move {
            let _ = primary.serve(listener, rx).await;
        });

        // 2. Replica performs initial sync and reads BOTH `main` and `staging`!
        for wrong in ["", "guess"] {
            let mut replica = ReplicationReplica::new(addr, &repl_dir).with_secret(wrong);
            let err = replica.sync_once().await.unwrap_err();
            assert_eq!(err.kind(), std::io::ErrorKind::PermissionDenied);
        }
        let mut replica = ReplicationReplica::new(addr, &repl_dir).with_secret("s3cret");
        let r1 = replica.sync_once().await.unwrap();
        assert!(r1.pages_received >= 5);

        let mut sess_main = kvist_sql::Session::new(replica.store().unwrap().clone(), "main");
        let v_main = sess_main
            .execute_sql("SELECT amt FROM ledger WHERE id = 1;")
            .unwrap();
        assert_eq!(v_main[0].rows, vec![vec![kvist_sql::Value::Int64(10)]]);

        let mut sess_stg = kvist_sql::Session::new(replica.store().unwrap().clone(), "staging");
        let v_stg = sess_stg
            .execute_sql("SELECT amt FROM ledger WHERE id = 1;")
            .unwrap();
        assert_eq!(v_stg[0].rows, vec![vec![kvist_sql::Value::Int64(99999)]]);

        // 3. Primary updates ONLY 1 row -> Replica receives ONLY incremental delta pages!
        prim_db
            .execute("UPDATE ledger SET amt = 4242 WHERE id = 250;")
            .unwrap();
        let r2 = replica.sync_once().await.unwrap();
        assert!(
            r2.pages_received < r1.pages_received,
            "incremental sync must transfer far fewer pages than full DB! delta={} initial={}",
            r2.pages_received,
            r1.pages_received
        );

        let mut sess_after = kvist_sql::Session::new(replica.store().unwrap().clone(), "main");
        let v_250 = sess_after
            .execute_sql("SELECT amt FROM ledger WHERE id = 250;")
            .unwrap();
        assert_eq!(v_250[0].rows, vec![vec![kvist_sql::Value::Int64(4242)]]);

        let _ = tx.send(true);

        // 4. An open network address needs a secret.
        let listener = TcpListener::bind("0.0.0.0:0").await.unwrap();
        let (_tx, rx) = watch::channel(false);
        let open = ReplicationPrimary::new(prim_db.store().clone());
        assert!(open.serve(listener, rx).await.is_err());
        let _ = fs::remove_dir_all(&base);
    }

    #[test]
    fn parses_replication_endpoints_and_rejects_bad_urls() {
        let (ep, tls) = PrimaryEndpoint::parse("tls://primary.kvist.local:5433").unwrap();
        assert!(tls);
        assert_eq!(
            ep.default_server_name().unwrap(),
            ServerName::try_from("primary.kvist.local".to_string()).unwrap()
        );

        let (ep, tls) = PrimaryEndpoint::parse("tls://127.0.0.1:5433").unwrap();
        assert!(tls);
        assert_eq!(
            ep.default_server_name().unwrap(),
            ServerName::try_from("127.0.0.1".to_string()).unwrap()
        );

        let (ep, tls) = PrimaryEndpoint::parse("tls://[::1]:5433").unwrap();
        assert!(tls);
        assert_eq!(
            ep.default_server_name().unwrap(),
            ServerName::try_from("::1".to_string()).unwrap()
        );

        let (_, tls) = PrimaryEndpoint::parse("tcp://primary.kvist.local:5433").unwrap();
        assert!(!tls);
        let (_, tls) = PrimaryEndpoint::parse("127.0.0.1:5433").unwrap();
        assert!(!tls);

        for bad in [
            "",
            "http://primary.kvist.local:5433",
            "tls://primary.kvist.local",
            "tls://primary.kvist.local:0",
            "tls://127.0.0.1:0",
            "tls://127.0.0.1:+5433",
            "tls://primary.kvist.local:+5433",
            "tls://:5433",
            "tls://primary.kvist.local:5433/extra",
            "tls://user@primary.kvist.local:5433",
            "tls://::1:5433",
            "tls://bad host:5433",
        ] {
            assert!(
                PrimaryEndpoint::parse(bad).is_err(),
                "expected error for endpoint '{bad}'"
            );
        }

        let dir = tempfile::tempdir().unwrap();
        let replica = ReplicationReplica::from_url("tls://primary.kvist.local:5433", dir.path())
            .expect("tls:// URL should enable default TLS config");
        assert!(replica.tls.is_some());

        // Internal service hostnames (e.g. Docker/Compose names with underscores) can override SNI.
        let overridden = ReplicationReplica::from_url("tls://kvist_primary:5433", dir.path())
            .unwrap()
            .with_server_name("primary.kvist.local")
            .unwrap();
        assert_eq!(
            overridden.resolve_tls_server_name().unwrap(),
            Some(ServerName::try_from("primary.kvist.local".to_string()).unwrap())
        );

        let plain = ReplicationReplica::from_url("tcp://127.0.0.1:5433", dir.path())
            .expect("tcp:// URL should default to plaintext");
        assert!(plain.tls.is_none());

        // Setting server_name without enabling TLS must fail closed.
        let misconfigured = plain.with_server_name("primary.kvist.local").unwrap();
        assert_eq!(
            misconfigured.resolve_tls_server_name().unwrap_err().kind(),
            std::io::ErrorKind::InvalidInput
        );
    }
}
