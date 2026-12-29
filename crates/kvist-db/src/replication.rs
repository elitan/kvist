//! CoW Page-Stream Replication: Primary → Zero-Replay Read Replicas over TCP!
//!
//! Inspired by Neon's Pageserver architecture: because every committed 4KB page in KvistDB is
//! strictly Copy-on-Write immutable, a primary node streams ONLY newly minted 4KB pages over TCP.
//! Read replicas write the delta pages and atomically swap to the latest dual-superblock root —
//! **zero WAL replay, microsecond catch-up, and instant multi-branch visibility on every replica!**

use std::collections::{HashMap, VecDeque};
use std::fs::{self, File, OpenOptions};
use std::io::{Read, Seek, SeekFrom, Write};
use std::net::SocketAddr;
use std::path::{Path, PathBuf};
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};
use std::time::Duration;

use kvist_store::superblock::{SUPERBLOCK_A_PAGE, SUPERBLOCK_B_PAGE, Superblock};
use kvist_store::{
    DirLock, FIRST_DATA_PAGE, KvistStore, OsFileIo, PAGE_SIZE, PageId, SimIo, StoreConfig,
    StoreRole, SuperblockRole, SystemClock, WalFrame,
};
use rustls::pki_types::pem::PemObject;
use rustls::pki_types::{CertificateDer, PrivateKeyDer, ServerName};
use rustls::{ClientConfig, RootCertStore, ServerConfig};
use sha2::{Digest, Sha256};
use tokio::io::{AsyncRead, AsyncReadExt, AsyncWrite, AsyncWriteExt};
use tokio::net::{TcpListener, TcpStream};
use tokio::sync::{Notify, watch};
use tokio_rustls::{TlsAcceptor, TlsConnector};

use crate::tiering::hmac_sha256;

const REPL_MAGIC: &[u8; 4] = b"KREP";
const WAL_STREAM_MAGIC: &[u8; 4] = b"KWAL";
const WAL_FRAME_MAGIC: &[u8; 4] = b"KFRM";
const ACK_MAGIC: &[u8; 4] = b"KACK";
const ACK_V2_MAGIC: &[u8; 4] = b"KAC2";
/// Wire size of a legacy replica durable confirmation frame: `[4B "KACK"][8B generation][32B mac]`.
const ACK_FRAME_LEN: usize = 4 + 8 + 32;
/// Wire size of a term-stamped page-sync confirmation frame:
/// `[4B "KAC2"][8B term][8B flush_lsn][8B generation][32B mac]`.
const ACK_V2_FRAME_LEN: usize = 4 + 8 + 8 + 8 + 32;
/// Wire size of a term-stamped WAL-stream confirmation frame:
/// `[4B "KACK"][8B term][8B flush_lsn][8B commit_id][32B mac]`.
const WAL_ACK_FRAME_LEN: usize = 4 + 8 + 8 + 8 + 32;
/// Status codes returned by the primary after a `KWAL` handshake.
const WAL_STATUS_OK: u8 = 0;
const WAL_STATUS_NEEDS_PAGE_SYNC: u8 = 1;
const WAL_STATUS_NOT_PRIMARY: u8 = 2;
const WAL_STATUS_STALE_TERM: u8 = 3;
/// Bounded in-memory ring buffer of recently flushed compact WAL frames on the primary.
const MAX_WAL_RING_FRAMES: usize = 4096;
const MAX_WAL_RING_BYTES: usize = 16 * 1024 * 1024;
/// Maximum compact WAL frames/bytes coalesced into a single `KFRM` wire message.
const MAX_WAL_BATCH_FRAMES: usize = 128;
const MAX_WAL_BATCH_BYTES: usize = 8 * 1024 * 1024;
/// Periodic primary role/fencing wake-up interval while an idle `KWAL` stream waits for writes.
const WAL_IDLE_FENCE_POLL: Duration = Duration::from_millis(100);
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

/// Term-stamped proof for page-sync `KAC2` frames carrying `(term, flush_lsn, generation)`.
fn ack_v2_mac(
    secret: &str,
    server: &[u8; 32],
    client: &[u8; 32],
    term: u64,
    flush_lsn: u64,
    confirmed_generation: u64,
) -> [u8; 32] {
    hmac_sha256(
        secret.as_bytes(),
        &[
            b"ack2".as_slice(),
            server.as_slice(),
            client.as_slice(),
            &term.to_be_bytes(),
            &flush_lsn.to_be_bytes(),
            &confirmed_generation.to_be_bytes(),
        ]
        .concat(),
    )
}

fn wal_hello_mac(
    secret: &str,
    server: &[u8; 32],
    client: &[u8; 32],
    standby_term: u64,
    standby_lsn: u64,
) -> [u8; 32] {
    hmac_sha256(
        secret.as_bytes(),
        &[
            b"wal-hello".as_slice(),
            server.as_slice(),
            client.as_slice(),
            &standby_term.to_be_bytes(),
            &standby_lsn.to_be_bytes(),
        ]
        .concat(),
    )
}

fn wal_ready_mac(
    secret: &str,
    server: &[u8; 32],
    client: &[u8; 32],
    status: u8,
    primary_term: u64,
    primary_lsn: u64,
) -> [u8; 32] {
    hmac_sha256(
        secret.as_bytes(),
        &[
            b"wal-ready".as_slice(),
            server.as_slice(),
            client.as_slice(),
            &[status],
            &primary_term.to_be_bytes(),
            &primary_lsn.to_be_bytes(),
        ]
        .concat(),
    )
}

fn wal_frame_mac(
    secret: &str,
    server: &[u8; 32],
    client: &[u8; 32],
    seq: u64,
    digest: Sha256,
) -> [u8; 32] {
    let digest: [u8; 32] = digest.finalize().into();
    hmac_sha256(
        secret.as_bytes(),
        &[
            b"wal-frame".as_slice(),
            server.as_slice(),
            client.as_slice(),
            &seq.to_be_bytes(),
            &digest,
        ]
        .concat(),
    )
}

fn wal_ack_mac(
    secret: &str,
    server: &[u8; 32],
    client: &[u8; 32],
    term: u64,
    flush_lsn: u64,
    commit_id: u64,
) -> [u8; 32] {
    hmac_sha256(
        secret.as_bytes(),
        &[
            b"wal-ack".as_slice(),
            server.as_slice(),
            client.as_slice(),
            &term.to_be_bytes(),
            &flush_lsn.to_be_bytes(),
            &commit_id.to_be_bytes(),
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
    term: u64,
    flush_lsn: u64,
    fenced: bool,
    fenced_term: u64,
}

struct StandbyWatermarkInner {
    durable_generation: AtomicU64,
    durable_commit_id: AtomicU64,
    durable_term: AtomicU64,
    durable_flush_lsn: AtomicU64,
    confirmed_syncs: AtomicU64,
    fenced: AtomicBool,
    fenced_term: AtomicU64,
    /// Serializes atomic watermark updates with `watch::Sender` updates so concurrent replica
    /// ACKs always publish monotonically non-decreasing `(term, flush_lsn, generation, commit_id)`
    /// snapshots.
    update_lock: parking_lot::Mutex<()>,
    tx: watch::Sender<WatermarkSnapshot>,
}

/// Tracks the highest PacificA `(term, flush_lsn)`, checkpoint generation, and commit ID durably
/// acknowledged (`KACK` / `KAC2`) by at least one authenticated standby replica.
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
            .field("durable_term", &self.durable_term())
            .field("durable_flush_lsn", &self.durable_flush_lsn())
            .field("durable_generation", &self.durable_generation())
            .field("durable_commit_id", &self.durable_commit_id())
            .field("confirmed_syncs", &self.confirmed_syncs())
            .field("fenced", &self.is_fenced())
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
                durable_term: AtomicU64::new(0),
                durable_flush_lsn: AtomicU64::new(0),
                confirmed_syncs: AtomicU64::new(0),
                fenced: AtomicBool::new(false),
                fenced_term: AtomicU64::new(0),
                update_lock: parking_lot::Mutex::new(()),
                tx,
            }),
        }
    }

    /// Highest PacificA term durably confirmed by a standby replica.
    pub fn durable_term(&self) -> u64 {
        self.inner.durable_term.load(Ordering::Acquire)
    }

    /// Highest WAL LSN durably fsynced and confirmed by a standby replica.
    pub fn durable_flush_lsn(&self) -> u64 {
        self.inner.durable_flush_lsn.load(Ordering::Acquire)
    }

    /// Highest checkpoint generation durably confirmed by a standby replica.
    pub fn durable_generation(&self) -> u64 {
        self.inner.durable_generation.load(Ordering::Acquire)
    }

    /// Highest commit ID durably confirmed by a standby replica.
    pub fn durable_commit_id(&self) -> u64 {
        self.inner.durable_commit_id.load(Ordering::Acquire)
    }

    /// Total number of authenticated durable `KACK` / `KAC2` confirmations received from standbys.
    pub fn confirmed_syncs(&self) -> u64 {
        self.inner.confirmed_syncs.load(Ordering::Acquire)
    }

    /// Returns `true` if the primary has been fenced or demoted, aborting synchronous waits.
    pub fn is_fenced(&self) -> bool {
        self.inner.fenced.load(Ordering::Acquire)
    }

    /// Mark the primary as fenced at `fenced_term`, immediately waking all waiters with
    /// [`std::io::ErrorKind::PermissionDenied`].
    pub fn mark_fenced(&self, fenced_term: u64) {
        let _guard = self.inner.update_lock.lock();
        self.inner.fenced.store(true, Ordering::Release);
        let ft = self
            .inner
            .fenced_term
            .fetch_max(fenced_term, Ordering::AcqRel)
            .max(fenced_term);
        self.inner.tx.send_modify(|snap| {
            snap.fenced = true;
            snap.fenced_term = ft;
        });
    }

    /// Clear fenced state (called when promoted to a strictly higher term).
    pub fn clear_fenced(&self) {
        let _guard = self.inner.update_lock.lock();
        self.inner.fenced.store(false, Ordering::Release);
        self.inner.tx.send_modify(|snap| {
            snap.fenced = false;
        });
    }

    fn fenced_err(fenced_term: u64) -> std::io::Error {
        denied(&format!(
            "primary fenced at term {fenced_term}; synchronous commit wait aborted"
        ))
    }

    /// Wait until at least one standby has durably acknowledged `(term >= target_term,
    /// flush_lsn >= target_lsn)`.
    ///
    /// Immediately fails with [`std::io::ErrorKind::PermissionDenied`] if the primary is fenced,
    /// or [`std::io::ErrorKind::TimedOut`] if `timeout` elapses first.
    pub async fn wait_for_lsn(
        &self,
        target_term: u64,
        target_lsn: u64,
        timeout: Duration,
    ) -> std::io::Result<u64> {
        if self.is_fenced() {
            return Err(Self::fenced_err(
                self.inner.fenced_term.load(Ordering::Acquire),
            ));
        }
        let (cur_term, cur_lsn) = (self.durable_term(), self.durable_flush_lsn());
        if cur_term >= target_term && cur_lsn >= target_lsn {
            return Ok(cur_lsn);
        }
        let mut rx = self.inner.tx.subscribe();
        {
            let snap = *rx.borrow_and_update();
            if snap.fenced {
                return Err(Self::fenced_err(snap.fenced_term));
            }
            if snap.term >= target_term && snap.flush_lsn >= target_lsn {
                return Ok(snap.flush_lsn);
            }
        }
        match tokio::time::timeout(
            timeout,
            rx.wait_for(|snap| {
                snap.fenced || (snap.term >= target_term && snap.flush_lsn >= target_lsn)
            }),
        )
        .await
        {
            Ok(Ok(snap)) if snap.fenced => Err(Self::fenced_err(snap.fenced_term)),
            Ok(Ok(snap)) => Ok(snap.flush_lsn),
            Ok(Err(_)) => Err(std::io::Error::new(
                std::io::ErrorKind::BrokenPipe,
                "standby watermark channel closed",
            )),
            Err(_) => Err(std::io::Error::new(
                std::io::ErrorKind::TimedOut,
                format!(
                    "timed out waiting for standby (term >= {target_term}, lsn >= {target_lsn}) \
                     (durable term={}, lsn={})",
                    self.durable_term(),
                    self.durable_flush_lsn()
                ),
            )),
        }
    }

    /// Wait until at least one standby has durably acknowledged `commit_id >= target_commit_id`.
    ///
    /// Returns `Ok(durable_commit_id)` once reached, `Err(ErrorKind::PermissionDenied)` if fenced,
    /// or `Err(ErrorKind::TimedOut)` if `timeout` elapses before a standby confirms it.
    pub async fn wait_for_commit(
        &self,
        target_commit_id: u64,
        timeout: Duration,
    ) -> std::io::Result<u64> {
        if self.is_fenced() {
            return Err(Self::fenced_err(
                self.inner.fenced_term.load(Ordering::Acquire),
            ));
        }
        let current = self.durable_commit_id();
        if current >= target_commit_id {
            return Ok(current);
        }
        let mut rx = self.inner.tx.subscribe();
        {
            let snap = *rx.borrow_and_update();
            if snap.fenced {
                return Err(Self::fenced_err(snap.fenced_term));
            }
            if snap.commit_id >= target_commit_id {
                return Ok(snap.commit_id);
            }
        }
        match tokio::time::timeout(
            timeout,
            rx.wait_for(|snap| snap.fenced || snap.commit_id >= target_commit_id),
        )
        .await
        {
            Ok(Ok(snap)) if snap.fenced => Err(Self::fenced_err(snap.fenced_term)),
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
    /// Returns `Ok(durable_generation)` once reached, `Err(ErrorKind::PermissionDenied)` if fenced,
    /// or `Err(ErrorKind::TimedOut)` if `timeout` elapses before a standby confirms it.
    pub async fn wait_for_generation(
        &self,
        target_generation: u64,
        timeout: Duration,
    ) -> std::io::Result<u64> {
        if self.is_fenced() {
            return Err(Self::fenced_err(
                self.inner.fenced_term.load(Ordering::Acquire),
            ));
        }
        let current = self.durable_generation();
        if current >= target_generation {
            return Ok(current);
        }
        let mut rx = self.inner.tx.subscribe();
        {
            let snap = *rx.borrow_and_update();
            if snap.fenced {
                return Err(Self::fenced_err(snap.fenced_term));
            }
            if snap.generation >= target_generation {
                return Ok(snap.generation);
            }
        }
        match tokio::time::timeout(
            timeout,
            rx.wait_for(|snap| snap.fenced || snap.generation >= target_generation),
        )
        .await
        {
            Ok(Ok(snap)) if snap.fenced => Err(Self::fenced_err(snap.fenced_term)),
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
        self.record_ack_v2(0, 0, generation, commit_id);
    }

    fn record_ack_v2(&self, term: u64, flush_lsn: u64, generation: u64, commit_id: u64) {
        let _guard = self.inner.update_lock.lock();
        // Never allow delayed ACKs arriving after fencing to advance watermarks or counters.
        if self.inner.fenced.load(Ordering::Acquire) {
            return;
        }
        // Advance `(durable_term, durable_flush_lsn)` lexicographically so an older term's LSN
        // can never combine with a newer term to falsely satisfy `wait_for_lsn`.
        let cur_term = self.inner.durable_term.load(Ordering::Acquire);
        let cur_lsn = self.inner.durable_flush_lsn.load(Ordering::Acquire);
        let (new_term, new_lsn) = if term > cur_term {
            self.inner.durable_term.store(term, Ordering::Release);
            self.inner
                .durable_flush_lsn
                .store(flush_lsn, Ordering::Release);
            (term, flush_lsn)
        } else if term == cur_term {
            let lsn = cur_lsn.max(flush_lsn);
            self.inner.durable_flush_lsn.store(lsn, Ordering::Release);
            (cur_term, lsn)
        } else {
            (cur_term, cur_lsn)
        };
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
        let fenced_term = self.inner.fenced_term.load(Ordering::Acquire);
        let next = WatermarkSnapshot {
            generation: new_gen,
            commit_id: new_commit,
            term: new_term,
            flush_lsn: new_lsn,
            fenced: false,
            fenced_term,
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

#[derive(Default)]
struct WalRing {
    frames: VecDeque<WalFrame>,
    bytes: usize,
}

struct WalFrameHub {
    ring: parking_lot::Mutex<WalRing>,
    notify: Notify,
}

impl WalFrameHub {
    fn new() -> Self {
        Self {
            ring: parking_lot::Mutex::new(WalRing::default()),
            notify: Notify::new(),
        }
    }

    fn push_frames(&self, frames: &[WalFrame]) {
        if frames.is_empty() {
            return;
        }
        let mut ring = self.ring.lock();
        for frame in frames {
            if ring.frames.back().is_some_and(|b| frame.lsn <= b.lsn) {
                continue;
            }
            ring.bytes += frame.bytes.len();
            ring.frames.push_back(frame.clone());
            while ring.frames.len() > MAX_WAL_RING_FRAMES || ring.bytes > MAX_WAL_RING_BYTES {
                if let Some(evicted) = ring.frames.pop_front() {
                    ring.bytes = ring.bytes.saturating_sub(evicted.bytes.len());
                } else {
                    break;
                }
            }
        }
        drop(ring);
        self.notify.notify_waiters();
    }

    fn wake(&self) {
        self.notify.notify_waiters();
    }

    /// Gather up to one batch of contiguous WAL frames strictly after `after_lsn`.
    ///
    /// Returns:
    /// - `Ok(Some(frames))` when contiguous frames exist (empty when standby is already caught up).
    /// - `Ok(None)` when `after_lsn` is behind both the in-memory ring and the on-disk active WAL
    ///   (the standby must catch up via 4KB CoW page sync first).
    fn frames_after(
        &self,
        store: &KvistStore,
        after_lsn: u64,
    ) -> std::io::Result<Option<Vec<WalFrame>>> {
        // 1. Fast path: check in-memory tapped ring buffer first.
        {
            let ring = self.ring.lock();
            if let Some(first) = ring.frames.front()
                && first.lsn <= after_lsn + 1
            {
                let mut out = Vec::new();
                let mut total_bytes = 0usize;
                let mut expected = after_lsn + 1;
                let mut contiguous = true;
                for f in &ring.frames {
                    if f.lsn <= after_lsn {
                        continue;
                    }
                    if f.lsn != expected {
                        contiguous = false;
                        break;
                    }
                    if !out.is_empty()
                        && (out.len() >= MAX_WAL_BATCH_FRAMES
                            || total_bytes + f.bytes.len() > MAX_WAL_BATCH_BYTES)
                    {
                        break;
                    }
                    total_bytes += f.bytes.len();
                    out.push(f.clone());
                    expected += 1;
                }
                if contiguous && !out.is_empty() {
                    return Ok(Some(out));
                }
            }
        }

        // 2. Caught up with no new frames in flight.
        if store.current_lsn() == after_lsn {
            return Ok(Some(Vec::new()));
        }

        // 3. Fall back to active on-disk WAL frames since the last checkpoint, then stitch any
        //    newly tapped ring frames beyond the disk tail.
        let disk_frames = store
            .read_wal_frames_since(after_lsn)
            .map_err(|e| std::io::Error::other(e.to_string()))?;
        let Some(mut frames) = disk_frames else {
            return Ok(None);
        };
        let last_disk_lsn = frames.last().map_or(after_lsn, |f| f.lsn);
        {
            let ring = self.ring.lock();
            let mut expected = last_disk_lsn + 1;
            for f in &ring.frames {
                if f.lsn <= last_disk_lsn {
                    continue;
                }
                if f.lsn != expected {
                    break;
                }
                frames.push(f.clone());
                expected += 1;
            }
        }
        // Respect batch size limit.
        let mut total_bytes = 0usize;
        let mut keep = 0usize;
        for f in &frames {
            if keep > 0
                && (keep >= MAX_WAL_BATCH_FRAMES
                    || total_bytes + f.bytes.len() > MAX_WAL_BATCH_BYTES)
            {
                break;
            }
            total_bytes += f.bytes.len();
            keep += 1;
        }
        frames.truncate(keep);
        Ok(Some(frames))
    }
}

/// Primary replication server: serves BOTH incremental 4KB CoW page deltas (`KREP`) for bootstrap
/// and lag catch-up AND compact WAL-frame streams (`KWAL`) for zero-RPO synchronous standbys!
pub struct ReplicationPrimary {
    store: KvistStore,
    secret: String,
    tls: Option<TlsAcceptor>,
    watermark: StandbyWatermark,
    ack_timeout: Duration,
    wal_hub: Arc<WalFrameHub>,
    wal_tap_id: u64,
    role_listener_id: u64,
}

impl Drop for ReplicationPrimary {
    fn drop(&mut self) {
        self.store.unregister_wal_tap(self.wal_tap_id);
        self.store.unregister_role_listener(self.role_listener_id);
    }
}

impl ReplicationPrimary {
    pub fn new(store: KvistStore) -> Self {
        let watermark = StandbyWatermark::new();
        if store.is_in_recovery() {
            watermark.mark_fenced(store.fenced_term().max(store.term()));
        }
        let wal_hub = Arc::new(WalFrameHub::new());
        let tap_hub = Arc::clone(&wal_hub);
        let wal_tap_id = store.register_wal_tap(Arc::new(move |frames| {
            tap_hub.push_frames(frames);
        }));
        let role_hub = Arc::clone(&wal_hub);
        let role_wm = watermark.clone();
        let role_listener_id = store.register_role_listener(Arc::new(move |role| {
            match role {
                StoreRole::Primary { .. } => role_wm.clear_fenced(),
                StoreRole::Standby { term } => role_wm.mark_fenced(term),
                StoreRole::Fenced { fenced_term } => role_wm.mark_fenced(fenced_term),
            }
            role_hub.wake();
        }));
        Self {
            store,
            secret: String::new(),
            tls: None,
            watermark,
            ack_timeout: ACK_TIMEOUT,
            wal_hub,
            wal_tap_id,
            role_listener_id,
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
        let mut conn_tasks = tokio::task::JoinSet::new();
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
                    // Reap completed connection tasks so finished connections never accumulate.
                    while conn_tasks.try_join_next().is_some() {}
                    let store = self.store.clone();
                    let secret = self.secret.clone();
                    let tls = self.tls.clone();
                    let watermark = self.watermark.clone();
                    let ack_timeout = self.ack_timeout;
                    let wal_hub = Arc::clone(&self.wal_hub);
                    let mut conn_shutdown = shutdown.clone();
                    conn_tasks.spawn(async move {
                        let res = match tls {
                            Some(acceptor) => {
                                let accept_fut = tokio::time::timeout(
                                    HANDSHAKE_TIMEOUT,
                                    acceptor.accept(stream),
                                );
                                let tls_res = tokio::select! {
                                    biased;
                                    _ = wait_for_shutdown(&mut conn_shutdown) => return,
                                    res = accept_fut => res,
                                };
                                match tls_res {
                                    Ok(Ok(tls_stream)) => {
                                        handle_replica_conn(
                                            tls_stream,
                                            store,
                                            &secret,
                                            watermark,
                                            ack_timeout,
                                            wal_hub,
                                            conn_shutdown,
                                        )
                                        .await
                                    }
                                    Ok(Err(e)) => Err(e),
                                    Err(elapsed) => Err(elapsed.into()),
                                }
                            }
                            None => {
                                handle_replica_conn(
                                    stream,
                                    store,
                                    &secret,
                                    watermark,
                                    ack_timeout,
                                    wal_hub,
                                    conn_shutdown,
                                )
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
        // Drain active replica connection tasks before returning so every `KvistStore` clone
        // (and its `DirLock`) is guaranteed dropped on coordinator `stop()`/`crash()`.
        let _ = tokio::time::timeout(Duration::from_millis(300), async {
            while conn_tasks.join_next().await.is_some() {}
        })
        .await;
        conn_tasks.abort_all();
        while conn_tasks.join_next().await.is_some() {}
        Ok(())
    }
}

enum AckRead {
    /// Peer closed the connection before sending any ACK byte (legacy replica or dropped).
    Eof,
    /// Received a complete legacy 44-byte `KACK` frame.
    V1([u8; ACK_FRAME_LEN]),
    /// Received a complete term-stamped 60-byte `KAC2` frame.
    V2([u8; ACK_V2_FRAME_LEN]),
}

async fn read_optional_ack<S>(stream: &mut S) -> std::io::Result<AckRead>
where
    S: AsyncRead + Unpin,
{
    let mut magic = [0u8; 4];
    let mut read = 0usize;
    while read < 4 {
        match stream.read(&mut magic[read..]).await {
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
    if &magic == ACK_MAGIC {
        let mut buf = [0u8; ACK_FRAME_LEN];
        buf[0..4].copy_from_slice(&magic);
        stream.read_exact(&mut buf[4..]).await.map_err(|e| {
            if e.kind() == std::io::ErrorKind::UnexpectedEof {
                std::io::Error::new(
                    std::io::ErrorKind::UnexpectedEof,
                    "truncated replica KACK frame",
                )
            } else {
                e
            }
        })?;
        Ok(AckRead::V1(buf))
    } else if &magic == ACK_V2_MAGIC {
        let mut buf = [0u8; ACK_V2_FRAME_LEN];
        buf[0..4].copy_from_slice(&magic);
        stream.read_exact(&mut buf[4..]).await.map_err(|e| {
            if e.kind() == std::io::ErrorKind::UnexpectedEof {
                std::io::Error::new(
                    std::io::ErrorKind::UnexpectedEof,
                    "truncated replica KAC2 frame",
                )
            } else {
                e
            }
        })?;
        Ok(AckRead::V2(buf))
    } else {
        Err(invalid("bad replica KACK magic"))
    }
}

async fn handle_replica_conn<S>(
    mut stream: S,
    store: KvistStore,
    secret: &str,
    watermark: StandbyWatermark,
    ack_timeout: Duration,
    wal_hub: Arc<WalFrameHub>,
    shutdown: watch::Receiver<bool>,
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
    let client_nonce: [u8; 32] = hello[4..36].try_into().unwrap();
    let mac: [u8; 32] = hello[36..].try_into().unwrap();
    if &hello[..4] == WAL_STREAM_MAGIC {
        let expected = handshake_mac(secret, b"wal-replica", &server_nonce, &client_nonce);
        if !mac_matches(&mac, &expected) {
            return Err(denied("replica presented a wrong replication secret"));
        }
        let proof = handshake_mac(secret, b"wal-primary", &server_nonce, &client_nonce);
        tokio::time::timeout(HANDSHAKE_TIMEOUT, async {
            stream.write_all(&proof).await?;
            stream.flush().await
        })
        .await??;
        return handle_wal_stream_conn(
            stream,
            store,
            secret,
            server_nonce,
            client_nonce,
            watermark,
            ack_timeout,
            wal_hub,
            shutdown,
        )
        .await;
    }
    if &hello[..4] != REPL_MAGIC {
        return Err(std::io::Error::new(
            std::io::ErrorKind::InvalidData,
            "bad replication magic",
        ));
    }
    let expected = handshake_mac(secret, b"replica", &server_nonce, &client_nonce);
    if !mac_matches(&mac, &expected) {
        return Err(denied("replica presented a wrong replication secret"));
    }
    if !store.role().is_primary() {
        return Err(denied("remote replication node is not primary"));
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
    let (hdr_tx, hdr_rx) =
        tokio::sync::oneshot::channel::<std::io::Result<(u64, u64, u64, u64, u64, u32)>>();
    let (page_tx, mut page_rx) =
        tokio::sync::mpsc::channel::<std::io::Result<(PageId, [u8; PAGE_SIZE])>>(64);
    let store_for_ack = store.clone();
    let producer = tokio::task::spawn_blocking(move || {
        let other = |e: kvist_store::StoreError| std::io::Error::other(e.to_string());
        if !store.role().is_primary() {
            let _ = hdr_tx.send(Err(denied("remote replication node is not primary")));
            return;
        }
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
        // Extract the exact commit ID, term, and checkpoint LSN covered by THIS pinned
        // checkpoint snapshot from its encoded superblock so we never over-report commits that
        // land after `read_checkpoint()`.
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
        let checkpoint_term = sb.term;
        let checkpoint_lsn = sb.wal_checkpoint_lsn;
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
                checkpoint_term,
                checkpoint_lsn,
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

    let (
        generation,
        checkpoint_commit_id,
        checkpoint_term,
        checkpoint_lsn,
        total_pages,
        delta_count,
    ) = hdr_rx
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
    //   Legacy v1: [4B "KACK"][8B confirmed_generation][32B mac]
    //   Term v2:   [4B "KAC2"][8B confirmed_term][8B confirmed_lsn][8B confirmed_generation][32B mac]
    // Legacy replicas close the stream immediately after verifying the response MAC (EOF),
    // which succeeds without advancing the durable standby watermark.
    let ack_res = match tokio::time::timeout(ack_timeout, read_optional_ack(&mut stream)).await {
        Ok(Ok(AckRead::Eof)) => Ok(()),
        Ok(Ok(AckRead::V1(frame))) => {
            let confirmed_gen = u64::from_be_bytes(frame[4..12].try_into().unwrap());
            let ack_tag: [u8; 32] = frame[12..44].try_into().unwrap();
            let expected = ack_mac(secret, &server_nonce, &client_nonce, confirmed_gen);
            if !mac_matches(&ack_tag, &expected) {
                Err(denied("replica sent a forged or corrupted KACK MAC"))
            } else if confirmed_gen != generation {
                Err(invalid(format!(
                    "replica KACK generation mismatch: expected {generation}, got {confirmed_gen}"
                )))
            } else if store_for_ack.role()
                != (StoreRole::Primary {
                    term: checkpoint_term,
                })
            {
                Err(denied("primary role changed before KACK arrived"))
            } else {
                watermark.record_ack(generation, checkpoint_commit_id);
                Ok(())
            }
        }
        Ok(Ok(AckRead::V2(frame))) => {
            let confirmed_term = u64::from_be_bytes(frame[4..12].try_into().unwrap());
            let confirmed_lsn = u64::from_be_bytes(frame[12..20].try_into().unwrap());
            let confirmed_gen = u64::from_be_bytes(frame[20..28].try_into().unwrap());
            let ack_tag: [u8; 32] = frame[28..60].try_into().unwrap();
            let expected = ack_v2_mac(
                secret,
                &server_nonce,
                &client_nonce,
                confirmed_term,
                confirmed_lsn,
                confirmed_gen,
            );
            if !mac_matches(&ack_tag, &expected) {
                Err(denied("replica sent a forged or corrupted KAC2 MAC"))
            } else if confirmed_gen != generation
                || confirmed_term != checkpoint_term
                || confirmed_lsn != checkpoint_lsn
            {
                Err(invalid(format!(
                    "replica KAC2 mismatch: expected (term={checkpoint_term}, lsn={checkpoint_lsn}, gen={generation}), \
                         got (term={confirmed_term}, lsn={confirmed_lsn}, gen={confirmed_gen})"
                )))
            } else if store_for_ack.role()
                != (StoreRole::Primary {
                    term: checkpoint_term,
                })
            {
                Err(denied("primary role changed before KAC2 arrived"))
            } else {
                watermark.record_ack_v2(
                    confirmed_term,
                    confirmed_lsn,
                    generation,
                    checkpoint_commit_id,
                );
                Ok(())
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

async fn write_wal_ready<S>(
    stream: &mut S,
    secret: &str,
    server_nonce: &[u8; 32],
    client_nonce: &[u8; 32],
    status: u8,
    primary_term: u64,
    primary_lsn: u64,
) -> std::io::Result<()>
where
    S: AsyncWrite + Unpin,
{
    let tag = wal_ready_mac(
        secret,
        server_nonce,
        client_nonce,
        status,
        primary_term,
        primary_lsn,
    );
    let mut reply = [0u8; 1 + 8 + 8 + 32];
    reply[0] = status;
    reply[1..9].copy_from_slice(&primary_term.to_be_bytes());
    reply[9..17].copy_from_slice(&primary_lsn.to_be_bytes());
    reply[17..49].copy_from_slice(&tag);
    tokio::time::timeout(HANDSHAKE_TIMEOUT, async {
        stream.write_all(&reply).await?;
        stream.flush().await
    })
    .await?
}

#[allow(clippy::too_many_arguments)]
async fn handle_wal_stream_conn<S>(
    mut stream: S,
    store: KvistStore,
    secret: &str,
    server_nonce: [u8; 32],
    client_nonce: [u8; 32],
    watermark: StandbyWatermark,
    ack_timeout: Duration,
    wal_hub: Arc<WalFrameHub>,
    mut shutdown: watch::Receiver<bool>,
) -> std::io::Result<()>
where
    S: AsyncRead + AsyncWrite + Unpin,
{
    // Read standby hello: [8B standby_term][8B standby_flush_lsn][32B mac]
    let mut req = [0u8; 48];
    tokio::time::timeout(HANDSHAKE_TIMEOUT, stream.read_exact(&mut req)).await??;
    let standby_term = u64::from_be_bytes(req[0..8].try_into().unwrap());
    let standby_lsn = u64::from_be_bytes(req[8..16].try_into().unwrap());
    let req_tag: [u8; 32] = req[16..48].try_into().unwrap();
    let expected_req = wal_hello_mac(
        secret,
        &server_nonce,
        &client_nonce,
        standby_term,
        standby_lsn,
    );
    if !mac_matches(&req_tag, &expected_req) {
        return Err(denied("standby sent invalid KWAL hello MAC"));
    }

    let primary_lsn = store.current_lsn();
    let primary_term = match store.role() {
        StoreRole::Primary { term } => term,
        StoreRole::Standby { term } | StoreRole::Fenced { fenced_term: term } => {
            let _ = write_wal_ready(
                &mut stream,
                secret,
                &server_nonce,
                &client_nonce,
                WAL_STATUS_NOT_PRIMARY,
                term,
                primary_lsn,
            )
            .await;
            let _ = stream.shutdown().await;
            return Ok(());
        }
    };
    if primary_term < standby_term {
        let _ = write_wal_ready(
            &mut stream,
            secret,
            &server_nonce,
            &client_nonce,
            WAL_STATUS_STALE_TERM,
            primary_term,
            primary_lsn,
        )
        .await;
        let _ = stream.shutdown().await;
        return Err(denied(&format!(
            "primary term {primary_term} is stale relative to standby term {standby_term}"
        )));
    }

    let initial = wal_hub.frames_after(&store, standby_lsn)?;
    let Some(mut pending_batch) =
        initial.filter(|frames| frames.iter().all(|f| f.term >= standby_term))
    else {
        let _ = write_wal_ready(
            &mut stream,
            secret,
            &server_nonce,
            &client_nonce,
            WAL_STATUS_NEEDS_PAGE_SYNC,
            primary_term,
            primary_lsn,
        )
        .await;
        let _ = stream.shutdown().await;
        return Ok(());
    };

    write_wal_ready(
        &mut stream,
        secret,
        &server_nonce,
        &client_nonce,
        WAL_STATUS_OK,
        primary_term,
        primary_lsn,
    )
    .await?;

    let mut next_lsn = standby_lsn;
    let mut seq = 1u64;
    loop {
        if *shutdown.borrow() {
            break;
        }
        match store.role() {
            StoreRole::Primary { term } if term == primary_term => {}
            StoreRole::Primary { .. } => break,
            StoreRole::Standby { term } | StoreRole::Fenced { fenced_term: term } => {
                watermark.mark_fenced(term.max(store.fenced_term()));
                break;
            }
        }

        let frames = if !pending_batch.is_empty() {
            std::mem::take(&mut pending_batch)
        } else {
            // Register wake-up notification BEFORE checking the ring buffer to prevent missed wakes.
            let notified = wal_hub.notify.notified();
            tokio::pin!(notified);
            notified.as_mut().enable();
            let Some(fetched) = wal_hub.frames_after(&store, next_lsn)? else {
                // Standby fell behind a checkpoint; close so it triggers 4KB page catch-up.
                break;
            };
            if fetched.is_empty() {
                tokio::select! {
                    biased;
                    () = wait_for_shutdown(&mut shutdown) => break,
                    () = notified => continue,
                    () = tokio::time::sleep(WAL_IDLE_FENCE_POLL) => continue,
                }
            }
            fetched
        };

        // Re-check primary role right before emitting frames onto the wire.
        match store.role() {
            StoreRole::Primary { term } if term == primary_term => {}
            StoreRole::Primary { .. } => break,
            StoreRole::Standby { term } | StoreRole::Fenced { fenced_term: term } => {
                watermark.mark_fenced(term.max(store.fenced_term()));
                break;
            }
        }

        let mut payload = Vec::new();
        for f in &frames {
            payload.extend_from_slice(&f.term.to_be_bytes());
            payload.extend_from_slice(&f.lsn.to_be_bytes());
            payload.extend_from_slice(&f.commit_id.to_be_bytes());
            let len = u32::try_from(f.bytes.len())
                .map_err(|_| invalid("WAL frame exceeds 4 GiB wire limit"))?;
            payload.extend_from_slice(&len.to_be_bytes());
            payload.extend_from_slice(&f.bytes);
        }
        let mut hdr = [0u8; 20];
        hdr[0..4].copy_from_slice(WAL_FRAME_MAGIC);
        hdr[4..12].copy_from_slice(&primary_term.to_be_bytes());
        hdr[12..16].copy_from_slice(&(frames.len() as u32).to_be_bytes());
        hdr[16..20].copy_from_slice(
            &u32::try_from(payload.len())
                .map_err(|_| invalid("WAL batch exceeds 4 GiB wire limit"))?
                .to_be_bytes(),
        );
        let mut digest = Sha256::new();
        digest.update(hdr);
        digest.update(&payload);
        let tag = wal_frame_mac(secret, &server_nonce, &client_nonce, seq, digest);
        seq += 1;

        tokio::time::timeout(REQUEST_TIMEOUT, async {
            stream.write_all(&hdr).await?;
            stream.write_all(&payload).await?;
            stream.write_all(&tag).await?;
            stream.flush().await
        })
        .await??;

        let batch_last_lsn = frames.last().map_or(next_lsn, |f| f.lsn);

        // Wait for term-stamped `KACK` from standby after standby fsync.
        let mut ack_buf = [0u8; WAL_ACK_FRAME_LEN];
        let ack_read = tokio::select! {
            biased;
            () = wait_for_shutdown(&mut shutdown) => break,
            res = tokio::time::timeout(ack_timeout, stream.read_exact(&mut ack_buf)) => res,
        };
        match ack_read {
            Ok(Ok(_)) => {}
            Ok(Err(e)) => return Err(e),
            Err(_) => {
                return Err(std::io::Error::new(
                    std::io::ErrorKind::TimedOut,
                    format!("timed out waiting for standby WAL KACK at lsn {batch_last_lsn}"),
                ));
            }
        }
        if &ack_buf[0..4] != ACK_MAGIC {
            return Err(invalid("bad standby WAL KACK magic"));
        }
        let ack_term = u64::from_be_bytes(ack_buf[4..12].try_into().unwrap());
        let ack_lsn = u64::from_be_bytes(ack_buf[12..20].try_into().unwrap());
        let ack_commit_id = u64::from_be_bytes(ack_buf[20..28].try_into().unwrap());
        let ack_tag: [u8; 32] = ack_buf[28..60].try_into().unwrap();
        let expected_ack = wal_ack_mac(
            secret,
            &server_nonce,
            &client_nonce,
            ack_term,
            ack_lsn,
            ack_commit_id,
        );
        if !mac_matches(&ack_tag, &expected_ack) {
            return Err(denied("standby sent a forged or corrupted WAL KACK MAC"));
        }
        if ack_term != primary_term {
            if ack_term > primary_term {
                watermark.mark_fenced(ack_term);
            }
            return Err(denied(&format!(
                "standby WAL KACK term mismatch: expected {primary_term}, got {ack_term}"
            )));
        }
        if ack_lsn < batch_last_lsn {
            return Err(invalid(format!(
                "standby WAL KACK lsn {ack_lsn} did not cover sent batch lsn {batch_last_lsn}"
            )));
        }
        match store.role() {
            StoreRole::Primary { term } if term == primary_term => {}
            StoreRole::Primary { .. } => break,
            StoreRole::Standby { term } | StoreRole::Fenced { fenced_term: term } => {
                watermark.mark_fenced(term.max(store.fenced_term()));
                break;
            }
        }
        next_lsn = ack_lsn;
        watermark.record_ack_v2(ack_term, ack_lsn, 0, ack_commit_id);
    }

    let _ = tokio::time::timeout(REQUEST_TIMEOUT, stream.shutdown()).await;
    Ok(())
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
    term: u64,
    flush_lsn: u64,
}

async fn send_ack(mut pending: PendingAck, secret: &str, timeout: Duration) -> std::io::Result<()> {
    let tag = ack_v2_mac(
        secret,
        &pending.server_nonce,
        &pending.client_nonce,
        pending.term,
        pending.flush_lsn,
        pending.generation,
    );
    let mut frame = [0u8; ACK_V2_FRAME_LEN];
    frame[0..4].copy_from_slice(ACK_V2_MAGIC);
    frame[4..12].copy_from_slice(&pending.term.to_be_bytes());
    frame[12..20].copy_from_slice(&pending.flush_lsn.to_be_bytes());
    frame[20..28].copy_from_slice(&pending.generation.to_be_bytes());
    frame[28..60].copy_from_slice(&tag);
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
    min_term: u64,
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
            min_term: 0,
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
            min_term: 0,
            secret: String::new(),
            timeout: REQUEST_TIMEOUT,
            tls,
            server_name: None,
        })
    }

    /// Reject any replicated checkpoint whose PacificA `term` is strictly less than `min_term`.
    pub fn with_min_term(mut self, min_term: u64) -> Self {
        self.min_term = min_term;
        self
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
                    term: 0,
                    flush_lsn: 0,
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
                    term: 0,
                    flush_lsn: 0,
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

        let (mut report, mut pending_ack) = match shutdown.as_deref_mut() {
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

        // Complete fsync, openability verification, term fencing, WAL parking, atomic rename,
        // directory fsync, and read-only reopen BEFORE sending `KAC2` to the primary. Always await
        // this blocking task to completion so `DirLock` is released and `local_dir` is quiescent
        // before any graceful shutdown (`follower.join()`) returns.
        let min_term = self.min_term;
        let (reopened, commit_id, synced_term, synced_lsn) = tokio::task::spawn_blocking({
            let local_dir = self.local_dir.clone();
            move || -> std::io::Result<(KvistStore, u64, u64, u64)> {
                staged.file.sync_all()?;

                // Never replace a working replica with something that cannot be opened.
                let staged_io = Arc::new(OsFileIo::open(&staged.path).map_err(|e| {
                    invalid(format!("cannot open the pages from the primary: {e}"))
                })?);
                let staged_sb = Superblock::load_latest(&*staged_io).map_err(|e| {
                    invalid(format!("cannot read superblock from the primary: {e}"))
                })?;

                // Enforce monotonic PacificA term fencing: reject stale-term or fenced checkpoints.
                let local_term = OsFileIo::open_read_only(&data_path)
                    .ok()
                    .and_then(|io| Superblock::load_latest(&io).ok().flatten())
                    .map(|sb| sb.term.max(sb.fenced_term))
                    .unwrap_or(0);
                let effective_min_term = min_term.max(local_term);
                if let Some(sb) = staged_sb.as_ref()
                    && (sb.role == SuperblockRole::Fenced || sb.term < sb.fenced_term)
                {
                    return Err(denied("rejecting checkpoint from fenced node"));
                }
                let (sb_term, sb_lsn, sb_commit_seq) = staged_sb
                    .as_ref()
                    .map(|sb| (sb.term, sb.wal_checkpoint_lsn, sb.commit_seq))
                    .unwrap_or((0, 0, 0));
                if sb_term < effective_min_term {
                    return Err(denied(&format!(
                        "rejecting stale primary checkpoint term {sb_term} < standby term {effective_min_term}"
                    )));
                }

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
                let commit_id = sb_commit_seq.max(reopened_latest);
                Ok((reopened, commit_id, sb_term, sb_lsn))
            }
        })
        .await
        .map_err(std::io::Error::other)??;

        report.commit_id = commit_id;
        self.last_commit_id = self.last_commit_id.max(commit_id);
        self.min_term = self.min_term.max(synced_term);
        pending_ack.term = synced_term;
        pending_ack.flush_lsn = synced_lsn;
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

// ---------------------------------------------------------------------------
// Hot-Standby Compact WAL-Frame Streaming (`KWAL`) + 4KB Page Catch-Up Fallback
// ---------------------------------------------------------------------------

/// Health and replication progress snapshot for a [`WalStandbyFollower`].
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct WalStandbyStatus {
    pub latest_term: u64,
    pub latest_flush_lsn: u64,
    pub latest_commit_id: u64,
    pub page_syncs: u64,
    pub wal_frames_received: u64,
    pub wal_bytes_received: u64,
    pub consecutive_errors: u64,
    pub last_error: Option<String>,
}

#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
struct WalWatermark {
    term: u64,
    flush_lsn: u64,
    commit_id: u64,
}

struct WalStandbyHandleInner {
    store: std::sync::RwLock<Option<Arc<KvistStore>>>,
    latest_term: AtomicU64,
    latest_flush_lsn: AtomicU64,
    latest_commit_id: AtomicU64,
    wal_frames_received: AtomicU64,
    wal_bytes_received: AtomicU64,
    wm_tx: watch::Sender<WalWatermark>,
    status: std::sync::RwLock<WalStandbyStatus>,
}

/// Cloneable handle for querying a live [`WalStandbyFollower`], running read-only standby SQL,
/// awaiting durable WAL flush LSNs, and promoting the standby in place via
/// [`KvistStore::promote_to_primary`].
#[derive(Clone)]
pub struct WalStandbyHandle {
    inner: Arc<WalStandbyHandleInner>,
}

impl std::fmt::Debug for WalStandbyHandle {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("WalStandbyHandle")
            .field("has_store", &self.store().is_some())
            .field("latest_term", &self.latest_term())
            .field("latest_flush_lsn", &self.latest_flush_lsn())
            .field("latest_commit_id", &self.latest_commit_id())
            .field("wal_frames_received", &self.wal_frames_received())
            .finish()
    }
}

impl WalStandbyHandle {
    fn new(initial_store: Option<KvistStore>) -> Self {
        let (store, term, lsn, cid) = match initial_store {
            Some(s) => {
                let t = s.term();
                let l = s.current_lsn();
                let c = s.latest_commits(1).first().map(|c| c.id.0).unwrap_or(0);
                (Some(Arc::new(s)), t, l, c)
            }
            None => (None, 0, 0, 0),
        };
        let (wm_tx, _rx) = watch::channel(WalWatermark {
            term,
            flush_lsn: lsn,
            commit_id: cid,
        });
        Self {
            inner: Arc::new(WalStandbyHandleInner {
                store: std::sync::RwLock::new(store),
                latest_term: AtomicU64::new(term),
                latest_flush_lsn: AtomicU64::new(lsn),
                latest_commit_id: AtomicU64::new(cid),
                wal_frames_received: AtomicU64::new(0),
                wal_bytes_received: AtomicU64::new(0),
                wm_tx,
                status: std::sync::RwLock::new(WalStandbyStatus {
                    latest_term: term,
                    latest_flush_lsn: lsn,
                    latest_commit_id: cid,
                    ..WalStandbyStatus::default()
                }),
            }),
        }
    }

    pub fn store(&self) -> Option<Arc<KvistStore>> {
        self.inner
            .store
            .read()
            .unwrap_or_else(|p| p.into_inner())
            .clone()
    }

    pub fn latest_term(&self) -> u64 {
        self.inner.latest_term.load(Ordering::Acquire)
    }

    pub fn latest_flush_lsn(&self) -> u64 {
        self.inner.latest_flush_lsn.load(Ordering::Acquire)
    }

    pub fn latest_commit_id(&self) -> u64 {
        self.inner.latest_commit_id.load(Ordering::Acquire)
    }

    pub fn wal_frames_received(&self) -> u64 {
        self.inner.wal_frames_received.load(Ordering::Acquire)
    }

    pub fn wal_bytes_received(&self) -> u64 {
        self.inner.wal_bytes_received.load(Ordering::Acquire)
    }

    pub fn status(&self) -> WalStandbyStatus {
        self.inner
            .status
            .read()
            .unwrap_or_else(|p| p.into_inner())
            .clone()
    }

    pub async fn wait_for_lsn(
        &self,
        target_term: u64,
        target_lsn: u64,
        timeout: Duration,
    ) -> std::io::Result<u64> {
        if self.latest_term() >= target_term && self.latest_flush_lsn() >= target_lsn {
            return Ok(self.latest_flush_lsn());
        }
        let mut rx = self.inner.wm_tx.subscribe();
        {
            let cur = *rx.borrow_and_update();
            if cur.term >= target_term && cur.flush_lsn >= target_lsn {
                return Ok(cur.flush_lsn);
            }
        }
        match tokio::time::timeout(
            timeout,
            rx.wait_for(|wm| wm.term >= target_term && wm.flush_lsn >= target_lsn),
        )
        .await
        {
            Ok(Ok(wm)) => Ok(wm.flush_lsn),
            Ok(Err(_)) => Err(std::io::Error::new(
                std::io::ErrorKind::BrokenPipe,
                "wal standby channel closed",
            )),
            Err(_) => Err(std::io::Error::new(
                std::io::ErrorKind::TimedOut,
                format!(
                    "timed out waiting for standby (term >= {target_term}, lsn >= {target_lsn}) \
                     (latest term={}, lsn={})",
                    self.latest_term(),
                    self.latest_flush_lsn()
                ),
            )),
        }
    }

    pub async fn wait_for_commit(
        &self,
        target_commit_id: u64,
        timeout: Duration,
    ) -> std::io::Result<u64> {
        if self.latest_commit_id() >= target_commit_id {
            return Ok(self.latest_commit_id());
        }
        let mut rx = self.inner.wm_tx.subscribe();
        {
            let cur = *rx.borrow_and_update();
            if cur.commit_id >= target_commit_id {
                return Ok(cur.commit_id);
            }
        }
        match tokio::time::timeout(timeout, rx.wait_for(|wm| wm.commit_id >= target_commit_id))
            .await
        {
            Ok(Ok(wm)) => Ok(wm.commit_id),
            Ok(Err(_)) => Err(std::io::Error::new(
                std::io::ErrorKind::BrokenPipe,
                "wal standby channel closed",
            )),
            Err(_) => Err(std::io::Error::new(
                std::io::ErrorKind::TimedOut,
                format!(
                    "timed out waiting for standby commit_id >= {target_commit_id} (latest={})",
                    self.latest_commit_id()
                ),
            )),
        }
    }

    fn set_store(&self, store: Option<KvistStore>) {
        *self.inner.store.write().unwrap_or_else(|p| p.into_inner()) = store.map(Arc::new);
    }

    fn record_page_sync(&self, store: KvistStore, term: u64, lsn: u64, commit_id: u64) {
        self.set_store(Some(store));
        let t = self
            .inner
            .latest_term
            .fetch_max(term, Ordering::AcqRel)
            .max(term);
        let l = self
            .inner
            .latest_flush_lsn
            .fetch_max(lsn, Ordering::AcqRel)
            .max(lsn);
        let c = self
            .inner
            .latest_commit_id
            .fetch_max(commit_id, Ordering::AcqRel)
            .max(commit_id);
        {
            let mut st = self.inner.status.write().unwrap_or_else(|p| p.into_inner());
            st.page_syncs += 1;
            st.consecutive_errors = 0;
            st.last_error = None;
            st.latest_term = t;
            st.latest_flush_lsn = l;
            st.latest_commit_id = c;
        }
        let next = WalWatermark {
            term: t,
            flush_lsn: l,
            commit_id: c,
        };
        self.inner.wm_tx.send_if_modified(|cur| {
            if *cur != next {
                *cur = next;
                true
            } else {
                false
            }
        });
    }

    fn record_wal_batch(
        &self,
        term: u64,
        lsn: u64,
        commit_id: u64,
        frame_count: u64,
        byte_count: u64,
    ) {
        let t = self
            .inner
            .latest_term
            .fetch_max(term, Ordering::AcqRel)
            .max(term);
        let l = self
            .inner
            .latest_flush_lsn
            .fetch_max(lsn, Ordering::AcqRel)
            .max(lsn);
        let c = self
            .inner
            .latest_commit_id
            .fetch_max(commit_id, Ordering::AcqRel)
            .max(commit_id);
        let frames = self
            .inner
            .wal_frames_received
            .fetch_add(frame_count, Ordering::AcqRel)
            + frame_count;
        let bytes = self
            .inner
            .wal_bytes_received
            .fetch_add(byte_count, Ordering::AcqRel)
            + byte_count;
        {
            let mut st = self.inner.status.write().unwrap_or_else(|p| p.into_inner());
            st.consecutive_errors = 0;
            st.last_error = None;
            st.latest_term = t;
            st.latest_flush_lsn = l;
            st.latest_commit_id = c;
            st.wal_frames_received = frames;
            st.wal_bytes_received = bytes;
        }
        let next = WalWatermark {
            term: t,
            flush_lsn: l,
            commit_id: c,
        };
        self.inner.wm_tx.send_if_modified(|cur| {
            if *cur != next {
                *cur = next;
                true
            } else {
                false
            }
        });
    }

    fn record_error(&self, err: &std::io::Error) -> u64 {
        let mut st = self.inner.status.write().unwrap_or_else(|p| p.into_inner());
        st.consecutive_errors += 1;
        st.last_error = Some(err.to_string());
        st.consecutive_errors
    }
}

/// Continuously streaming hot-standby task created by [`WalStandbyReplica::spawn_follower`].
pub struct WalStandbyFollower {
    handle: WalStandbyHandle,
    task: tokio::task::JoinHandle<()>,
}

impl WalStandbyFollower {
    pub fn handle(&self) -> WalStandbyHandle {
        self.handle.clone()
    }

    pub fn store(&self) -> Option<Arc<KvistStore>> {
        self.handle.store()
    }

    pub fn latest_term(&self) -> u64 {
        self.handle.latest_term()
    }

    pub fn latest_flush_lsn(&self) -> u64 {
        self.handle.latest_flush_lsn()
    }

    pub fn latest_commit_id(&self) -> u64 {
        self.handle.latest_commit_id()
    }

    pub fn wal_frames_received(&self) -> u64 {
        self.handle.wal_frames_received()
    }

    pub fn wal_bytes_received(&self) -> u64 {
        self.handle.wal_bytes_received()
    }

    pub fn status(&self) -> WalStandbyStatus {
        self.handle.status()
    }

    pub async fn wait_for_lsn(
        &self,
        target_term: u64,
        target_lsn: u64,
        timeout: Duration,
    ) -> std::io::Result<u64> {
        self.handle
            .wait_for_lsn(target_term, target_lsn, timeout)
            .await
    }

    pub async fn wait_for_commit(
        &self,
        target_commit_id: u64,
        timeout: Duration,
    ) -> std::io::Result<u64> {
        self.handle.wait_for_commit(target_commit_id, timeout).await
    }

    pub fn abort(&self) {
        self.task.abort();
    }

    pub async fn join(self) -> std::io::Result<()> {
        self.task.await.map_err(std::io::Error::other)
    }
}

enum WalStreamOutcome {
    NeedsPageSync,
    Shutdown,
    Closed,
}

/// Hot-standby replication client that uses existing 4KB CoW page streaming (`KREP`) for initial
/// bootstrap and lag catch-up, then switches to compact deterministic WAL-frame streaming (`KWAL`)
/// with per-batch local `fsync` and term-stamped `KACK(term, flush_lsn)` acknowledgements!
pub struct WalStandbyReplica {
    endpoint: PrimaryEndpoint,
    local_dir: PathBuf,
    store: Option<KvistStore>,
    store_config: StoreConfig,
    min_term: u64,
    force_initial_page_sync: bool,
    secret: String,
    timeout: Duration,
    tls: Option<TlsConnector>,
    server_name: Option<ServerName<'static>>,
}

impl WalStandbyReplica {
    pub fn new(primary_addr: SocketAddr, local_dir: impl Into<PathBuf>) -> Self {
        Self {
            endpoint: PrimaryEndpoint::Addr(primary_addr),
            local_dir: local_dir.into(),
            store: None,
            store_config: StoreConfig::default(),
            min_term: 0,
            force_initial_page_sync: false,
            secret: String::new(),
            timeout: REQUEST_TIMEOUT,
            tls: None,
            server_name: None,
        }
    }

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
            store_config: StoreConfig::default(),
            min_term: 0,
            force_initial_page_sync: false,
            secret: String::new(),
            timeout: REQUEST_TIMEOUT,
            tls,
            server_name: None,
        })
    }

    pub fn with_secret(mut self, secret: impl Into<String>) -> Self {
        self.secret = secret.into();
        self
    }

    pub fn with_tls(mut self, tls: &ReplicationClientTls) -> std::io::Result<Self> {
        let config = tls.build_config()?;
        if let Some(name) = &tls.server_name {
            self.server_name = Some(parse_server_name(name)?);
        }
        self.tls = Some(TlsConnector::from(config));
        Ok(self)
    }

    pub fn with_tls_config(mut self, config: Arc<ClientConfig>) -> Self {
        self.tls = Some(TlsConnector::from(config));
        self
    }

    pub fn with_server_name(mut self, server_name: impl Into<String>) -> std::io::Result<Self> {
        self.server_name = Some(parse_server_name(&server_name.into())?);
        Ok(self)
    }

    pub fn with_timeout(mut self, timeout: Duration) -> Self {
        self.timeout = timeout;
        self
    }

    /// Reject any primary whose PacificA `term` is strictly less than `min_term`.
    pub fn with_min_term(mut self, min_term: u64) -> Self {
        self.min_term = min_term;
        self
    }

    /// Override the [`StoreConfig`] used when opening the local standby [`KvistStore`].
    pub fn with_store_config(mut self, config: StoreConfig) -> Self {
        self.store_config = config;
        self
    }

    /// Force an authoritative 4KB CoW page sync (`KREP`) before switching to `KWAL` streaming.
    ///
    /// Used when a fenced/demoted old primary rejoins under a newer primary so any diverged local
    /// pages or uncommitted WAL tail are rolled back unconditionally.
    pub fn with_force_initial_page_sync(mut self, force: bool) -> Self {
        self.force_initial_page_sync = force;
        self
    }

    pub fn store(&self) -> Option<&KvistStore> {
        self.store.as_ref()
    }

    pub fn local_dir(&self) -> &Path {
        &self.local_dir
    }

    fn resolve_tls_server_name(&self) -> std::io::Result<Option<ServerName<'static>>> {
        if self.tls.is_none() {
            if self.server_name.is_some() {
                return Err(std::io::Error::new(
                    std::io::ErrorKind::InvalidInput,
                    "TLS server_name is set, but TLS is not enabled on this standby",
                ));
            }
            return Ok(None);
        }
        match &self.server_name {
            Some(name) => Ok(Some(name.clone())),
            None => self.endpoint.default_server_name().map(Some),
        }
    }

    /// Bootstrap or catch up the local standby directory via 4KB CoW page streaming (`KREP`),
    /// rewriting BOTH staged superblock slots to `SuperblockRole::Standby` BEFORE the atomic
    /// rename so a crash at any point can never wake up as a writable primary.
    async fn page_catchup(
        &mut self,
        handle: &WalStandbyHandle,
        shutdown: &mut watch::Receiver<bool>,
    ) -> std::io::Result<()> {
        if *shutdown.borrow() {
            return Ok(());
        }
        // Release the writable standby `KvistStore` (and its `DirLock`) before staging.
        self.store = None;
        handle.set_store(None);

        let helper = ReplicationReplica {
            endpoint: self.endpoint.clone(),
            local_dir: self.local_dir.clone(),
            store: None,
            last_commit_id: 0,
            min_term: self.min_term,
            secret: self.secret.clone(),
            timeout: self.timeout,
            tls: self.tls.clone(),
            server_name: self.server_name.clone(),
        };
        let tls_server_name = helper.resolve_tls_server_name()?;
        let data_path = self.local_dir.join("kvist.data");
        let wal_path = self.local_dir.join("kvist.wal");
        let wal_bak = self.local_dir.join("kvist.wal.sync_bak");

        let (mut staged, known) = tokio::task::spawn_blocking({
            let (local_dir, data_path) = (self.local_dir.clone(), data_path.clone());
            move || {
                fs::create_dir_all(&local_dir)?;
                let dir_lock = DirLock::acquire(&local_dir)
                    .map_err(|e| std::io::Error::other(e.to_string()))?;
                crate::tiering::remove_stale_tmp_files(&local_dir)?;
                StagedFile::copy_of(&data_path, dir_lock)
            }
        })
        .await
        .map_err(std::io::Error::other)??;

        if *shutdown.borrow() {
            drop(staged);
            return Ok(());
        }

        let (report, mut pending_ack) = tokio::select! {
            biased;
            () = wait_for_shutdown(shutdown) => {
                drop(staged);
                return Ok(());
            }
            res = helper.receive(&mut staged, &known, tls_server_name) => res?,
        };

        if *shutdown.borrow() {
            drop(pending_ack);
            drop(staged);
            return Ok(());
        }

        let min_term = self.min_term;
        let store_config = self.store_config.clone();
        let (reopened, term, flush_lsn, commit_id) = tokio::task::spawn_blocking({
            let local_dir = self.local_dir.clone();
            move || -> std::io::Result<(KvistStore, u64, u64, u64)> {
                staged.file.sync_all()?;

                let staged_io = Arc::new(OsFileIo::open(&staged.path).map_err(|e| {
                    invalid(format!("cannot open the pages from the primary: {e}"))
                })?);
                let mut staged_sb = Superblock::load_latest(&*staged_io)
                    .map_err(|e| invalid(format!("cannot read superblock from the primary: {e}")))?
                    .ok_or_else(|| invalid("primary sent no valid superblock"))?;

                let local_sb = OsFileIo::open_read_only(&data_path)
                    .ok()
                    .and_then(|io| Superblock::load_latest(&io).ok().flatten());
                let local_term = local_sb
                    .as_ref()
                    .map(|sb| sb.term.max(sb.fenced_term))
                    .unwrap_or(0);
                let local_ckpt_lsn = local_sb.as_ref().map(|sb| sb.wal_checkpoint_lsn).unwrap_or(0);
                let effective_min_term = min_term.max(local_term);
                if staged_sb.role == SuperblockRole::Fenced
                    || staged_sb.term < staged_sb.fenced_term
                {
                    return Err(denied("rejecting checkpoint from fenced node"));
                }
                if staged_sb.term < effective_min_term {
                    return Err(denied(&format!(
                        "rejecting stale primary checkpoint term {} < standby term {effective_min_term}",
                        staged_sb.term
                    )));
                }

                // Rewrite BOTH superblock slots in the staged file as `Standby` before the atomic
                // rename so crash recovery always sees a valid dual-superblock `Standby` store.
                let ack_term = staged_sb.term;
                let ack_lsn = staged_sb.wal_checkpoint_lsn;
                staged_sb.role = SuperblockRole::Standby;
                let encoded_sb = staged_sb.encode();
                staged.write_page(SUPERBLOCK_A_PAGE, &encoded_sb)?;
                staged.write_page(SUPERBLOCK_B_PAGE, &encoded_sb)?;
                staged.file.sync_all()?;

                // Verify openability of the staged data file before swapping it into place.
                let verify_io = Arc::new(OsFileIo::open(&staged.path).map_err(|e| {
                    invalid(format!("cannot reopen staged standby data: {e}"))
                })?);
                let (wal, clock) = (Arc::new(SimIo::new()), Arc::new(SystemClock));
                let opened =
                    KvistStore::open_with_io(verify_io, wal, clock, StoreConfig::default())
                        .map_err(|e| {
                            invalid(format!("cannot open standby pages from primary: {e}"))
                        })?;
                drop(opened);

                // Check whether existing local WAL tail is completely covered by `ack_lsn`.
                // When covered, rename `kvist.data` FIRST and remove `kvist.wal` AFTER so a power
                // cut between the two renames never loses uncheckpointed `KACK`'d local WAL frames!
                let local_wal_max_lsn = OsFileIo::open_read_only(&wal_path)
                    .ok()
                    .and_then(|wio| {
                        let mut r = kvist_store::wal::WalReader::new(&wio, local_ckpt_lsn).ok()?;
                        while r.next_record().ok()?.is_some() {}
                        r.last_lsn()
                    })
                    .unwrap_or(0);
                if ack_lsn >= local_wal_max_lsn {
                    fs::rename(&staged.path, &data_path)?;
                    staged.mark_renamed();
                    sync_dir(&local_dir)?;
                    if wal_path.exists() {
                        let _ = fs::remove_file(&wal_path);
                        let _ = sync_dir(&local_dir);
                    }
                } else {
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
                }
                // Release `staged` (and its `DirLock`) before opening the writable `KvistStore`.
                drop(staged);

                let reopened = KvistStore::open(&local_dir, store_config)
                    .map_err(|e| std::io::Error::other(e.to_string()))?;
                let latest_cid = reopened
                    .latest_commits(1)
                    .first()
                    .map(|c| c.id.0)
                    .unwrap_or(0)
                    .max(staged_sb.commit_seq);
                Ok((reopened, ack_term, ack_lsn, latest_cid))
            }
        })
        .await
        .map_err(std::io::Error::other)??;

        self.min_term = self.min_term.max(term);
        self.store = Some(reopened.clone());
        handle.record_page_sync(reopened, term, flush_lsn, commit_id);

        pending_ack.term = term;
        pending_ack.flush_lsn = flush_lsn;
        tokio::select! {
            biased;
            () = wait_for_shutdown(shutdown) => {}
            res = send_ack(pending_ack, &self.secret, self.timeout) => {
                if let Err(e) = res {
                    tracing::debug!(
                        error = %e,
                        generation = report.generation,
                        "failed to send KAC2 after durable standby bootstrap"
                    );
                }
            }
        }
        Ok(())
    }

    async fn stream_wal_once(
        &mut self,
        handle: &WalStandbyHandle,
        shutdown: &mut watch::Receiver<bool>,
    ) -> std::io::Result<WalStreamOutcome> {
        let Some(store) = self.store.clone() else {
            return Ok(WalStreamOutcome::NeedsPageSync);
        };
        let tls_server_name = self.resolve_tls_server_name()?;
        let limit = self.timeout;
        let tcp = tokio::time::timeout(limit, self.endpoint.connect()).await??;
        match (&self.tls, tls_server_name) {
            (Some(connector), Some(server_name)) => {
                let tls_stream =
                    tokio::time::timeout(limit, connector.connect(server_name, tcp)).await??;
                self.stream_wal_over(tls_stream, store, handle, shutdown)
                    .await
            }
            (None, None) => self.stream_wal_over(tcp, store, handle, shutdown).await,
            _ => Err(std::io::Error::new(
                std::io::ErrorKind::InvalidInput,
                "inconsistent TLS configuration on WAL standby",
            )),
        }
    }

    async fn stream_wal_over<S>(
        &mut self,
        mut stream: S,
        store: KvistStore,
        handle: &WalStandbyHandle,
        shutdown: &mut watch::Receiver<bool>,
    ) -> std::io::Result<WalStreamOutcome>
    where
        S: AsyncRead + AsyncWrite + Unpin,
    {
        let limit = self.timeout;
        let mut server_nonce = [0u8; 32];
        tokio::time::timeout(limit, stream.read_exact(&mut server_nonce)).await??;
        let client_nonce: [u8; 32] = rand::random();
        let mac = handshake_mac(&self.secret, b"wal-replica", &server_nonce, &client_nonce);
        let hello = [WAL_STREAM_MAGIC.as_slice(), &client_nonce, &mac].concat();
        tokio::time::timeout(limit, async {
            stream.write_all(&hello).await?;
            stream.flush().await
        })
        .await??;
        let mut proof = [0u8; 32];
        tokio::time::timeout(limit, stream.read_exact(&mut proof))
            .await?
            .map_err(|_| denied("primary rejected the replication secret"))?;
        let expected_proof =
            handshake_mac(&self.secret, b"wal-primary", &server_nonce, &client_nonce);
        if !mac_matches(&proof, &expected_proof) {
            return Err(denied("primary does not know the replication secret"));
        }

        // Send standby (term, flush_lsn) hello.
        let standby_term = self.min_term.max(store.term()).max(store.fenced_term());
        let standby_lsn = store.current_lsn();
        let req_tag = wal_hello_mac(
            &self.secret,
            &server_nonce,
            &client_nonce,
            standby_term,
            standby_lsn,
        );
        let mut req = [0u8; 48];
        req[0..8].copy_from_slice(&standby_term.to_be_bytes());
        req[8..16].copy_from_slice(&standby_lsn.to_be_bytes());
        req[16..48].copy_from_slice(&req_tag);
        tokio::time::timeout(limit, async {
            stream.write_all(&req).await?;
            stream.flush().await
        })
        .await??;

        let mut reply = [0u8; 49];
        tokio::time::timeout(limit, stream.read_exact(&mut reply)).await??;
        let status = reply[0];
        let primary_term = u64::from_be_bytes(reply[1..9].try_into().unwrap());
        let primary_lsn = u64::from_be_bytes(reply[9..17].try_into().unwrap());
        let reply_tag: [u8; 32] = reply[17..49].try_into().unwrap();
        let expected_reply = wal_ready_mac(
            &self.secret,
            &server_nonce,
            &client_nonce,
            status,
            primary_term,
            primary_lsn,
        );
        if !mac_matches(&reply_tag, &expected_reply) {
            return Err(denied("primary sent invalid KWAL ready MAC"));
        }

        match status {
            WAL_STATUS_OK => {
                if primary_term < standby_term {
                    return Err(denied(&format!(
                        "rejecting stale primary term {primary_term} < standby term {standby_term}"
                    )));
                }
            }
            WAL_STATUS_NEEDS_PAGE_SYNC => return Ok(WalStreamOutcome::NeedsPageSync),
            WAL_STATUS_NOT_PRIMARY => {
                return Err(denied("remote replication node is not primary"));
            }
            WAL_STATUS_STALE_TERM => {
                return Err(denied(&format!(
                    "rejecting stale primary term {primary_term} < standby term {standby_term}"
                )));
            }
            other => {
                return Err(invalid(format!("unknown KWAL handshake status {other}")));
            }
        }

        let mut seq = 1u64;
        loop {
            if *shutdown.borrow() {
                let _ = stream.shutdown().await;
                return Ok(WalStreamOutcome::Shutdown);
            }
            let mut hdr = [0u8; 20];
            let read_hdr = tokio::select! {
                biased;
                () = wait_for_shutdown(shutdown) => {
                    let _ = stream.shutdown().await;
                    return Ok(WalStreamOutcome::Shutdown);
                }
                res = stream.read_exact(&mut hdr) => res,
            };
            match read_hdr {
                Ok(_) => {}
                Err(e) if e.kind() == std::io::ErrorKind::UnexpectedEof => {
                    return Ok(WalStreamOutcome::Closed);
                }
                Err(e) => return Err(e),
            }
            if &hdr[0..4] != WAL_FRAME_MAGIC {
                return Err(invalid("bad KWAL frame batch magic"));
            }
            let batch_term = u64::from_be_bytes(hdr[4..12].try_into().unwrap());
            let frame_count = u32::from_be_bytes(hdr[12..16].try_into().unwrap()) as usize;
            let payload_len = u32::from_be_bytes(hdr[16..20].try_into().unwrap()) as usize;
            if frame_count == 0
                || frame_count > MAX_WAL_BATCH_FRAMES
                || payload_len > MAX_WAL_BATCH_BYTES + frame_count * 28
            {
                return Err(invalid("invalid KWAL frame batch dimensions"));
            }

            let cur_min_term = self.min_term.max(store.term()).max(store.fenced_term());
            if batch_term < cur_min_term {
                return Err(denied(&format!(
                    "rejecting stale WAL frame batch term {batch_term} < standby term {cur_min_term}"
                )));
            }

            let mut payload = vec![0u8; payload_len];
            tokio::time::timeout(limit, stream.read_exact(&mut payload)).await??;
            let mut tag = [0u8; 32];
            tokio::time::timeout(limit, stream.read_exact(&mut tag)).await??;

            let mut digest = Sha256::new();
            digest.update(hdr);
            digest.update(&payload);
            let expected_tag =
                wal_frame_mac(&self.secret, &server_nonce, &client_nonce, seq, digest);
            if !mac_matches(&tag, &expected_tag) {
                return Err(denied("KWAL frame batch MAC mismatch"));
            }
            seq += 1;

            // Parse frames from payload.
            let mut frames = Vec::with_capacity(frame_count);
            let mut pos = 0usize;
            let mut total_wal_bytes = 0u64;
            for _ in 0..frame_count {
                if pos + 28 > payload.len() {
                    return Err(invalid("truncated KWAL frame entry"));
                }
                let f_term = u64::from_be_bytes(payload[pos..pos + 8].try_into().unwrap());
                let f_lsn = u64::from_be_bytes(payload[pos + 8..pos + 16].try_into().unwrap());
                let f_commit_id =
                    u64::from_be_bytes(payload[pos + 16..pos + 24].try_into().unwrap());
                let f_len =
                    u32::from_be_bytes(payload[pos + 24..pos + 28].try_into().unwrap()) as usize;
                pos += 28;
                if pos + f_len > payload.len() {
                    return Err(invalid("truncated KWAL frame bytes"));
                }
                if f_term < cur_min_term {
                    return Err(denied(&format!(
                        "rejecting stale WAL frame term {f_term} < standby term {cur_min_term}"
                    )));
                }
                total_wal_bytes += f_len as u64;
                frames.push(WalFrame {
                    term: f_term,
                    lsn: f_lsn,
                    commit_id: f_commit_id,
                    bytes: payload[pos..pos + f_len].to_vec(),
                });
                pos += f_len;
            }
            if pos != payload.len() {
                return Err(invalid("trailing bytes in KWAL batch payload"));
            }

            let max_frame_term = frames.iter().map(|f| f.term).max().unwrap_or(0);
            // Apply and durably fsync WAL frames on the standby store BEFORE sending `KACK`.
            let apply_store = store.clone();
            let (flush_lsn, commit_id) = tokio::task::spawn_blocking(move || {
                apply_store.apply_replicated_wal_frames(&frames)
            })
            .await
            .map_err(std::io::Error::other)?
            .map_err(|e| match e {
                kvist_store::StoreError::Fenced { .. } | kvist_store::StoreError::ReadOnly => {
                    denied(&e.to_string())
                }
                other => std::io::Error::other(other.to_string()),
            })?;

            self.min_term = self.min_term.max(max_frame_term);
            handle.record_wal_batch(
                batch_term,
                flush_lsn,
                commit_id,
                frame_count as u64,
                total_wal_bytes,
            );

            // Send term-stamped `KACK(term, flush_lsn, commit_id, mac)`.
            let ack_tag = wal_ack_mac(
                &self.secret,
                &server_nonce,
                &client_nonce,
                batch_term,
                flush_lsn,
                commit_id,
            );
            let mut ack = [0u8; WAL_ACK_FRAME_LEN];
            ack[0..4].copy_from_slice(ACK_MAGIC);
            ack[4..12].copy_from_slice(&batch_term.to_be_bytes());
            ack[12..20].copy_from_slice(&flush_lsn.to_be_bytes());
            ack[20..28].copy_from_slice(&commit_id.to_be_bytes());
            ack[28..60].copy_from_slice(&ack_tag);
            tokio::time::timeout(limit, async {
                stream.write_all(&ack).await?;
                stream.flush().await
            })
            .await??;
        }
    }

    /// Spawn a background [`WalStandbyFollower`] that bootstraps via 4KB CoW page sync when
    /// needed and then continuously streams compact WAL frames with local `fsync` + term-stamped
    /// `KACK` confirmations until `shutdown` fires.
    pub fn spawn_follower(
        mut self,
        retry_interval: Duration,
        mut shutdown: watch::Receiver<bool>,
    ) -> WalStandbyFollower {
        let handle = WalStandbyHandle::new(self.store.clone());
        let task_handle = handle.clone();
        let task = tokio::spawn(async move {
            // Open an existing on-disk Standby store off the Tokio worker thread (only if already
            // in `Standby` role; a `Primary` or `Fenced` data dir MUST perform `page_catchup` via
            // `KREP` to roll back any potentially diverged local WAL/pages!).
            if !self.force_initial_page_sync
                && self.store.is_none()
                && self.local_dir.join("kvist.data").exists()
            {
                let local_dir = self.local_dir.clone();
                let store_cfg = self.store_config.clone();
                if let Ok(Ok(existing)) =
                    tokio::task::spawn_blocking(move || KvistStore::open(&local_dir, store_cfg))
                        .await
                {
                    if existing.role().is_standby() {
                        let t = existing.term();
                        let lsn = existing.current_lsn();
                        let cid = existing.latest_commits(1).first().map_or(0, |c| c.id.0);
                        self.min_term = self.min_term.max(t);
                        self.store = Some(existing.clone());
                        task_handle.record_page_sync(existing, t, lsn, cid);
                    } else {
                        drop(existing);
                    }
                }
            }
            loop {
                if *shutdown.borrow() {
                    break;
                }
                if self.store.is_none() {
                    match self.page_catchup(&task_handle, &mut shutdown).await {
                        Ok(()) => {
                            if *shutdown.borrow() {
                                break;
                            }
                            continue;
                        }
                        Err(err) => {
                            let consecutive = task_handle.record_error(&err);
                            tracing::warn!(
                                error = %err,
                                consecutive_errors = consecutive,
                                "wal standby bootstrap page sync failed"
                            );
                            let shift = consecutive.saturating_sub(1).min(16) as u32;
                            let base = retry_interval.max(MIN_ERROR_BACKOFF);
                            let max_backoff = MAX_ERROR_BACKOFF.max(retry_interval);
                            let delay = base.saturating_mul(1u32 << shift).min(max_backoff);
                            if wait_or_shutdown(delay, &mut shutdown).await {
                                break;
                            }
                            continue;
                        }
                    }
                }

                match self.stream_wal_once(&task_handle, &mut shutdown).await {
                    Ok(WalStreamOutcome::Shutdown) => break,
                    Ok(WalStreamOutcome::NeedsPageSync) => {
                        if let Err(err) = self.page_catchup(&task_handle, &mut shutdown).await {
                            let consecutive = task_handle.record_error(&err);
                            tracing::warn!(
                                error = %err,
                                consecutive_errors = consecutive,
                                "wal standby catch-up page sync failed"
                            );
                            let shift = consecutive.saturating_sub(1).min(16) as u32;
                            let base = retry_interval.max(MIN_ERROR_BACKOFF);
                            let max_backoff = MAX_ERROR_BACKOFF.max(retry_interval);
                            let delay = base.saturating_mul(1u32 << shift).min(max_backoff);
                            if wait_or_shutdown(delay, &mut shutdown).await {
                                break;
                            }
                        }
                    }
                    Ok(WalStreamOutcome::Closed) => {
                        if wait_or_shutdown(retry_interval, &mut shutdown).await {
                            break;
                        }
                    }
                    Err(err) => {
                        let consecutive = task_handle.record_error(&err);
                        tracing::warn!(
                            error = %err,
                            consecutive_errors = consecutive,
                            "wal standby stream error"
                        );
                        let shift = consecutive.saturating_sub(1).min(16) as u32;
                        let base = retry_interval.max(MIN_ERROR_BACKOFF);
                        let max_backoff = MAX_ERROR_BACKOFF.max(retry_interval);
                        let delay = base.saturating_mul(1u32 << shift).min(max_backoff);
                        if wait_or_shutdown(delay, &mut shutdown).await {
                            break;
                        }
                    }
                }
            }
        });
        WalStandbyFollower { handle, task }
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
