//! Bottomless CoW Page Tiering, Pure-Rust AWS S3 SigV4 HTTP Client, Lazy On-Demand 4KB Page Faulting,
//! and Incremental `git push` / `git pull` Branch Sync!
//!
//! Because every committed 4KB page in `kvist-store` is strictly Copy-on-Write immutable:
//! - Content-addressed pages deduplicate automatically across checkpoints and branches.
//! - A fresh node can cold-boot a multi-GB database in milliseconds with **0 local data pages**
//!   via [`TieredStorageIo`], lazily faulting only the exact 4KB pages touched by a SQL query!
//! - [`S3HttpObjectStore`] speaks real HTTP/1.1 + AWS Signature Version 4 (`AWS4-HMAC-SHA256`)
//!   with zero heavyweight cloud SDK dependencies.

use std::collections::{BTreeMap, HashMap, HashSet};
use std::fs::{self, File, OpenOptions};
use std::io::{Seek, SeekFrom, Write};
use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::{Arc, Mutex, PoisonError, RwLock, Weak};
use std::time::{Duration, Instant};

use kvist_store::wal::Wal;
use kvist_store::{
    CheckpointReader, CommitId, DirLock, KvistStore, OsFileIo, PAGE_SIZE, PageId, SimIo, StorageIo,
    StoreConfig, SystemClock,
};
use serde::{Deserialize, Serialize};
use sha2::{Digest, Sha256};

#[derive(Debug, thiserror::Error)]
pub enum TierError {
    #[error("I/O error: {0}")]
    Io(#[from] std::io::Error),
    #[error("store error: {0}")]
    Store(#[from] kvist_store::StoreError),
    #[error("manifest error: {0}")]
    Manifest(String),
    #[error("http error (status {status}): {body}")]
    Http { status: u16, body: String },
    #[error("checksum mismatch for page {page_id}")]
    ChecksumMismatch { page_id: PageId },
}

pub type TierResult<T> = std::result::Result<T, TierError>;

impl TierError {
    /// Whether it makes sense to try again soon.
    fn is_transient(&self) -> bool {
        use std::io::ErrorKind::*;
        match self {
            // S3 answers 400 to an upload that stalled.
            TierError::Http { status: 400, body } => body.contains("RequestTimeout"),
            TierError::Http { status, .. } => matches!(status, 408 | 429 | 500..=599),
            TierError::Io(e) => matches!(
                e.kind(),
                TimedOut
                    | WouldBlock
                    | Interrupted
                    | ConnectionRefused
                    | ConnectionReset
                    | ConnectionAborted
                    | HostUnreachable
                    | NetworkUnreachable
                    | BrokenPipe
                    | UnexpectedEof
            ),
            // Perhaps it was damaged on the way.
            TierError::ChecksumMismatch { .. } => true,
            TierError::Store(_) | TierError::Manifest(_) => false,
        }
    }
}

/// Result of a conditional compare-and-swap object write (`If-None-Match` / `If-Match`).
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum CasPutOutcome {
    /// The conditional write succeeded and stored the object with the returned `ETag`.
    Written { etag: String },
    /// The precondition failed (HTTP `412 Precondition Failed` or `409 Conflict`).
    PreconditionFailed,
}

/// Minimal object storage backend trait (S3, Cloudflare R2, Tigris, MinIO, or local filesystem).
/// Implementations need not retry: that happens here, see `with_retries`.
pub trait ObjectStore: Send + Sync {
    fn put_object(&self, key: &str, bytes: &[u8]) -> TierResult<()>;
    fn get_object(&self, key: &str) -> TierResult<Vec<u8>>;
    fn exists(&self, key: &str) -> TierResult<bool>;

    /// Fetch an object together with its `ETag` version token, or `Ok(None)` if absent (`404`).
    fn get_object_with_etag(&self, _key: &str) -> TierResult<Option<(Vec<u8>, String)>> {
        Err(std::io::Error::new(
            std::io::ErrorKind::Unsupported,
            "object store does not support ETag reads",
        )
        .into())
    }

    /// Atomically create an object only if it does not yet exist (`If-None-Match: *`).
    fn put_object_if_none_match(&self, _key: &str, _data: &[u8]) -> TierResult<CasPutOutcome> {
        Err(std::io::Error::new(
            std::io::ErrorKind::Unsupported,
            "object store does not support conditional If-None-Match writes",
        )
        .into())
    }

    /// Atomically overwrite an object only if its current `ETag` matches `expected_etag` (`If-Match`).
    fn put_object_if_match(
        &self,
        _key: &str,
        _data: &[u8],
        _expected_etag: &str,
    ) -> TierResult<CasPutOutcome> {
        Err(std::io::Error::new(
            std::io::ErrorKind::Unsupported,
            "object store does not support conditional If-Match writes",
        )
        .into())
    }

    /// How many objects [`Self::put_objects`] should get at once.
    fn batch_size(&self) -> usize {
        1
    }

    /// Store several objects. If it fails, some of them may be there, but none is incomplete.
    fn put_objects(&self, objects: &[(String, Vec<u8>)]) -> TierResult<()> {
        (objects.iter()).try_for_each(|(key, bytes)| self.put_object(key, bytes))
    }
}

/// Waiting times before each further attempt.
const RETRY_DELAYS_MS: [u64; 3] = [25, 100, 400];
/// No more attempts after this long. A timeout takes longer, and whoever waits for a page may keep
/// all writers waiting.
const RETRY_FOR: Duration = Duration::from_secs(5);

/// Object stores fail now and then, and expect clients to repeat the request.
fn with_retries<T>(mut request: impl FnMut() -> TierResult<T>) -> TierResult<T> {
    let start = Instant::now();
    for delay in RETRY_DELAYS_MS {
        match request() {
            Err(e) if e.is_transient() && start.elapsed() < RETRY_FOR => {
                tracing::debug!(error = %e, "object store request failed, trying again");
                std::thread::sleep(Duration::from_millis(delay));
            }
            res => return res,
        }
    }
    request()
}

fn put(object_store: &dyn ObjectStore, key: &str, bytes: &[u8]) -> TierResult<()> {
    with_retries(|| object_store.put_object(key, bytes))
}

fn get(object_store: &dyn ObjectStore, key: &str) -> TierResult<Vec<u8>> {
    with_retries(|| object_store.get_object(key))
}

fn exists(object_store: &dyn ObjectStore, key: &str) -> TierResult<bool> {
    with_retries(|| object_store.exists(key))
}

/// Fetch a page and verify its SHA-256.
fn get_page(object_store: &dyn ObjectStore, entry: &TieredPageEntry) -> TierResult<Vec<u8>> {
    with_retries(|| {
        let bytes = object_store.get_object(&entry.object_key)?;
        if bytes.len() != PAGE_SIZE || sha256_hex(&bytes) != entry.sha256_hex {
            return Err(TierError::ChecksumMismatch {
                page_id: entry.page_id,
            });
        }
        Ok(bytes)
    })
}

// ============================================================================
// 1. Pure-Rust RFC 2104 HMAC-SHA256 & AWS Signature Version 4 S3 HTTP Client
// ============================================================================

#[derive(Clone)]
pub struct S3Config {
    /// Host and optional port, e.g. `"127.0.0.1:9000"` or `"s3.us-east-1.amazonaws.com:443"`.
    pub endpoint_host: String,
    pub bucket: String,
    pub region: String,
    pub access_key_id: String,
    pub secret_access_key: String,
    pub timeout: Duration,
    /// Enable TLS (`https://`) via `rustls` + `webpki-roots` for live AWS S3 / Cloudflare R2.
    pub use_tls: bool,
}

// Written by hand to keep secrets out of logs.
impl std::fmt::Debug for S3Config {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("S3Config")
            .field("endpoint_host", &self.endpoint_host)
            .field("bucket", &self.bucket)
            .field("region", &self.region)
            .field("access_key_id", &self.access_key_id)
            .field("timeout", &self.timeout)
            .field("use_tls", &self.use_tls)
            .finish_non_exhaustive()
    }
}

impl S3Config {
    pub fn new(
        endpoint_host: impl Into<String>,
        bucket: impl Into<String>,
        region: impl Into<String>,
        access_key_id: impl Into<String>,
        secret_access_key: impl Into<String>,
    ) -> Self {
        Self {
            endpoint_host: endpoint_host.into(),
            bucket: bucket.into(),
            region: region.into(),
            access_key_id: access_key_id.into(),
            secret_access_key: secret_access_key.into(),
            timeout: Duration::from_secs(15),
            use_tls: false,
        }
    }

    pub fn with_tls(mut self, enabled: bool) -> Self {
        self.use_tls = enabled;
        self
    }
}

/// Pure-Rust RFC 2104 HMAC-SHA256 (zero extra crate dependencies).
pub fn hmac_sha256(key: &[u8], data: &[u8]) -> [u8; 32] {
    const BLOCK: usize = 64;
    let mut k_pad = [0u8; BLOCK];
    if key.len() > BLOCK {
        let h = Sha256::digest(key);
        k_pad[..32].copy_from_slice(&h);
    } else {
        k_pad[..key.len()].copy_from_slice(key);
    }

    let mut ipad = [0x36u8; BLOCK];
    let mut opad = [0x5cu8; BLOCK];
    for i in 0..BLOCK {
        ipad[i] ^= k_pad[i];
        opad[i] ^= k_pad[i];
    }

    let mut inner = Sha256::new();
    inner.update(ipad);
    inner.update(data);
    let inner_hash = inner.finalize();

    let mut outer = Sha256::new();
    outer.update(opad);
    outer.update(inner_hash);
    outer.finalize().into()
}

fn canonicalize_sigv4_header_value(value: &str) -> String {
    let trimmed = value.trim();
    let mut out = String::with_capacity(trimmed.len());
    let mut in_quotes = false;
    let mut prev_space = false;
    for ch in trimmed.chars() {
        if ch == '"' {
            in_quotes = !in_quotes;
            prev_space = false;
            out.push(ch);
        } else if !in_quotes && (ch == ' ' || ch == '\t') {
            if !prev_space {
                out.push(' ');
                prev_space = true;
            }
        } else {
            prev_space = false;
            out.push(ch);
        }
    }
    out
}

fn validate_header_value<'a>(name: &str, value: &'a str) -> TierResult<&'a str> {
    let trimmed = value.trim();
    if trimmed.is_empty() || trimmed.contains(['\r', '\n']) {
        return Err(std::io::Error::new(
            std::io::ErrorKind::InvalidInput,
            format!("invalid {name} header value"),
        )
        .into());
    }
    Ok(trimmed)
}

fn is_s3_no_such_bucket(body: &[u8]) -> bool {
    String::from_utf8_lossy(body).contains("NoSuchBucket")
}

fn is_s3_no_such_key(body: &[u8]) -> bool {
    String::from_utf8_lossy(body).contains("NoSuchKey")
}

/// Compute AWS Signature Version 4 `Authorization`, `x-amz-date`, and `x-amz-content-sha256` headers.
pub fn sign_s3_sigv4(
    cfg: &S3Config,
    method: &str,
    canonical_uri: &str,
    payload: &[u8],
    amz_date: &str,
) -> (String, String) {
    sign_s3_sigv4_with_headers(cfg, method, canonical_uri, payload, amz_date, &[])
}

/// Compute AWS Signature Version 4 `Authorization` and `x-amz-content-sha256` headers, including
/// any optional extra canonical headers (sorted alphabetically by lowercase header name, e.g.
/// `If-Match`, `If-None-Match`).
///
/// `amz_date` must be an ASCII ISO-8601 basic timestamp (`YYYYMMDDTHHMMSSZ`).
pub fn sign_s3_sigv4_with_headers(
    cfg: &S3Config,
    method: &str,
    canonical_uri: &str,
    payload: &[u8],
    amz_date: &str,
    extra_headers: &[(&str, &str)],
) -> (String, String) {
    let amz_date = amz_date.trim();
    assert!(
        amz_date.is_ascii() && amz_date.len() >= 8,
        "amz_date must be an ASCII YYYYMMDDTHHMMSSZ timestamp"
    );
    let date_stamp = &amz_date[..8];
    let payload_hash = sha256_hex(payload);

    let mut canonical_map: BTreeMap<String, Vec<String>> = BTreeMap::new();
    canonical_map.insert(
        "host".to_string(),
        vec![canonicalize_sigv4_header_value(&cfg.endpoint_host)],
    );
    canonical_map.insert(
        "x-amz-content-sha256".to_string(),
        vec![payload_hash.clone()],
    );
    canonical_map.insert("x-amz-date".to_string(), vec![amz_date.to_string()]);
    for &(name, value) in extra_headers {
        let lower = name.trim().to_ascii_lowercase();
        if lower.is_empty()
            || matches!(
                lower.as_str(),
                "host" | "x-amz-content-sha256" | "x-amz-date"
            )
        {
            continue;
        }
        canonical_map
            .entry(lower)
            .or_default()
            .push(canonicalize_sigv4_header_value(value));
    }

    let mut canonical_headers = String::new();
    let mut signed_header_names = Vec::with_capacity(canonical_map.len());
    for (name, values) in &canonical_map {
        canonical_headers.push_str(name);
        canonical_headers.push(':');
        canonical_headers.push_str(&values.join(","));
        canonical_headers.push('\n');
        signed_header_names.push(name.as_str());
    }
    let signed_headers = signed_header_names.join(";");
    let canonical_request = format!(
        "{method}\n{canonical_uri}\n\n{canonical_headers}\n{signed_headers}\n{payload_hash}"
    );
    let canonical_request_hash = sha256_hex(canonical_request.as_bytes());

    let credential_scope = format!("{date_stamp}/{}/s3/aws4_request", cfg.region);
    let string_to_sign =
        format!("AWS4-HMAC-SHA256\n{amz_date}\n{credential_scope}\n{canonical_request_hash}");

    let k_date = hmac_sha256(
        format!("AWS4{}", cfg.secret_access_key).as_bytes(),
        date_stamp.as_bytes(),
    );
    let k_region = hmac_sha256(&k_date, cfg.region.as_bytes());
    let k_service = hmac_sha256(&k_region, b"s3");
    let k_signing = hmac_sha256(&k_service, b"aws4_request");
    let sig_bytes = hmac_sha256(&k_signing, string_to_sign.as_bytes());
    let signature = hex_lower(&sig_bytes);

    let auth = format!(
        "AWS4-HMAC-SHA256 Credential={}/{}, SignedHeaders={}, Signature={}",
        cfg.access_key_id, credential_scope, signed_headers, signature
    );
    (auth, payload_hash)
}

/// Real HTTP/1.1 S3-compatible `ObjectStore` with AWS SigV4 request signing (MinIO, S3, R2, Tigris).
pub struct S3HttpObjectStore {
    cfg: S3Config,
}

impl S3HttpObjectStore {
    pub fn new(cfg: S3Config) -> Self {
        Self { cfg }
    }

    fn canonical_uri(&self, key: &str) -> String {
        let path = format!("/{}/{}", self.cfg.bucket, key.trim_start_matches('/'));
        // Branch names can have any characters. S3 signs the encoded form, except for slashes.
        let mut uri = String::with_capacity(path.len());
        for b in path.bytes() {
            match b {
                b'A'..=b'Z' | b'a'..=b'z' | b'0'..=b'9' | b'-' | b'.' | b'_' | b'~' | b'/' => {
                    uri.push(b as char);
                }
                _ => uri.push_str(&format!("%{b:02X}")),
            }
        }
        uri
    }

    fn execute_with_headers(
        &self,
        method: &str,
        key: &str,
        body: &[u8],
        extra_headers: &[(&str, &str)],
    ) -> TierResult<crate::http::Response> {
        let uri = self.canonical_uri(key);
        let amz_date = chrono::Utc::now().format("%Y%m%dT%H%M%SZ").to_string();
        let mut normalized_extra = Vec::with_capacity(extra_headers.len());
        for &(name, value) in extra_headers {
            let trimmed_name = name.trim();
            let lower = trimmed_name.to_ascii_lowercase();
            if trimmed_name.is_empty()
                || trimmed_name
                    .bytes()
                    .any(|b| b == b':' || b.is_ascii_whitespace() || b.is_ascii_control())
                || matches!(
                    lower.as_str(),
                    "host"
                        | "content-length"
                        | "connection"
                        | "authorization"
                        | "x-amz-date"
                        | "x-amz-content-sha256"
                )
            {
                return Err(std::io::Error::new(
                    std::io::ErrorKind::InvalidInput,
                    format!("invalid or reserved HTTP header name '{trimmed_name}'"),
                )
                .into());
            }
            let validated_value = validate_header_value(trimmed_name, value)?;
            normalized_extra.push((
                trimmed_name,
                canonicalize_sigv4_header_value(validated_value),
            ));
        }
        let extra_refs: Vec<(&str, &str)> = normalized_extra
            .iter()
            .map(|(k, v)| (*k, v.as_str()))
            .collect();
        let (auth, payload_hash) =
            sign_s3_sigv4_with_headers(&self.cfg, method, &uri, body, &amz_date, &extra_refs);

        let mut headers = Vec::with_capacity(3 + extra_refs.len());
        headers.push(("x-amz-content-sha256", payload_hash.as_str()));
        headers.push(("x-amz-date", amz_date.as_str()));
        headers.extend(extra_refs);
        headers.push(("Authorization", auth.as_str()));

        let resp = crate::http::send_response(&crate::http::Request {
            authority: &self.cfg.endpoint_host,
            tls: self.cfg.use_tls,
            method,
            target: &uri,
            headers: &headers,
            body,
            timeout: self.cfg.timeout,
            max_response: u64::MAX - 1,
        })?;
        Ok(resp)
    }

    fn execute(&self, method: &str, key: &str, body: &[u8]) -> TierResult<(u16, Vec<u8>)> {
        let resp = self.execute_with_headers(method, key, body, &[])?;
        Ok((resp.status, resp.body))
    }
}

impl ObjectStore for S3HttpObjectStore {
    fn put_object(&self, key: &str, bytes: &[u8]) -> TierResult<()> {
        let (status, body) = self.execute("PUT", key, bytes)?;
        if (200..300).contains(&status) {
            Ok(())
        } else {
            Err(TierError::Http {
                status,
                body: String::from_utf8_lossy(&body).into_owned(),
            })
        }
    }

    fn get_object(&self, key: &str) -> TierResult<Vec<u8>> {
        let (status, body) = self.execute("GET", key, &[])?;
        if (200..300).contains(&status) {
            Ok(body)
        } else {
            Err(TierError::Http {
                status,
                body: String::from_utf8_lossy(&body).into_owned(),
            })
        }
    }

    fn exists(&self, key: &str) -> TierResult<bool> {
        match self.execute("HEAD", key, &[])? {
            (200..300, _) => Ok(true),
            // 403 also stands for a missing object, if we may not list the bucket.
            (403 | 404, _) => Ok(false),
            (status, _) => Err(TierError::Http {
                status,
                body: String::new(),
            }),
        }
    }

    fn get_object_with_etag(&self, key: &str) -> TierResult<Option<(Vec<u8>, String)>> {
        with_retries(|| {
            let resp = self.execute_with_headers("GET", key, &[], &[])?;
            match resp.status {
                200..300 => {
                    let etag = resp.etag.ok_or_else(|| {
                        std::io::Error::new(
                            std::io::ErrorKind::InvalidData,
                            "S3 GET response missing ETag header",
                        )
                    })?;
                    Ok(Some((resp.body, etag)))
                }
                // Treat missing key as None, but surface 404 NoSuchBucket as an error.
                404 if !is_s3_no_such_bucket(&resp.body) => Ok(None),
                status => Err(TierError::Http {
                    status,
                    body: String::from_utf8_lossy(&resp.body).into_owned(),
                }),
            }
        })
    }

    fn put_object_if_none_match(&self, key: &str, data: &[u8]) -> TierResult<CasPutOutcome> {
        with_retries(|| {
            let resp = self.execute_with_headers("PUT", key, data, &[("If-None-Match", "*")])?;
            match resp.status {
                200..300 => {
                    let etag = resp.etag.ok_or_else(|| {
                        std::io::Error::new(
                            std::io::ErrorKind::InvalidData,
                            "S3 conditional PUT response missing ETag header",
                        )
                    })?;
                    Ok(CasPutOutcome::Written { etag })
                }
                // Never retry 412/409 precondition failures as transient errors.
                409 | 412 => Ok(CasPutOutcome::PreconditionFailed),
                // AWS S3 returns 404 NoSuchKey when If-Match targets a missing/deleted object.
                404 if is_s3_no_such_key(&resp.body) && !is_s3_no_such_bucket(&resp.body) => {
                    Ok(CasPutOutcome::PreconditionFailed)
                }
                status => Err(TierError::Http {
                    status,
                    body: String::from_utf8_lossy(&resp.body).into_owned(),
                }),
            }
        })
    }

    fn put_object_if_match(
        &self,
        key: &str,
        data: &[u8],
        expected_etag: &str,
    ) -> TierResult<CasPutOutcome> {
        let expected_etag = validate_header_value("If-Match", expected_etag)?;
        with_retries(|| {
            let resp =
                self.execute_with_headers("PUT", key, data, &[("If-Match", expected_etag)])?;
            match resp.status {
                200..300 => {
                    let etag = resp.etag.ok_or_else(|| {
                        std::io::Error::new(
                            std::io::ErrorKind::InvalidData,
                            "S3 conditional PUT response missing ETag header",
                        )
                    })?;
                    Ok(CasPutOutcome::Written { etag })
                }
                // Never retry 412/409 precondition failures as transient errors.
                409 | 412 => Ok(CasPutOutcome::PreconditionFailed),
                // AWS S3 returns 404 NoSuchKey when If-Match targets a missing/deleted object.
                404 if is_s3_no_such_key(&resp.body) && !is_s3_no_such_bucket(&resp.body) => {
                    Ok(CasPutOutcome::PreconditionFailed)
                }
                status => Err(TierError::Http {
                    status,
                    body: String::from_utf8_lossy(&resp.body).into_owned(),
                }),
            }
        })
    }
}

// ============================================================================
// 1b. In-Memory ObjectStore with Atomic Monotonic-ETag CAS
// ============================================================================

#[derive(Debug)]
struct InMemoryObject {
    bytes: Vec<u8>,
    etag: String,
}

#[derive(Debug, Default)]
struct InMemoryState {
    next_version: u64,
    objects: HashMap<String, InMemoryObject>,
}

impl InMemoryState {
    fn next_etag(&mut self, data: &[u8]) -> String {
        self.next_version += 1;
        format!("\"mem-{}-{}\"", self.next_version, &sha256_hex(data)[..16])
    }
}

/// Thread-safe in-memory [`ObjectStore`] with linearizable monotonic-version `ETag` CAS.
#[derive(Debug, Default)]
pub struct InMemoryObjectStore {
    state: Mutex<InMemoryState>,
}

impl InMemoryObjectStore {
    pub fn new() -> Self {
        Self::default()
    }
}

impl ObjectStore for InMemoryObjectStore {
    fn put_object(&self, key: &str, bytes: &[u8]) -> TierResult<()> {
        let mut state = self.state.lock().unwrap_or_else(PoisonError::into_inner);
        let etag = state.next_etag(bytes);
        state.objects.insert(
            key.to_string(),
            InMemoryObject {
                bytes: bytes.to_vec(),
                etag,
            },
        );
        Ok(())
    }

    fn get_object(&self, key: &str) -> TierResult<Vec<u8>> {
        let state = self.state.lock().unwrap_or_else(PoisonError::into_inner);
        state
            .objects
            .get(key)
            .map(|o| o.bytes.clone())
            .ok_or_else(|| TierError::Http {
                status: 404,
                body: "NoSuchKey".into(),
            })
    }

    fn exists(&self, key: &str) -> TierResult<bool> {
        let state = self.state.lock().unwrap_or_else(PoisonError::into_inner);
        Ok(state.objects.contains_key(key))
    }

    fn get_object_with_etag(&self, key: &str) -> TierResult<Option<(Vec<u8>, String)>> {
        let state = self.state.lock().unwrap_or_else(PoisonError::into_inner);
        Ok(state
            .objects
            .get(key)
            .map(|o| (o.bytes.clone(), o.etag.clone())))
    }

    fn put_object_if_none_match(&self, key: &str, data: &[u8]) -> TierResult<CasPutOutcome> {
        let mut state = self.state.lock().unwrap_or_else(PoisonError::into_inner);
        if state.objects.contains_key(key) {
            return Ok(CasPutOutcome::PreconditionFailed);
        }
        let etag = state.next_etag(data);
        state.objects.insert(
            key.to_string(),
            InMemoryObject {
                bytes: data.to_vec(),
                etag: etag.clone(),
            },
        );
        Ok(CasPutOutcome::Written { etag })
    }

    fn put_object_if_match(
        &self,
        key: &str,
        data: &[u8],
        expected_etag: &str,
    ) -> TierResult<CasPutOutcome> {
        let expected_etag = validate_header_value("If-Match", expected_etag)?;
        let mut state = self.state.lock().unwrap_or_else(PoisonError::into_inner);
        let matches = state
            .objects
            .get(key)
            .is_some_and(|existing| existing.etag == expected_etag);
        if !matches {
            return Ok(CasPutOutcome::PreconditionFailed);
        }
        let etag = state.next_etag(data);
        state.objects.insert(
            key.to_string(),
            InMemoryObject {
                bytes: data.to_vec(),
                etag: etag.clone(),
            },
        );
        Ok(CasPutOutcome::Written { etag })
    }
}

// ============================================================================
// 2. Local Filesystem ObjectStore (S3-layout)
// ============================================================================

/// Process-wide per-bucket-root mutex so separate `LocalObjectStore` instances pointing at the
/// same directory serialize CAS and write operations cleanly within a process.
fn local_store_lock(root: &Path) -> Arc<Mutex<()>> {
    static LOCKS: Mutex<BTreeMap<PathBuf, Weak<Mutex<()>>>> = Mutex::new(BTreeMap::new());
    let mut locks = LOCKS.lock().unwrap_or_else(PoisonError::into_inner);
    if let Some(lock) = locks.get(root).and_then(Weak::upgrade) {
        return lock;
    }
    locks.retain(|_, lock| lock.strong_count() > 0);
    let lock = Arc::new(Mutex::new(()));
    locks.insert(root.to_path_buf(), Arc::downgrade(&lock));
    lock
}

struct LocalCasGuard<'a> {
    _file: Option<File>,
    _mutex: std::sync::MutexGuard<'a, ()>,
}

/// Filesystem-backed S3-layout object store (used for local cloud backups & cold-recovery tests).
pub struct LocalObjectStore {
    root: PathBuf,
    cas_lock: Arc<Mutex<()>>,
}

impl LocalObjectStore {
    pub fn new(root: impl AsRef<Path>) -> TierResult<Self> {
        fs::create_dir_all(root.as_ref())?;
        let canonical = fs::canonicalize(root.as_ref()).unwrap_or_else(|_| root.as_ref().into());
        let cas_lock = local_store_lock(&canonical);
        Ok(Self {
            root: canonical,
            cas_lock,
        })
    }

    fn lock_cas(&self) -> TierResult<LocalCasGuard<'_>> {
        let mutex = self.cas_lock.lock().unwrap_or_else(PoisonError::into_inner);
        let lock_path = self.root.join(".kvist-cas.lock");
        let file = OpenOptions::new()
            .create(true)
            .read(true)
            .write(true)
            .truncate(false)
            .open(&lock_path)?;
        let locked_file = match file.lock() {
            Ok(()) => Some(file),
            Err(e) if e.kind() == std::io::ErrorKind::Unsupported => None,
            Err(e) => return Err(e.into()),
        };
        Ok(LocalCasGuard {
            _file: locked_file,
            _mutex: mutex,
        })
    }

    fn etag_for(bytes: &[u8]) -> String {
        format!("\"{}\"", sha256_hex(bytes))
    }

    fn path_for(&self, key: &str) -> TierResult<PathBuf> {
        let inside = |c| matches!(c, std::path::Component::Normal(_));
        if key.is_empty() || !Path::new(key).components().all(inside) {
            let msg = format!("invalid object key '{key}'");
            return Err(std::io::Error::new(std::io::ErrorKind::InvalidInput, msg).into());
        }
        Ok(self.root.join(key))
    }
}

fn sync_parent_dir(path: &Path) -> std::io::Result<()> {
    #[cfg(unix)]
    if let Some(parent) = path.parent()
        && !parent.as_os_str().is_empty()
    {
        File::open(parent)?.sync_all()?;
    }
    #[cfg(not(unix))]
    let _ = path;
    Ok(())
}

/// Does a WAL have records that may not be in the data file yet? The file itself stays around.
fn wal_has_records(path: &Path) -> TierResult<bool> {
    if !path.exists() {
        return Ok(false);
    }
    Ok(!Wal::is_blank(&OsFileIo::open_read_only(path)?)?)
}

fn create_private_file(path: &Path) -> std::io::Result<File> {
    let mut opts = OpenOptions::new();
    opts.create(true).read(true).write(true).truncate(true);
    #[cfg(unix)]
    std::os::unix::fs::OpenOptionsExt::mode(&mut opts, 0o600);
    opts.open(path)
}

fn unique_tmp_path(target: &Path, tag: &str) -> PathBuf {
    static SEQ: AtomicU64 = AtomicU64::new(1);
    let seq = SEQ.fetch_add(1, Ordering::Relaxed);
    let pid = std::process::id();
    let name = target
        .file_name()
        .map(|n| n.to_string_lossy().into_owned())
        .unwrap_or_else(|| "file".into());
    target.with_file_name(format!("{name}.{tag}.{pid}.{seq}.tmp"))
}

/// Remove what an interrupted recovery or sync has left in `dir`: up to a full copy of the database
/// each time. Requires the [`DirLock`], so that nobody else is still at it.
pub(crate) fn remove_stale_tmp_files(dir: &Path) -> std::io::Result<()> {
    for entry in fs::read_dir(dir)? {
        let entry = entry?;
        let name = entry.file_name();
        let name = name.to_string_lossy();
        if name.starts_with("kvist.") && name.ends_with(".tmp") {
            fs::remove_file(entry.path())?;
        }
    }
    Ok(())
}

impl LocalObjectStore {
    /// Files get their names once all of them are on the disk, so after a crash a file with the
    /// name of an object is complete. Caller must hold [`Self::lock_cas`].
    fn put_files_locked(&self, objects: &[(&str, &[u8])]) -> TierResult<()> {
        let mut staged: Vec<(PathBuf, PathBuf)> = Vec::with_capacity(objects.len());
        let res = (|| {
            for (key, bytes) in objects {
                let path = self.path_for(key)?;
                if let Some(parent) = path.parent() {
                    fs::create_dir_all(parent)?;
                }
                let tmp = unique_tmp_path(&path, "put");
                let mut file = create_private_file(&tmp)?;
                staged.push((tmp, path));
                file.write_all(bytes)?;
            }
            sync_files(staged.iter().map(|(tmp, _)| tmp))?;
            let mut dirs = BTreeMap::new();
            for (tmp, path) in &staged {
                fs::rename(tmp, path)?;
                dirs.insert(path.parent(), path);
            }
            for path in dirs.values() {
                sync_parent_dir(path)?;
            }
            Ok(())
        })();
        if res.is_err() {
            for (tmp, _) in &staged {
                let _ = fs::remove_file(tmp);
            }
        }
        res
    }
}

/// Wait until the files are on the disk. Opens one at a time, as a process may not have many open.
fn sync_files<'a>(files: impl Iterator<Item = &'a PathBuf> + Clone) -> std::io::Result<()> {
    let open = |path: &PathBuf| OpenOptions::new().write(true).open(path);
    // On macOS, `sync_all` also empties the cache of the disk, which takes long. Once is enough,
    // after `fsync` has sent all files there.
    #[cfg(target_os = "macos")]
    let files = {
        use std::os::unix::io::AsRawFd;
        for path in files.clone() {
            let file = open(path)?;
            // SAFETY: The descriptor is open for as long as `file` is.
            if unsafe { libc::fsync(file.as_raw_fd()) } != 0 {
                return Err(std::io::Error::last_os_error());
            }
        }
        files.last().into_iter()
    };
    for path in files {
        open(path)?.sync_all()?;
    }
    Ok(())
}

impl ObjectStore for LocalObjectStore {
    fn put_object(&self, key: &str, bytes: &[u8]) -> TierResult<()> {
        let _guard = self.lock_cas()?;
        self.put_files_locked(&[(key, bytes)])
    }

    /// Waiting for the disk takes about as long for many files as for one, and a page is small.
    fn batch_size(&self) -> usize {
        256
    }

    fn put_objects(&self, objects: &[(String, Vec<u8>)]) -> TierResult<()> {
        let _guard = self.lock_cas()?;
        let files: Vec<(&str, &[u8])> = (objects.iter())
            .map(|(key, bytes)| (key.as_str(), bytes.as_slice()))
            .collect();
        self.put_files_locked(&files)
    }

    fn get_object(&self, key: &str) -> TierResult<Vec<u8>> {
        Ok(fs::read(self.path_for(key)?)?)
    }

    fn exists(&self, key: &str) -> TierResult<bool> {
        Ok(self.path_for(key)?.exists())
    }

    fn get_object_with_etag(&self, key: &str) -> TierResult<Option<(Vec<u8>, String)>> {
        let _guard = self.lock_cas()?;
        let path = self.path_for(key)?;
        match fs::read(&path) {
            Ok(bytes) => {
                let etag = Self::etag_for(&bytes);
                Ok(Some((bytes, etag)))
            }
            Err(e) if e.kind() == std::io::ErrorKind::NotFound => Ok(None),
            Err(e) => Err(e.into()),
        }
    }

    fn put_object_if_none_match(&self, key: &str, data: &[u8]) -> TierResult<CasPutOutcome> {
        let _guard = self.lock_cas()?;
        let path = self.path_for(key)?;
        if path.exists() {
            return Ok(CasPutOutcome::PreconditionFailed);
        }
        if let Some(parent) = path.parent() {
            fs::create_dir_all(parent)?;
        }
        let tmp = unique_tmp_path(&path, "cas-create");
        let stage_res = (|| -> std::io::Result<()> {
            let mut file = create_private_file(&tmp)?;
            file.write_all(data)?;
            file.sync_all()?;
            Ok(())
        })();
        if let Err(e) = stage_res {
            let _ = fs::remove_file(&tmp);
            return Err(e.into());
        }
        let link_res = fs::hard_link(&tmp, &path);
        let _ = fs::remove_file(&tmp);
        match link_res {
            Ok(()) => {
                sync_parent_dir(&path)?;
                Ok(CasPutOutcome::Written {
                    etag: Self::etag_for(data),
                })
            }
            Err(e) if e.kind() == std::io::ErrorKind::AlreadyExists => {
                Ok(CasPutOutcome::PreconditionFailed)
            }
            Err(e) => Err(e.into()),
        }
    }

    fn put_object_if_match(
        &self,
        key: &str,
        data: &[u8],
        expected_etag: &str,
    ) -> TierResult<CasPutOutcome> {
        let expected_etag = validate_header_value("If-Match", expected_etag)?;
        let _guard = self.lock_cas()?;
        let path = self.path_for(key)?;
        let current = match fs::read(&path) {
            Ok(bytes) => bytes,
            Err(e) if e.kind() == std::io::ErrorKind::NotFound => {
                return Ok(CasPutOutcome::PreconditionFailed);
            }
            Err(e) => return Err(e.into()),
        };
        if Self::etag_for(&current) != expected_etag {
            return Ok(CasPutOutcome::PreconditionFailed);
        }
        self.put_files_locked(&[(key, data)])?;
        Ok(CasPutOutcome::Written {
            etag: Self::etag_for(data),
        })
    }
}

// ============================================================================
// 3. Manifest, Incremental Push, Full Cold Recovery & Lazy Page-Faulting IO
// ============================================================================

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct TierManifest {
    pub db_id: String,
    pub generation: u64,
    pub total_pages: u64,
    pub pages: Vec<TieredPageEntry>,
}

impl TierManifest {
    fn parse(bytes: &[u8]) -> TierResult<Self> {
        let manifest: Self =
            serde_json::from_slice(bytes).map_err(|e| TierError::Manifest(e.to_string()))?;
        manifest.check()?;
        Ok(manifest)
    }

    /// Every page has to be there exactly once. A missing one would be restored as zeros.
    fn check(&self) -> TierResult<()> {
        let mut seen = vec![false; self.pages.len()];
        let complete = self.pages.len() as u64 == self.total_pages
            && self.pages.iter().all(|entry| {
                let seen = usize::try_from(entry.page_id)
                    .ok()
                    .and_then(|i| seen.get_mut(i));
                seen.is_some_and(|seen| !std::mem::replace(seen, true))
            });
        if complete {
            return Ok(());
        }
        Err(TierError::Manifest(format!(
            "the manifest of '{}' does not list each of its {} pages once",
            self.db_id, self.total_pages
        )))
    }
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct TieredPageEntry {
    pub page_id: PageId,
    pub sha256_hex: String,
    pub object_key: String,
}

#[derive(Debug, Clone)]
pub struct TierSyncReport {
    pub generation: u64,
    pub total_pages: u64,
    pub uploaded_pages: usize,
    pub skipped_immutable_pages: usize,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct RemoteBranchRef {
    pub db_id: String,
    pub branch: String,
    pub head_commit: u64,
    pub generation: u64,
    pub total_pages: u64,
    #[serde(default)]
    pub manifest_key: Option<String>,
}

/// Lets only one push of a database run at a time, from the checkpoint to the manifest. Otherwise
/// a slow one replaces the manifest of a later one, and with it the latest backup.
fn push_lock(db_id: &str) -> Arc<Mutex<()>> {
    static RUNNING: Mutex<BTreeMap<String, Weak<Mutex<()>>>> = Mutex::new(BTreeMap::new());
    let mut running = RUNNING.lock().unwrap_or_else(PoisonError::into_inner);
    if let Some(lock) = running.get(db_id).and_then(Weak::upgrade) {
        return lock;
    }
    running.retain(|_, lock| lock.strong_count() > 0);
    let lock = Arc::default();
    running.insert(db_id.to_string(), Arc::downgrade(&lock));
    lock
}

/// Requires the [`push_lock`], taken before the checkpoint. `cache` is where the pages come from,
/// if the store was opened lazily.
fn push_checkpoint_to_object_store(
    checkpoint: &CheckpointReader<'_>,
    db_id: &str,
    object_store: &dyn ObjectStore,
    cache: Option<&TieredStorageIo>,
) -> TierResult<(TierSyncReport, String)> {
    let (generation, total_pages) = (checkpoint.generation(), checkpoint.total_pages());

    let mut uploaded = 0usize;
    let mut skipped = 0usize;
    let mut entries = Vec::with_capacity(total_pages as usize);
    let mut seen_keys: HashSet<String> = HashSet::new();

    let batch_size = object_store.batch_size().max(1);
    let mut batch: Vec<(String, Vec<u8>)> = Vec::new();
    for pid in 0..total_pages {
        let buf = checkpoint.read_page_checked(pid)?;
        let hash = sha256_hex(&buf);
        let obj_key = format!("{db_id}/pages/{}.pg", &hash[..32]);
        if !seen_keys.contains(&obj_key) && !exists(object_store, &obj_key)? {
            batch.push((obj_key.clone(), buf.to_vec()));
            uploaded += 1;
            if batch.len() >= batch_size {
                with_retries(|| object_store.put_objects(&batch))?;
                batch.clear();
            }
        } else {
            skipped += 1;
        }
        seen_keys.insert(obj_key.clone());
        entries.push(TieredPageEntry {
            page_id: pid,
            sha256_hex: hash,
            object_key: obj_key,
        });
    }

    // The manifest refers to all of them, so they have to be there first.
    with_retries(|| object_store.put_objects(&batch))?;

    let manifest = TierManifest {
        db_id: db_id.to_string(),
        generation,
        total_pages,
        pages: entries,
    };
    let manifest_bytes =
        serde_json::to_vec_pretty(&manifest).map_err(|e| TierError::Manifest(e.to_string()))?;
    // Publish a content-addressed immutable manifest first so divergent writers producing the
    // same generation number can never overwrite each other's branch-ref manifest.
    let manifest_sha = sha256_hex(&manifest_bytes);
    let gen_manifest_key = format!("{db_id}/manifests/{manifest_sha}.json");
    if let Some(cache) = cache {
        cache.begin_push(generation, &manifest_sha)?;
    }
    if !exists(object_store, &gen_manifest_key)? {
        put(object_store, &gen_manifest_key, &manifest_bytes)?;
    }
    put(
        object_store,
        &format!("{db_id}/manifest.json"),
        &manifest_bytes,
    )?;

    Ok((
        TierSyncReport {
            generation,
            total_pages,
            uploaded_pages: uploaded,
            skipped_immutable_pages: skipped,
        },
        gen_manifest_key,
    ))
}

/// Checkpoint `store` and incrementally upload all immutable 4KB pages to `object_store`.
/// Pages already present by content hash are skipped (deduplicated!).
pub fn push_to_object_store(
    store: &KvistStore,
    db_id: &str,
    object_store: &dyn ObjectStore,
) -> TierResult<TierSyncReport> {
    let lock = push_lock(db_id);
    let _guard = lock.lock().unwrap_or_else(PoisonError::into_inner);
    let checkpoint = store.read_checkpoint()?;
    let (report, _) = push_checkpoint_to_object_store(&checkpoint, db_id, object_store, None)?;
    Ok(report)
}

/// Cold-recover a complete `KvistStore` eagerly from an `ObjectStore`, verifying every SHA-256!
///
/// Stages the entire restored database into a temporary file and validates it before replacing
/// any existing files in `target_dir`, so a failed or interrupted recovery never destroys an
/// existing database.
pub fn cold_recover_from_object_store(
    db_id: &str,
    object_store: &dyn ObjectStore,
    target_dir: &Path,
) -> TierResult<KvistStore> {
    let manifest = TierManifest::parse(&get(object_store, &format!("{db_id}/manifest.json"))?)?;

    fs::create_dir_all(target_dir)?;
    // Acquire the exclusive directory lock BEFORE staging/swapping files so an already-open
    // writer cannot keep mutating an unlinked inode during recovery.
    let dir_lock = DirLock::acquire(target_dir)?;
    remove_stale_tmp_files(target_dir)?;
    let data_path = target_dir.join("kvist.data");
    let wal_path = target_dir.join("kvist.wal");
    let staged_path = unique_tmp_path(&data_path, "recover");

    let stage_res: TierResult<()> = (|| {
        let mut file = create_private_file(&staged_path)?;
        file.set_len(manifest.total_pages * PAGE_SIZE as u64)?;

        for entry in &manifest.pages {
            let bytes = get_page(object_store, entry)?;
            file.seek(SeekFrom::Start(entry.page_id * PAGE_SIZE as u64))?;
            file.write_all(&bytes)?;
        }
        file.sync_all()?;
        drop(file);

        // Validate that the staged data file has a valid superblock and decodable DAG before
        // touching the existing database in `target_dir`.
        let staged_io = Arc::new(OsFileIo::open(&staged_path)?);
        let validated = KvistStore::open_with_io(
            staged_io,
            Arc::new(SimIo::new()),
            Arc::new(SystemClock),
            StoreConfig::default(),
        )?;
        drop(validated);
        Ok(())
    })();

    if let Err(e) = stage_res {
        let _ = fs::remove_file(&staged_path);
        return Err(e);
    }

    // If an existing database has uncheckpointed WAL records, checkpoint it first under our
    // held `DirLock` so parking/removing `kvist.wal` before replacing `kvist.data` can NEVER
    // lose committed records even if power is cut between the two renames!
    let has_wal_records = match wal_has_records(&wal_path) {
        Ok(found) => found,
        Err(e) => {
            let _ = fs::remove_file(&staged_path);
            return Err(e);
        }
    };
    // The target can be the cache of a lazily opened database. Its metadata lists the pages that
    // are not there yet, and only `TieredStorageIo` may write to it: a page that is missing in the
    // list gets fetched again, over the newer one.
    let meta_path = data_path.with_extension("meta");
    if data_path.exists() && has_wal_records && !meta_path.exists() {
        let existing_data: Arc<dyn StorageIo> = Arc::new(OsFileIo::open(&data_path)?);
        let existing_wal: Arc<dyn StorageIo> = Arc::new(OsFileIo::open(&wal_path)?);
        match KvistStore::open_with_io(
            existing_data,
            existing_wal,
            Arc::new(SystemClock),
            StoreConfig::default(),
        ) {
            Ok(existing_store) => {
                if let Err(e) = existing_store.checkpoint() {
                    let _ = fs::remove_file(&staged_path);
                    return Err(e.into());
                }
            }
            Err(
                kvist_store::StoreError::CorruptPage { .. }
                | kvist_store::StoreError::CorruptSuperblock { .. }
                | kvist_store::StoreError::Serialization(_),
            ) => {
                // Target database is already corrupt; proceed with cold disaster recovery.
            }
            Err(e) => {
                let _ = fs::remove_file(&staged_path);
                return Err(e.into());
            }
        }
    }

    // First of all, park the metadata. Without it, nobody opens what is left of a cache after a
    // crash, and takes it for the whole database.
    let meta_bak = target_dir.join("kvist.meta.recover_bak");
    let parked_meta = match fs::rename(&meta_path, &meta_bak) {
        Ok(()) => {
            if let Err(e) = sync_parent_dir(&data_path) {
                let _ = fs::remove_file(&staged_path);
                let _ = fs::rename(&meta_bak, &meta_path);
                return Err(e.into());
            }
            true
        }
        Err(e) if e.kind() == std::io::ErrorKind::NotFound => false,
        Err(e) => {
            let _ = fs::remove_file(&staged_path);
            return Err(e.into());
        }
    };
    let unpark_meta = || {
        if parked_meta {
            let _ = fs::rename(&meta_bak, &meta_path);
        }
    };

    // Park any existing WAL aside before swapping `kvist.data`:
    // - If `rename(staged_path, data_path)` fails, we restore the original WAL intact.
    // - If we crash after `rename`, `KvistStore::open` will never replay `kvist.wal.recover_bak`.
    let wal_bak = target_dir.join("kvist.wal.recover_bak");
    let parked_wal = match fs::rename(&wal_path, &wal_bak) {
        Ok(()) => {
            if let Err(e) = sync_parent_dir(&data_path) {
                let _ = fs::remove_file(&staged_path);
                let _ = fs::rename(&wal_bak, &wal_path);
                unpark_meta();
                return Err(e.into());
            }
            true
        }
        Err(e) if e.kind() == std::io::ErrorKind::NotFound => false,
        Err(e) => {
            let _ = fs::remove_file(&staged_path);
            unpark_meta();
            return Err(e.into());
        }
    };

    if let Err(e) = fs::rename(&staged_path, &data_path) {
        let _ = fs::remove_file(&staged_path);
        if parked_wal {
            let _ = fs::rename(&wal_bak, &wal_path);
        }
        unpark_meta();
        let _ = sync_parent_dir(&data_path);
        return Err(e.into());
    }
    sync_parent_dir(&data_path)?;
    let _ = fs::remove_file(&meta_bak);
    if parked_wal {
        let _ = fs::remove_file(&wal_bak);
        let _ = sync_parent_dir(&data_path);
    }

    let data_io: Arc<dyn StorageIo> = Arc::new(OsFileIo::open(&data_path)?);
    let wal_io: Arc<dyn StorageIo> = Arc::new(OsFileIo::open(&wal_path)?);
    sync_parent_dir(&data_path)?;
    let store = KvistStore::open_with_io_and_lock(
        data_io,
        wal_io,
        Arc::new(SystemClock),
        StoreConfig::default(),
        dir_lock,
    )?;
    Ok(store)
}

#[derive(Debug, Clone, Serialize, Deserialize)]
struct TieredLocalMeta {
    db_id: String,
    generation: u64,
    #[serde(default)]
    manifest_sha256: String,
    logical_len: u64,
    materialized: Vec<PageId>,
    #[serde(default)]
    local_dirty: bool,
    /// Generation and SHA-256 of the manifests of pushes that did not finish. They may have been
    /// published nevertheless, and the cache then belongs to them.
    #[serde(default)]
    unfinished_pushes: Vec<(u64, String)>,
}

const PAGE_LOCK_STRIPES: usize = 64;
const MAX_UNFINISHED_PUSHES: usize = 1000;

/// Bottomless lazy on-demand 4KB page-faulting `StorageIo`!
///
/// Cold-boots a database with **0 local data pages** downloaded. On any read of an uncached
/// 4KB page, fetches that single immutable page from `ObjectStore`, verifies its SHA-256 hash,
/// caches it to the local NVMe file, and serves all subsequent reads from local NVMe!
pub struct TieredStorageIo {
    local: Arc<dyn StorageIo>,
    /// The first failed sync of `local`. The system reports it only once, but it may have lost pages
    /// of a checkpoint that runs at the same time as a push.
    failed_sync: Mutex<Option<String>>,
    meta_path: PathBuf,
    db_id: String,
    generation: AtomicU64,
    manifest_sha256: RwLock<String>,
    unfinished_pushes: Mutex<Vec<(u64, String)>>,
    remote: Arc<dyn ObjectStore>,
    manifest_map: HashMap<PageId, TieredPageEntry>,
    materialized: RwLock<HashSet<PageId>>,
    /// Striped per-page locks serializing remote page faults against concurrent local writes so
    /// a stale remote page can never overwrite a newer local write.
    page_locks: Box<[Mutex<()>; PAGE_LOCK_STRIPES]>,
    logical_len: AtomicU64,
    local_dirty: std::sync::atomic::AtomicBool,
    write_epoch: AtomicU64,
    /// Serializes `write_at`/`truncate` epoch updates with `sync()` and `mark_pushed()` metadata writes.
    meta_lock: Mutex<()>,
    local_hits: AtomicU64,
    remote_faults: AtomicU64,
}

#[derive(Debug, Clone, Copy)]
pub struct TieredIoStats {
    pub local_hits: u64,
    pub remote_faults: u64,
    pub materialized_pages: usize,
    pub total_remote_pages: usize,
}

impl TieredStorageIo {
    pub fn open_lazy(
        local_cache_file: &Path,
        remote: Arc<dyn ObjectStore>,
        manifest: TierManifest,
    ) -> TierResult<Self> {
        let manifest_sha = serde_json::to_vec_pretty(&manifest)
            .map(|b| sha256_hex(&b))
            .map_err(|e| TierError::Manifest(e.to_string()))?;
        Self::open_lazy_with_digest(local_cache_file, remote, manifest, manifest_sha)
    }

    fn open_lazy_with_digest(
        local_cache_file: &Path,
        remote: Arc<dyn ObjectStore>,
        manifest: TierManifest,
        manifest_sha256: String,
    ) -> TierResult<Self> {
        manifest.check()?;
        if let Some(parent) = local_cache_file.parent() {
            fs::create_dir_all(parent)?;
        }
        let meta_path = local_cache_file.with_extension("meta");
        let wal_path = local_cache_file.with_file_name("kvist.wal");
        let manifest_bytes = manifest.total_pages * PAGE_SIZE as u64;

        // Distinguish missing vs corrupt metadata, refuse to wipe an existing non-tiered DB
        // lacking `.meta`, and refuse to discard unpublished dirty local writes on mismatch.
        let existing_meta: Option<TieredLocalMeta> = match fs::read(&meta_path) {
            Ok(bytes) => {
                let parsed: TieredLocalMeta = serde_json::from_slice(&bytes).map_err(|e| {
                    TierError::Manifest(format!("corrupt tiered cache metadata: {e}"))
                })?;
                Some(parsed)
            }
            Err(e) if e.kind() == std::io::ErrorKind::NotFound => None,
            Err(e) => return Err(e.into()),
        };

        let has_wal_records = wal_has_records(&wal_path)?;
        let has_nonempty_data = fs::metadata(local_cache_file)
            .map(|m| m.len() > 0)
            .unwrap_or(false);

        let belongs = |meta: &TieredLocalMeta, generation: u64, sha: &str| {
            meta.db_id == manifest.db_id
                && generation == manifest.generation
                && !sha.is_empty()
                && sha.eq_ignore_ascii_case(&manifest_sha256)
        };
        let matching_meta = match existing_meta {
            Some(meta)
                if belongs(&meta, meta.generation, &meta.manifest_sha256)
                    || (meta.unfinished_pushes.iter())
                        .any(|(generation, sha)| belongs(&meta, *generation, sha)) =>
            {
                Some(meta)
            }
            Some(meta) => {
                if meta.local_dirty || has_wal_records {
                    return Err(TierError::Manifest(format!(
                        "tiered cache for '{}' gen {} has unpublished local writes; push or clear cache before opening '{}' gen {}",
                        meta.db_id, meta.generation, manifest.db_id, manifest.generation
                    )));
                }
                None
            }
            None => {
                if has_nonempty_data || has_wal_records {
                    return Err(TierError::Manifest(
                        "target cache directory contains existing database files without tiered cache metadata"
                            .into(),
                    ));
                }
                None
            }
        };

        let (initial_mat, logical_bytes, initial_dirty, unfinished_pushes) = if let Some(meta) =
            matching_meta
            && local_cache_file.exists()
        {
            let mat: HashSet<PageId> = meta.materialized.into_iter().collect();
            let len = meta.logical_len.max(manifest_bytes);
            (mat, len, meta.local_dirty, meta.unfinished_pushes)
        } else {
            // Write `.meta` FIRST (empty materialized set, clean) so a crash before/during
            // `kvist.data` creation can never leave a non-empty data file without `.meta`!
            let init_meta = TieredLocalMeta {
                db_id: manifest.db_id.clone(),
                generation: manifest.generation,
                manifest_sha256: manifest_sha256.clone(),
                logical_len: manifest_bytes,
                materialized: Vec::new(),
                local_dirty: false,
                unfinished_pushes: Vec::new(),
            };
            let meta_bytes =
                serde_json::to_vec(&init_meta).map_err(|e| TierError::Manifest(e.to_string()))?;
            let tmp = unique_tmp_path(&meta_path, "meta");
            let write_res = (|| -> std::io::Result<()> {
                let mut f = create_private_file(&tmp)?;
                f.write_all(&meta_bytes)?;
                f.sync_all()?;
                drop(f);
                fs::rename(&tmp, &meta_path)?;
                sync_parent_dir(&meta_path)?;
                Ok(())
            })();
            if write_res.is_err() {
                let _ = fs::remove_file(&tmp);
            }
            write_res?;

            match fs::remove_file(&wal_path) {
                Err(e) if e.kind() != std::io::ErrorKind::NotFound => return Err(e.into()),
                _ => {}
            }
            let mut opts = OpenOptions::new();
            opts.create(true).read(true).write(true).truncate(true);
            #[cfg(unix)]
            std::os::unix::fs::OpenOptionsExt::mode(&mut opts, 0o600);
            let f = opts.open(local_cache_file)?;
            f.set_len(manifest_bytes)?;
            f.sync_all()?;
            drop(f);
            sync_parent_dir(local_cache_file)?;
            (HashSet::new(), manifest_bytes, false, Vec::new())
        };

        let local = Arc::new(OsFileIo::open(local_cache_file)?);
        let manifest_map: HashMap<PageId, TieredPageEntry> =
            manifest.pages.into_iter().map(|e| (e.page_id, e)).collect();

        let page_locks: Box<[Mutex<()>; PAGE_LOCK_STRIPES]> =
            Box::new(std::array::from_fn(|_| Mutex::new(())));

        let io = Self {
            local,
            failed_sync: Mutex::default(),
            meta_path,
            db_id: manifest.db_id,
            generation: AtomicU64::new(manifest.generation),
            manifest_sha256: RwLock::new(manifest_sha256),
            unfinished_pushes: Mutex::new(unfinished_pushes),
            remote,
            manifest_map,
            materialized: RwLock::new(initial_mat),
            page_locks,
            logical_len: AtomicU64::new(logical_bytes),
            local_dirty: std::sync::atomic::AtomicBool::new(initial_dirty),
            write_epoch: AtomicU64::new(0),
            meta_lock: Mutex::new(()),
            local_hits: AtomicU64::new(0),
            remote_faults: AtomicU64::new(0),
        };
        Ok(io)
    }

    /// Has the data file changed since the last push? Commits can also still be in the WAL.
    fn has_unpushed_pages(&self) -> bool {
        self.local_dirty.load(Ordering::Acquire)
    }

    /// Monotonic counter incremented on every local write/truncate, used with [`Self::mark_pushed`].
    pub fn write_epoch(&self) -> u64 {
        self.write_epoch.load(Ordering::Acquire)
    }

    /// Call this before the manifest of a push is published. The push has read the whole checkpoint,
    /// so all of its pages are in the cache.
    fn begin_push(&self, generation: u64, manifest_sha256: &str) -> kvist_store::Result<()> {
        {
            let push = (generation, manifest_sha256.to_string());
            let mut pushes = self.unfinished_pushes.lock().unwrap();
            if !pushes.contains(&push) {
                let forget = (pushes.len() + 1).saturating_sub(MAX_UNFINISHED_PUSHES);
                pushes.drain(..forget);
                pushes.push(push);
            }
        }
        self.sync()
    }

    /// Record that a checkpoint was pushed to remote object storage, advancing the local cache's
    /// tracked generation/manifest digest and clearing `local_dirty` if no newer local writes landed.
    pub fn mark_pushed(
        &self,
        new_generation: u64,
        new_manifest_sha256: &str,
        before_epoch: u64,
    ) -> TierResult<()> {
        let _guard = self.meta_lock.lock().unwrap();
        let materialized: Vec<PageId> = self.materialized.read().unwrap().iter().copied().collect();
        let logical_len = self.logical_len.load(Ordering::Acquire);
        self.sync_local()
            .map_err(|e| TierError::Io(std::io::Error::other(e.to_string())))?;
        self.generation.store(new_generation, Ordering::Release);
        *self.manifest_sha256.write().unwrap() = new_manifest_sha256.to_string();
        self.unfinished_pushes.lock().unwrap().clear();
        if self.write_epoch.load(Ordering::Acquire) == before_epoch {
            self.local_dirty.store(false, Ordering::Release);
        }
        let dirty = self.local_dirty.load(Ordering::Acquire);
        self.persist_meta_snapshot(materialized, logical_len, dirty)
            .map_err(|e| TierError::Io(std::io::Error::other(e.to_string())))
    }

    /// Fails forever after the first failure. Opening the database again recovers from the WAL.
    fn sync_local(&self) -> kvist_store::Result<()> {
        let mut failed = self.failed_sync.lock().unwrap();
        if let Some(e) = &*failed {
            return Err(std::io::Error::other(e.clone()).into());
        }
        self.local
            .sync()
            .inspect_err(|e| *failed = Some(e.to_string()))
    }

    fn persist_meta_snapshot(
        &self,
        materialized: Vec<PageId>,
        logical_len: u64,
        local_dirty: bool,
    ) -> kvist_store::Result<()> {
        let meta = TieredLocalMeta {
            db_id: self.db_id.clone(),
            generation: self.generation.load(Ordering::Acquire),
            manifest_sha256: self.manifest_sha256.read().unwrap().clone(),
            logical_len,
            materialized,
            local_dirty,
            unfinished_pushes: self.unfinished_pushes.lock().unwrap().clone(),
        };
        let bytes = serde_json::to_vec(&meta)
            .map_err(|e| kvist_store::StoreError::Serialization(e.to_string()))?;
        let tmp = unique_tmp_path(&self.meta_path, "meta");
        let write_res = (|| -> std::io::Result<()> {
            let mut f = create_private_file(&tmp)?;
            f.write_all(&bytes)?;
            f.sync_all()?;
            drop(f);
            fs::rename(&tmp, &self.meta_path)?;
            sync_parent_dir(&self.meta_path)?;
            Ok(())
        })();
        if write_res.is_err() {
            let _ = fs::remove_file(&tmp);
        }
        write_res?;
        Ok(())
    }

    pub fn stats(&self) -> TieredIoStats {
        TieredIoStats {
            local_hits: self.local_hits.load(Ordering::Relaxed),
            remote_faults: self.remote_faults.load(Ordering::Relaxed),
            materialized_pages: self.materialized.read().unwrap().len(),
            total_remote_pages: self.manifest_map.len(),
        }
    }

    fn ensure_page_local(&self, pid: PageId) -> kvist_store::Result<()> {
        if self.materialized.read().unwrap().contains(&pid) {
            self.local_hits.fetch_add(1, Ordering::Relaxed);
            return Ok(());
        }
        if let Some(entry) = self.manifest_map.get(&pid) {
            let bytes = get_page(&*self.remote, entry).map_err(|e| match e {
                TierError::ChecksumMismatch { .. } => kvist_store::StoreError::CorruptPage {
                    page_id: pid,
                    reason: "remote page failed SHA-256 verification".into(),
                },
                TierError::Io(e) => e.into(),
                e => std::io::Error::other(format!("cannot fetch page {pid}: {e}")).into(),
            })?;
            let _stripe = self.page_locks[(pid as usize) & (PAGE_LOCK_STRIPES - 1)]
                .lock()
                .unwrap();
            // Re-check under the page stripe lock: a concurrent `write_at` or peer faulter may
            // have already written newer data to this page while the remote GET was in flight.
            if self.materialized.read().unwrap().contains(&pid) {
                self.local_hits.fetch_add(1, Ordering::Relaxed);
                return Ok(());
            }
            self.local.write_at(pid * PAGE_SIZE as u64, &bytes)?;
            self.materialized.write().unwrap().insert(pid);
            self.remote_faults.fetch_add(1, Ordering::Relaxed);
        }
        Ok(())
    }
}

impl StorageIo for TieredStorageIo {
    fn read_at(&self, offset: u64, buf: &mut [u8]) -> kvist_store::Result<usize> {
        if buf.is_empty() {
            return Ok(0);
        }
        let first_page = offset / PAGE_SIZE as u64;
        let last_page = (offset + buf.len() as u64 - 1) / PAGE_SIZE as u64;
        for pid in first_page..=last_page {
            self.ensure_page_local(pid)?;
        }
        self.local.read_at(offset, buf)
    }

    fn write_at(&self, offset: u64, buf: &[u8]) -> kvist_store::Result<()> {
        if buf.is_empty() {
            return Ok(());
        }
        let first_page = offset / PAGE_SIZE as u64;
        let last_page = (offset + buf.len() as u64 - 1) / PAGE_SIZE as u64;
        let mut stripes: Vec<usize> = (first_page..=last_page)
            .map(|pid| (pid as usize) & (PAGE_LOCK_STRIPES - 1))
            .collect();
        stripes.sort_unstable();
        stripes.dedup();
        let _guards: Vec<_> = stripes
            .into_iter()
            .map(|s| self.page_locks[s].lock().unwrap())
            .collect();

        // Opening a store writes its superblock again. That is not a change, and a cache that was
        // only read has to stay clean: otherwise it could never move on to a newer manifest.
        if !self.local_dirty.load(Ordering::Acquire) {
            let is_local = {
                let mat = self.materialized.read().unwrap();
                (first_page..=last_page).all(|pid| mat.contains(&pid))
            };
            let mut old = vec![0; buf.len()];
            if is_local && self.local.read_at(offset, &mut old)? == buf.len() && old == buf {
                return self.local.write_at(offset, buf);
            }
        }

        self.local.write_at(offset, buf)?;
        {
            let mut mat = self.materialized.write().unwrap();
            for pid in first_page..=last_page {
                mat.insert(pid);
            }
        }
        let end = offset + buf.len() as u64;
        self.logical_len.fetch_max(end, Ordering::Release);
        {
            let _mg = self.meta_lock.lock().unwrap();
            self.write_epoch.fetch_add(1, Ordering::AcqRel);
            self.local_dirty.store(true, Ordering::Release);
        }
        Ok(())
    }

    fn sync(&self) -> kvist_store::Result<()> {
        let _mg = self.meta_lock.lock().unwrap();
        // Snapshot the materialized set BEFORE syncing the file so pages faulted concurrently
        // during `local.sync()` are never recorded in `.meta` before their bytes are durable.
        let materialized: Vec<PageId> = self.materialized.read().unwrap().iter().copied().collect();
        let logical_len = self.logical_len.load(Ordering::Acquire);
        let local_dirty = self.local_dirty.load(Ordering::Acquire);
        self.sync_local()?;
        self.persist_meta_snapshot(materialized, logical_len, local_dirty)
    }

    fn len(&self) -> kvist_store::Result<u64> {
        Ok(self.logical_len.load(Ordering::Acquire))
    }

    fn can_read_ahead(&self) -> bool {
        self.local.can_read_ahead()
    }

    /// Only helps with pages that are local already.
    fn will_read(&self, offset: u64, len: u64) {
        self.local.will_read(offset, len);
    }

    fn truncate(&self, len: u64) -> kvist_store::Result<()> {
        self.local.truncate(len)?;
        self.logical_len.store(len, Ordering::Release);
        {
            let _mg = self.meta_lock.lock().unwrap();
            self.write_epoch.fetch_add(1, Ordering::AcqRel);
            self.local_dirty.store(true, Ordering::Release);
        }
        Ok(())
    }
}

fn open_lazy_from_manifest(
    manifest_key: &str,
    object_store: Arc<dyn ObjectStore>,
    cache_dir: &Path,
) -> TierResult<(KvistStore, Arc<TieredStorageIo>)> {
    let manifest_bytes = get(&*object_store, manifest_key)?;
    let manifest_sha = sha256_hex(&manifest_bytes);
    // Verify integrity when pulling a content-addressed manifest (`.../manifests/<64-hex>.json`).
    if let Some(stem) = manifest_key
        .rsplit('/')
        .next()
        .and_then(|name| name.strip_suffix(".json"))
        && stem.len() == 64
        && stem.bytes().all(|b| b.is_ascii_hexdigit())
        && !manifest_sha.eq_ignore_ascii_case(stem)
    {
        return Err(TierError::Manifest(format!(
            "manifest '{manifest_key}' failed SHA-256 verification"
        )));
    }
    let manifest = TierManifest::parse(&manifest_bytes)?;

    fs::create_dir_all(cache_dir)?;
    let dir_lock = DirLock::acquire(cache_dir)?;
    remove_stale_tmp_files(cache_dir)?;
    let data_io = Arc::new(TieredStorageIo::open_lazy_with_digest(
        &cache_dir.join("kvist.data"),
        object_store,
        manifest,
        manifest_sha,
    )?);
    let wal_io = Arc::new(OsFileIo::open(cache_dir.join("kvist.wal"))?);
    let store = KvistStore::open_with_io_and_lock(
        data_io.clone(),
        wal_io,
        Arc::new(SystemClock),
        StoreConfig::default(),
        dir_lock,
    )?;
    Ok((store, data_io))
}

/// Open a `KvistStore` instantaneously from an `ObjectStore` with **0 eager page downloads**!
/// Only the tiny JSON manifest is fetched upfront; individual 4KB pages fault on demand!
pub fn open_lazy_from_object_store(
    db_id: &str,
    object_store: Arc<dyn ObjectStore>,
    cache_dir: &Path,
) -> TierResult<(KvistStore, Arc<TieredStorageIo>)> {
    open_lazy_from_manifest(&format!("{db_id}/manifest.json"), object_store, cache_dir)
}

/// Push everything, and point the ref of `branch` to it. Requires the [`push_lock`].
fn push_checkpoint_of_branch(
    checkpoint: &CheckpointReader<'_>,
    db_id: &str,
    branch: &str,
    object_store: &dyn ObjectStore,
    cache: Option<&TieredStorageIo>,
) -> TierResult<(TierSyncReport, RemoteBranchRef)> {
    let head: CommitId = checkpoint.branch_head(branch)?;
    let (report, manifest_key) =
        push_checkpoint_to_object_store(checkpoint, db_id, object_store, cache)?;
    let bref = RemoteBranchRef {
        db_id: db_id.to_string(),
        branch: branch.to_string(),
        head_commit: head.0,
        generation: report.generation,
        total_pages: report.total_pages,
        manifest_key: Some(manifest_key),
    };
    let ref_bytes =
        serde_json::to_vec_pretty(&bref).map_err(|e| TierError::Manifest(e.to_string()))?;
    put(
        object_store,
        &format!("{db_id}/refs/branches/{branch}.json"),
        &ref_bytes,
    )?;
    Ok((report, bref))
}

/// `git push` for databases: incrementally uploads ONLY newly allocated immutable CoW pages
/// and publishes the branch ref (`<db_id>/refs/branches/<branch>.json`) to `object_store`!
pub fn push_branch_delta(
    store: &KvistStore,
    db_id: &str,
    branch: &str,
    object_store: &dyn ObjectStore,
) -> TierResult<(TierSyncReport, RemoteBranchRef)> {
    let lock = push_lock(db_id);
    let _guard = lock.lock().unwrap_or_else(PoisonError::into_inner);
    push_checkpoint_of_branch(&store.read_checkpoint()?, db_id, branch, object_store, None)
}

/// Push a branch delta from a lazily tiered store and mark its local cache clean so subsequent
/// reopens against the new remote manifest succeed without a false dirty-cache error.
pub fn push_tiered_branch_delta(
    store: &KvistStore,
    tiered_io: &TieredStorageIo,
    db_id: &str,
    branch: &str,
    object_store: &dyn ObjectStore,
) -> TierResult<(TierSyncReport, RemoteBranchRef)> {
    let lock = push_lock(db_id);
    let _guard = lock.lock().unwrap_or_else(PoisonError::into_inner);
    let checkpoint = store.read_checkpoint()?;
    let mut before_epoch = tiered_io.write_epoch();
    if store.stats().checkpoint_generation != checkpoint.generation() {
        // There was another checkpoint already, so the cache stays dirty.
        before_epoch = u64::MAX;
    }
    let (report, bref) =
        push_checkpoint_of_branch(&checkpoint, db_id, branch, object_store, Some(tiered_io))?;
    // Reading the checkpoint has fetched all of its pages. So the cache now belongs to the new
    // manifest, even if there are later writes.
    let manifest_key = bref.manifest_key.as_deref().unwrap_or_default();
    if let Some(sha) = (manifest_key.rsplit('/').next()).and_then(|s| s.strip_suffix(".json")) {
        tiered_io.mark_pushed(report.generation, sha, before_epoch)?;
    }
    Ok((report, bref))
}

/// `git pull` for databases: fetches a remote branch ref and opens a lazily page-faulting
/// `KvistStore` positioned at that branch's latest commit!
pub fn pull_branch_delta(
    db_id: &str,
    branch: &str,
    object_store: Arc<dyn ObjectStore>,
    cache_dir: &Path,
) -> TierResult<(KvistStore, Arc<TieredStorageIo>, RemoteBranchRef)> {
    let ref_bytes = get(
        &*object_store,
        &format!("{db_id}/refs/branches/{branch}.json"),
    )?;
    let bref: RemoteBranchRef =
        serde_json::from_slice(&ref_bytes).map_err(|e| TierError::Manifest(e.to_string()))?;
    let fallback_key = format!("{db_id}/manifest.json");
    let manifest_key = bref.manifest_key.as_deref().unwrap_or(&fallback_key);
    let (store, io) = open_lazy_from_manifest(manifest_key, object_store, cache_dir)?;
    let actual_head = store.branch_head(branch)?;
    // Local commits that were not pushed yet are fine: the cache is known to belong to this ref.
    let has_local_commits = io.has_unpushed_pages() || store.stats().wal_bytes > 0;
    if actual_head.0 != bref.head_commit && !has_local_commits {
        return Err(TierError::Manifest(format!(
            "branch '{branch}' ref commit {} does not match manifest commit {}",
            bref.head_commit, actual_head.0
        )));
    }
    Ok((store, io, bref))
}

fn hex_lower(bytes: &[u8]) -> String {
    let mut s = String::with_capacity(bytes.len() * 2);
    for &b in bytes {
        use std::fmt::Write;
        let _ = write!(&mut s, "{b:02x}");
    }
    s
}

fn sha256_hex(bytes: &[u8]) -> String {
    hex_lower(&Sha256::digest(bytes))
}

#[cfg(test)]
mod tests {
    use std::io::{BufRead, BufReader, Read, Write};
    use std::net::TcpListener;
    use std::sync::atomic::AtomicBool;
    use std::sync::{Arc, Mutex, mpsc};
    use std::thread;

    use kvist_store::OnlineCheckpoint;

    use super::*;

    #[test]
    fn only_a_stalled_upload_makes_a_400_worth_another_try() {
        let error = |status, code: &str| TierError::Http {
            status,
            body: format!("<Error><Code>{code}</Code></Error>"),
        };
        assert!(error(400, "RequestTimeout").is_transient());
        assert!(!error(400, "InvalidRequest").is_transient());
        assert!(!error(403, "AccessDenied").is_transient());
        assert!(error(503, "SlowDown").is_transient());
    }

    /// The next sync fails if `fails` is set, and what was written since the last one is lost.
    #[derive(Default)]
    struct LossyDisk {
        io: SimIo,
        fails: AtomicBool,
        /// Stops the thread `checkpoint` after its first write.
        pause: Mutex<Option<(mpsc::Sender<()>, mpsc::Receiver<()>)>>,
    }

    impl StorageIo for LossyDisk {
        fn read_at(&self, o: u64, b: &mut [u8]) -> kvist_store::Result<usize> {
            self.io.read_at(o, b)
        }
        fn write_at(&self, o: u64, b: &[u8]) -> kvist_store::Result<()> {
            self.io.write_at(o, b)?;
            if thread::current().name() == Some("checkpoint")
                && let Some((wrote, go_on)) = self.pause.lock().unwrap().take()
            {
                wrote.send(()).unwrap();
                go_on.recv().unwrap();
            }
            Ok(())
        }
        fn sync(&self) -> kvist_store::Result<()> {
            if self.fails.swap(false, Ordering::SeqCst) {
                self.io.drop_unsynced();
                return Err(std::io::Error::other("injected sync error").into());
            }
            self.io.sync()
        }
        fn len(&self) -> kvist_store::Result<u64> {
            self.io.len()
        }
        fn truncate(&self, len: u64) -> kvist_store::Result<()> {
            self.io.truncate(len)
        }
    }

    /// Only the push saw the error. The checkpoint synced again, and then used the lost pages.
    #[test]
    fn a_failed_sync_of_a_push_stops_the_checkpoint_that_lost_pages() {
        for after_upload in [false, true] {
            let dir = tempfile::tempdir().unwrap();
            let source = KvistStore::open(dir.path().join("src"), StoreConfig::default()).unwrap();
            source.put("main", "k", "v").unwrap();
            let bucket = Arc::new(LocalObjectStore::new(dir.path().join("bucket")).unwrap());
            push_to_object_store(&source, "db", &*bucket).unwrap();

            let (disk, wal) = (Arc::new(LossyDisk::default()), Arc::new(SimIo::new()));
            let open = || {
                let manifest = bucket.get_object("db/manifest.json").unwrap();
                let manifest = TierManifest::parse(&manifest).unwrap();
                let cache = dir.path().join("cache/kvist.data");
                let mut io = TieredStorageIo::open_lazy(&cache, bucket.clone(), manifest).unwrap();
                io.local = disk.clone();
                let io = Arc::new(io);
                let config = StoreConfig {
                    online_checkpoint: OnlineCheckpoint::EARLY,
                    ..StoreConfig::default()
                };
                let clock = Arc::new(SystemClock);
                let store = KvistStore::open_with_io(io.clone(), wal.clone(), clock, config);
                (store.unwrap(), io)
            };
            let (store, io) = open();
            for n in 0..100 {
                store.put("main", format!("{n:03}"), "v").unwrap();
            }

            let (wrote, on_write) = mpsc::channel();
            let (go_on, on_go) = mpsc::channel();
            *disk.pause.lock().unwrap() = Some((wrote, on_go));
            let checkpoint = thread::Builder::new().name("checkpoint".into());
            let checkpoint = checkpoint.spawn({
                let store = store.clone();
                move || store.checkpoint()
            });
            on_write.recv().unwrap();
            disk.fails.store(true, Ordering::SeqCst);
            if after_upload {
                io.mark_pushed(2, "sha", u64::MAX).unwrap_err();
            } else {
                io.begin_push(2, "sha").unwrap_err();
            }
            assert!(!disk.fails.load(Ordering::SeqCst));
            go_on.send(()).unwrap();
            let res = checkpoint.unwrap().join().unwrap();

            drop((store, io));
            disk.io.drop_unsynced();
            wal.drop_unsynced();
            let (store, _) = open();
            for n in 0..100 {
                let value = store.get("main", format!("{n:03}").as_bytes()).unwrap();
                assert_eq!(value.as_deref(), Some(&b"v"[..]), "{n}");
            }
            store.audit().unwrap();
            assert!(res.is_err());
        }
    }

    #[test]
    fn aws_sigv4_signing_and_http_s3_client_roundtrip() {
        // 1. Verify HMAC-SHA256 RFC 4231 test vector #2 ("Jefe" / "what do ya want for nothing?")
        let mac = hmac_sha256(b"Jefe", b"what do ya want for nothing?");
        assert_eq!(
            hex_lower(&mac),
            "5bdcc146bf60754e6a042426089575c75a003f089d2739839dec58b964ec3843"
        );

        // 2. Spin up a real local TCP HTTP/1.1 mock S3 server verifying SigV4 Authorization headers!
        let listener = TcpListener::bind("127.0.0.1:0").unwrap();
        let addr = listener.local_addr().unwrap();
        let objects: Arc<Mutex<HashMap<String, Vec<u8>>>> = Arc::new(Mutex::new(HashMap::new()));
        let srv_objs = Arc::clone(&objects);

        let srv = thread::spawn(move || {
            // Serve 4 requests: PUT, HEAD (exists), GET, HEAD (missing)
            for _ in 0..4 {
                let (mut stream, _) = listener.accept().unwrap();
                let mut reader = BufReader::new(stream.try_clone().unwrap());
                let mut req_line = String::new();
                reader.read_line(&mut req_line).unwrap();
                let mut parts = req_line.split_whitespace();
                let method = parts.next().unwrap().to_string();
                let path = parts.next().unwrap().to_string();

                let mut clen = 0usize;
                let mut has_sigv4 = false;
                loop {
                    let mut h = String::new();
                    reader.read_line(&mut h).unwrap();
                    if h == "\r\n" || h == "\n" || h.is_empty() {
                        break;
                    }
                    if let Some((k, v)) = h.split_once(':') {
                        if k.trim().eq_ignore_ascii_case("content-length") {
                            clen = v.trim().parse().unwrap_or(0);
                        }
                        if k.trim().eq_ignore_ascii_case("authorization")
                            && v.trim().starts_with("AWS4-HMAC-SHA256 ")
                        {
                            has_sigv4 = true;
                        }
                    }
                }
                assert!(has_sigv4, "missing AWS SigV4 Authorization header");
                let mut body = vec![0u8; clen];
                if clen > 0 {
                    reader.read_exact(&mut body).unwrap();
                }

                let mut map = srv_objs.lock().unwrap();
                match method.as_str() {
                    "PUT" => {
                        map.insert(path, body);
                        let _ = stream.write_all(b"HTTP/1.1 200 OK\r\nContent-Length: 0\r\n\r\n");
                    }
                    "GET" => {
                        if let Some(v) = map.get(&path) {
                            let hdr =
                                format!("HTTP/1.1 200 OK\r\nContent-Length: {}\r\n\r\n", v.len());
                            let _ = stream.write_all(hdr.as_bytes());
                            let _ = stream.write_all(v);
                        } else {
                            let _ = stream
                                .write_all(b"HTTP/1.1 404 Not Found\r\nContent-Length: 0\r\n\r\n");
                        }
                    }
                    "HEAD" => {
                        if map.contains_key(&path) {
                            let _ =
                                stream.write_all(b"HTTP/1.1 200 OK\r\nContent-Length: 0\r\n\r\n");
                        } else {
                            let _ = stream
                                .write_all(b"HTTP/1.1 404 Not Found\r\nContent-Length: 0\r\n\r\n");
                        }
                    }
                    _ => {}
                }
            }
        });

        let client = S3HttpObjectStore::new(S3Config::new(
            addr.to_string(),
            "kvistdb-pages",
            "us-east-1",
            "AKIAKVISTTEST",
            "kvistsecretkey123",
        ));
        client
            .put_object("db1/pages/abc.pg", b"hello-cow-page")
            .unwrap();
        assert!(client.exists("db1/pages/abc.pg").unwrap());
        assert_eq!(
            client.get_object("db1/pages/abc.pg").unwrap(),
            b"hello-cow-page"
        );
        assert!(!client.exists("db1/pages/nope.pg").unwrap());
        srv.join().unwrap();
    }

    #[test]
    fn keys_are_percent_encoded() {
        let cfg = S3Config::new("host", "bucket", "r", "id", "secret");
        let uri = S3HttpObjectStore::new(cfg).canonical_uri("db/refs/feat/a b+\u{fc}?.json");
        assert_eq!(uri, "/bucket/db/refs/feat/a%20b%2B%C3%BC%3F.json");
    }

    #[test]
    fn lazy_on_demand_page_faulting_and_incremental_branch_push_pull() {
        let base = std::env::temp_dir().join(format!("kvist-lazy-tier-{}", std::process::id()));
        let _ = fs::remove_dir_all(&base);
        let src_dir = base.join("node-a");
        let obj_dir = base.join("s3-bucket");
        let lazy_dir = base.join("node-b-lazy");

        // 1. Node A loads 2,000 rows (~60+ 4KB CoW pages) and pushes to ObjectStore
        let store_a = KvistStore::open(&src_dir, StoreConfig::default()).unwrap();
        {
            let mut sess = kvist_sql::Session::new(store_a.clone(), "main");
            sess.execute_sql(
                "CREATE TABLE items (id INT PRIMARY KEY, payload TEXT);
                 INSERT INTO items SELECT i, 'payload-value-padding-for-multi-page-btree-' || i FROM generate_series(1, 2000) AS i;",
            )
            .unwrap();
        }
        let obj_store = Arc::new(LocalObjectStore::new(&obj_dir).unwrap());
        let (push1, _ref1) =
            push_branch_delta(&store_a, "prod", "main", obj_store.as_ref()).unwrap();
        assert!(
            push1.total_pages >= 20,
            "expected multi-page B+Tree, got {} pages",
            push1.total_pages
        );

        // 2. Node A forks a branch, updates ONLY 3 rows, and runs incremental `push_branch_delta`!
        store_a.create_branch("feat-sync", "main").unwrap();
        {
            let mut sess = kvist_sql::Session::new(store_a.clone(), "feat-sync");
            sess.execute_sql(
                "UPDATE items SET payload = 'synced-via-delta' WHERE id IN (42, 43, 44);",
            )
            .unwrap();
        }
        let (push2, bref) =
            push_branch_delta(&store_a, "prod", "feat-sync", obj_store.as_ref()).unwrap();
        assert_eq!(bref.branch, "feat-sync");
        assert!(
            push2.skipped_immutable_pages >= push1.total_pages as usize - 5,
            "incremental push should skip almost all immutable pages! uploaded={} skipped={}",
            push2.uploaded_pages,
            push2.skipped_immutable_pages
        );

        // 3. Node B runs `pull_branch_delta` with ZERO eager page downloads and queries id = 42!
        let (store_b, tiered_io, pulled_ref) =
            pull_branch_delta("prod", "feat-sync", obj_store.clone(), &lazy_dir).unwrap();
        assert_eq!(pulled_ref.head_commit, bref.head_commit);

        let mut sess_b = kvist_sql::Session::new(store_b, "feat-sync");
        let r = sess_b
            .execute_sql("SELECT payload FROM items WHERE id = 42;")
            .unwrap();
        assert_eq!(
            r[0].rows,
            vec![vec![kvist_sql::Value::Text("synced-via-delta".into())]]
        );

        let st_after_first = tiered_io.stats();
        assert!(
            st_after_first.remote_faults < (push2.total_pages / 2),
            "lazy faulting should fetch far fewer than half the DB pages! faulted={} total={}",
            st_after_first.remote_faults,
            push2.total_pages
        );

        // Second query on same row hits local NVMe cache with ZERO new remote faults!
        let _ = sess_b
            .execute_sql("SELECT payload FROM items WHERE id = 42;")
            .unwrap();
        let st_after_second = tiered_io.stats();
        assert_eq!(st_after_second.remote_faults, st_after_first.remote_faults);

        let _ = fs::remove_dir_all(&base);
    }
}
