//! `s3-wal-fallback` Degraded Zero-RPO WAL Shipping & Recovery.
//!
//! When a synchronous standby disconnects or misses `ack_timeout` in [`crate::HaSyncMode::S3WalFallback`]
//! mode, the primary atomically transitions its `ConfigStore` epoch (fencing the dead standby from
//! self-promoting without reading S3) and uploads every flushed WAL frame batch durably to S3 using
//! conditional writes (`If-None-Match: *` immutable segments + `If-Match` per-term `index.json`)
//! BEFORE acknowledging commits to clients.
//!
//! On standby reconnect or failover promotion, the standby/new primary atomically seals prior
//! terms' `index.json` objects (preventing any late upload from a partitioned primary) and replays
//! all missing S3 WAL segments in strict LSN order — guaranteeing zero data loss (`RPO = 0`).

use std::collections::VecDeque;
use std::io;
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};
use std::time::Duration;

use kvist_store::{KvistStore, StoreError, StoreRole, WalFrame};
use serde::{Deserialize, Serialize};
use sha2::{Digest, Sha256};
use tokio::sync::{Notify, watch};

use crate::tiering::{CasPutOutcome, ObjectStore, TierError};

const S3_WAL_SEGMENT_MAGIC: &[u8; 4] = b"KS3W";
const S3_WAL_SEGMENT_VERSION: u32 = 1;
const S3_WAL_HEADER_LEN: usize = 4 + 4 + 8 + 8 + 8 + 4; // 36 bytes
const S3_WAL_CHECKSUM_LEN: usize = 32;

/// Bounded in-memory ring buffer of flushed WAL frames kept ready for S3 fallback upload.
const MAX_FALLBACK_RING_FRAMES: usize = 8192;
const MAX_FALLBACK_RING_BYTES: usize = 32 * 1024 * 1024;
/// Maximum frames/bytes packed into a single S3 WAL fallback segment object.
const MAX_S3_BATCH_FRAMES: usize = 256;
const MAX_S3_BATCH_BYTES: usize = 8 * 1024 * 1024;
/// Maximum CAS retries when sealing a prior term's `index.json`.
const MAX_SEAL_CAS_ATTEMPTS: usize = 16;
/// Periodic check interval while the background uploader is idle.
const UPLOADER_IDLE_POLL: Duration = Duration::from_millis(50);

/// Metadata for one immutable `.kwal` segment object inside a term's `index.json`.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct S3WalSegmentEntry {
    pub start_lsn: u64,
    pub end_lsn: u64,
    pub key: String,
    pub sha256_hex: String,
    pub frame_count: u32,
    pub byte_len: u64,
}

/// Per-term CAS-protected index of all S3 WAL fallback segments uploaded in `term`.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct S3WalTermIndex {
    pub cluster_id: String,
    pub term: u64,
    /// Atomically set by a promoting primary at `new_term > term` to freeze `term`'s fallback log.
    pub sealed_by_term: Option<u64>,
    pub segments: Vec<S3WalSegmentEntry>,
}

/// Outcome of uploading a WAL frame batch to [`S3WalFallbackStore`].
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum S3WalUploadOutcome {
    /// Segment and `index.json` committed atomically to S3.
    Uploaded {
        etag: String,
        start_lsn: u64,
        end_lsn: u64,
        max_commit_id: u64,
        frame_count: u64,
    },
    /// Another node sealed or modified this term's fallback log. The primary MUST self-fence.
    Fenced { sealed_by_term: Option<u64> },
}

/// Summary of S3 WAL fallback segments replayed onto a standby [`KvistStore`].
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub struct S3WalReplayReport {
    pub segments_replayed: u64,
    pub frames_replayed: u64,
    pub final_lsn: u64,
    pub final_commit_id: u64,
}

/// Decoded S3 WAL fallback segment payload.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct DecodedS3WalSegment {
    pub upload_term: u64,
    pub start_lsn: u64,
    pub end_lsn: u64,
    pub frames: Vec<WalFrame>,
}

/// Encode a contiguous batch of [`WalFrame`]s into a self-verifying S3 WAL segment blob.
pub fn encode_wal_segment(upload_term: u64, frames: &[WalFrame]) -> io::Result<Vec<u8>> {
    if frames.is_empty() {
        return Err(invalid_input("cannot encode empty S3 WAL segment"));
    }
    let start_lsn = frames[0].lsn;
    let end_lsn = frames[frames.len() - 1].lsn;
    let frame_count = u32::try_from(frames.len())
        .map_err(|_| invalid_input("S3 WAL segment frame count exceeds u32"))?;

    let mut expected_lsn = start_lsn;
    let mut prev_term = 0u64;
    let mut body_len = 0usize;
    for f in frames {
        if f.lsn != expected_lsn {
            return Err(invalid_input(format!(
                "non-contiguous LSN in S3 WAL segment: expected {expected_lsn}, got {}",
                f.lsn
            )));
        }
        if f.term > upload_term {
            return Err(invalid_input(format!(
                "WAL frame term {} exceeds upload_term {upload_term}",
                f.term
            )));
        }
        if f.term < prev_term {
            return Err(invalid_input(format!(
                "WAL frame term regressed from {prev_term} to {}",
                f.term
            )));
        }
        prev_term = f.term;
        expected_lsn = expected_lsn
            .checked_add(1)
            .ok_or_else(|| invalid_input("WAL LSN overflow"))?;
        body_len = body_len
            .checked_add(28)
            .and_then(|n| n.checked_add(f.bytes.len()))
            .ok_or_else(|| invalid_input("S3 WAL segment size overflow"))?;
    }

    let mut buf = Vec::with_capacity(S3_WAL_HEADER_LEN + body_len + S3_WAL_CHECKSUM_LEN);
    buf.extend_from_slice(S3_WAL_SEGMENT_MAGIC);
    buf.extend_from_slice(&S3_WAL_SEGMENT_VERSION.to_be_bytes());
    buf.extend_from_slice(&upload_term.to_be_bytes());
    buf.extend_from_slice(&start_lsn.to_be_bytes());
    buf.extend_from_slice(&end_lsn.to_be_bytes());
    buf.extend_from_slice(&frame_count.to_be_bytes());

    for f in frames {
        buf.extend_from_slice(&f.term.to_be_bytes());
        buf.extend_from_slice(&f.lsn.to_be_bytes());
        buf.extend_from_slice(&f.commit_id.to_be_bytes());
        let len = u32::try_from(f.bytes.len())
            .map_err(|_| invalid_input("WAL frame exceeds 4 GiB limit"))?;
        buf.extend_from_slice(&len.to_be_bytes());
        buf.extend_from_slice(&f.bytes);
    }

    let digest: [u8; 32] = Sha256::digest(&buf).into();
    buf.extend_from_slice(&digest);
    Ok(buf)
}

/// Decode and validate a self-verifying S3 WAL segment blob.
pub fn decode_wal_segment(bytes: &[u8]) -> io::Result<DecodedS3WalSegment> {
    if bytes.len() < S3_WAL_HEADER_LEN + S3_WAL_CHECKSUM_LEN {
        return Err(invalid_data("truncated S3 WAL segment"));
    }
    let (payload, checksum) = bytes.split_at(bytes.len() - S3_WAL_CHECKSUM_LEN);
    let expected_checksum: [u8; 32] = Sha256::digest(payload).into();
    if checksum != expected_checksum {
        return Err(invalid_data("S3 WAL segment SHA-256 checksum mismatch"));
    }
    if &payload[0..4] != S3_WAL_SEGMENT_MAGIC {
        return Err(invalid_data("bad S3 WAL segment magic"));
    }
    let version = u32::from_be_bytes(payload[4..8].try_into().unwrap());
    if version != S3_WAL_SEGMENT_VERSION {
        return Err(invalid_data(format!(
            "unsupported S3 WAL segment version {version}"
        )));
    }
    let upload_term = u64::from_be_bytes(payload[8..16].try_into().unwrap());
    let start_lsn = u64::from_be_bytes(payload[16..24].try_into().unwrap());
    let end_lsn = u64::from_be_bytes(payload[24..32].try_into().unwrap());
    let frame_count = u32::from_be_bytes(payload[32..36].try_into().unwrap()) as usize;
    if frame_count == 0 {
        return Err(invalid_data("S3 WAL segment contains zero frames"));
    }

    let mut pos = S3_WAL_HEADER_LEN;
    let mut frames = Vec::with_capacity(frame_count.min(4096));
    let mut expected_lsn = start_lsn;
    let mut prev_term = 0u64;
    for _ in 0..frame_count {
        if pos + 28 > payload.len() {
            return Err(invalid_data("truncated WAL frame header in S3 segment"));
        }
        let f_term = u64::from_be_bytes(payload[pos..pos + 8].try_into().unwrap());
        let f_lsn = u64::from_be_bytes(payload[pos + 8..pos + 16].try_into().unwrap());
        let f_commit_id = u64::from_be_bytes(payload[pos + 16..pos + 24].try_into().unwrap());
        let f_len = u32::from_be_bytes(payload[pos + 24..pos + 28].try_into().unwrap()) as usize;
        pos += 28;
        if pos + f_len > payload.len() {
            return Err(invalid_data("truncated WAL frame body in S3 segment"));
        }
        if f_lsn != expected_lsn {
            return Err(invalid_data(format!(
                "non-contiguous LSN in S3 WAL segment: expected {expected_lsn}, got {f_lsn}"
            )));
        }
        if f_term > upload_term {
            return Err(invalid_data(format!(
                "S3 WAL frame term {f_term} exceeds upload_term {upload_term}"
            )));
        }
        if f_term < prev_term {
            return Err(invalid_data(format!(
                "S3 WAL frame term regressed from {prev_term} to {f_term}"
            )));
        }
        prev_term = f_term;
        expected_lsn = expected_lsn
            .checked_add(1)
            .ok_or_else(|| invalid_data("S3 WAL LSN overflow"))?;
        frames.push(WalFrame {
            term: f_term,
            lsn: f_lsn,
            commit_id: f_commit_id,
            bytes: payload[pos..pos + f_len].to_vec(),
        });
        pos += f_len;
    }
    if pos != payload.len() {
        return Err(invalid_data("trailing bytes in S3 WAL segment"));
    }
    if frames.last().map(|f| f.lsn) != Some(end_lsn) {
        return Err(invalid_data("S3 WAL segment end_lsn mismatch"));
    }

    Ok(DecodedS3WalSegment {
        upload_term,
        start_lsn,
        end_lsn,
        frames,
    })
}

/// Object-store repository for immutable `s3-wal-fallback` WAL segments and per-term CAS indexes.
#[derive(Clone)]
pub struct S3WalFallbackStore {
    store: Arc<dyn ObjectStore>,
    prefix: String,
    cluster_id: String,
}

impl std::fmt::Debug for S3WalFallbackStore {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("S3WalFallbackStore")
            .field("prefix", &self.prefix)
            .field("cluster_id", &self.cluster_id)
            .finish()
    }
}

impl S3WalFallbackStore {
    pub fn new(store: Arc<dyn ObjectStore>, prefix: &str, cluster_id: &str) -> Self {
        Self {
            store,
            prefix: prefix.trim_matches('/').to_string(),
            cluster_id: cluster_id.to_string(),
        }
    }

    fn term_base(&self, term: u64) -> String {
        if self.prefix.is_empty() {
            format!("ha/wal/{}/term-{term:020}", self.cluster_id)
        } else {
            format!("{}/ha/wal/{}/term-{term:020}", self.prefix, self.cluster_id)
        }
    }

    /// Object key for an immutable WAL segment covering `start_lsn..=end_lsn` in `term`.
    pub fn segment_key(&self, term: u64, start_lsn: u64, end_lsn: u64) -> String {
        format!(
            "{}/lsn-{start_lsn:020}-{end_lsn:020}.kwal",
            self.term_base(term)
        )
    }

    /// Object key for the CAS-protected per-term segment index.
    pub fn index_key(&self, term: u64) -> String {
        format!("{}/index.json", self.term_base(term))
    }

    /// Upload an immutable WAL segment (`If-None-Match: *`) and atomically append it to `term`'s
    /// CAS-protected `index.json` (`If-None-Match: *` / `If-Match`).
    ///
    /// Keeps `cached_index` in sync to avoid extra `GET` round-trips on the upload hot path.
    pub fn upload_batch(
        &self,
        term: u64,
        frames: &[WalFrame],
        cached_index: &mut Option<(S3WalTermIndex, String)>,
    ) -> io::Result<S3WalUploadOutcome> {
        if term == 0 {
            return Err(invalid_input("s3-wal-fallback upload term must be >= 1"));
        }
        let seg_bytes = encode_wal_segment(term, frames)?;
        let start_lsn = frames[0].lsn;
        let end_lsn = frames[frames.len() - 1].lsn;
        let max_commit_id = frames.iter().map(|f| f.commit_id).max().unwrap_or(0);
        let seg_sha = sha256_hex(&seg_bytes);
        let seg_key = self.segment_key(term, start_lsn, end_lsn);

        // 1. Write immutable WAL segment with `If-None-Match: *`.
        match self
            .store
            .put_object_if_none_match(&seg_key, &seg_bytes)
            .map_err(tier_err_to_io)?
        {
            CasPutOutcome::Written { .. } => {}
            CasPutOutcome::PreconditionFailed => {
                // Segment already exists: allow idempotent retry ONLY if exact bytes match.
                let existing = self.store.get_object(&seg_key).map_err(tier_err_to_io)?;
                if sha256_hex(&existing) != seg_sha {
                    return Ok(S3WalUploadOutcome::Fenced {
                        sealed_by_term: None,
                    });
                }
            }
        }

        let entry = S3WalSegmentEntry {
            start_lsn,
            end_lsn,
            key: seg_key,
            sha256_hex: seg_sha,
            frame_count: frames.len() as u32,
            byte_len: seg_bytes.len() as u64,
        };
        let idx_key = self.index_key(term);

        // 2. Atomically publish the segment in `term`'s `index.json`.
        if let Some((cur_idx, cur_etag)) = cached_index.clone() {
            if cur_idx.term != term || cur_idx.cluster_id != self.cluster_id {
                return Err(invalid_input("cached index does not match upload term"));
            }
            if cur_idx.sealed_by_term.is_some() {
                return Ok(S3WalUploadOutcome::Fenced {
                    sealed_by_term: cur_idx.sealed_by_term,
                });
            }
            if let Some(last) = cur_idx.segments.last()
                && entry.start_lsn <= last.end_lsn
            {
                return Err(invalid_input(format!(
                    "overlapping S3 WAL segment: new start_lsn={} <= last end_lsn={}",
                    entry.start_lsn, last.end_lsn
                )));
            }
            let mut next_idx = cur_idx;
            next_idx.segments.push(entry.clone());
            let idx_bytes = serde_json::to_vec(&next_idx)
                .map_err(|e| invalid_input(format!("serialize index: {e}")))?;
            match self
                .store
                .put_object_if_match(&idx_key, &idx_bytes, &cur_etag)
                .map_err(tier_err_to_io)?
            {
                CasPutOutcome::Written { etag } => {
                    *cached_index = Some((next_idx, etag.clone()));
                    return Ok(S3WalUploadOutcome::Uploaded {
                        etag,
                        start_lsn,
                        end_lsn,
                        max_commit_id,
                        frame_count: frames.len() as u64,
                    });
                }
                CasPutOutcome::PreconditionFailed => {
                    *cached_index = None;
                    return self.recover_index_conflict(term, frames, &entry, cached_index);
                }
            }
        }

        // No cached index yet: try `If-None-Match: *` first; if an index already exists (e.g.
        // after an upload retry), inspect whether it is sealed or already contains this segment.
        let initial_idx = S3WalTermIndex {
            cluster_id: self.cluster_id.clone(),
            term,
            sealed_by_term: None,
            segments: vec![entry.clone()],
        };
        let idx_bytes = serde_json::to_vec(&initial_idx)
            .map_err(|e| invalid_input(format!("serialize index: {e}")))?;
        match self
            .store
            .put_object_if_none_match(&idx_key, &idx_bytes)
            .map_err(tier_err_to_io)?
        {
            CasPutOutcome::Written { etag } => {
                *cached_index = Some((initial_idx, etag.clone()));
                return Ok(S3WalUploadOutcome::Uploaded {
                    etag,
                    start_lsn,
                    end_lsn,
                    max_commit_id,
                    frame_count: frames.len() as u64,
                });
            }
            CasPutOutcome::PreconditionFailed => {}
        }

        self.recover_index_conflict(term, frames, &entry, cached_index)
    }

    /// Reconcile a `PreconditionFailed` on `index.json`:
    /// - If sealed by a higher term -> return `Fenced { sealed_by_term }`.
    /// - If our exact batch (or an identical prefix from a prior attempt whose HTTP response was
    ///   dropped after S3 committed) is already recorded -> refresh `cached_index` and report
    ///   `Uploaded` up to that segment's `end_lsn` so the uploader advances without false fencing.
    /// - If unsealed and strictly ahead of existing segments -> append via `If-Match`.
    /// - Otherwise (diverged content or concurrent writer conflict) -> fail closed with `Fenced`.
    fn recover_index_conflict(
        &self,
        term: u64,
        frames: &[WalFrame],
        entry: &S3WalSegmentEntry,
        cached_index: &mut Option<(S3WalTermIndex, String)>,
    ) -> io::Result<S3WalUploadOutcome> {
        let idx_key = self.index_key(term);
        let Some((bytes, etag)) = self
            .store
            .get_object_with_etag(&idx_key)
            .map_err(tier_err_to_io)?
        else {
            return Ok(S3WalUploadOutcome::Fenced {
                sealed_by_term: None,
            });
        };
        let mut existing = self.parse_index(term, &bytes)?;
        if existing.sealed_by_term.is_some() {
            return Ok(S3WalUploadOutcome::Fenced {
                sealed_by_term: existing.sealed_by_term,
            });
        }

        let start_lsn = entry.start_lsn;
        let end_lsn = entry.end_lsn;

        // 1. Exact retry of the latest segment after a dropped response.
        if existing.segments.last() == Some(entry) {
            let max_commit_id = frames.iter().map(|f| f.commit_id).max().unwrap_or(0);
            *cached_index = Some((existing, etag.clone()));
            return Ok(S3WalUploadOutcome::Uploaded {
                etag,
                start_lsn,
                end_lsn,
                max_commit_id,
                frame_count: frames.len() as u64,
            });
        }

        // 2. Retry where a smaller prefix batch committed before the response dropped and newer
        //    frames joined `frames` on retry: verify exact prefix bytes match before advancing!
        if let Some(last) = existing.segments.last().cloned()
            && last.start_lsn == start_lsn
            && last.end_lsn < end_lsn
        {
            let covered = (last.end_lsn - start_lsn + 1) as usize;
            if covered <= frames.len() {
                let prefix_frames = &frames[..covered];
                let expected_bytes = encode_wal_segment(term, prefix_frames)?;
                if last.key == self.segment_key(term, start_lsn, last.end_lsn)
                    && last.sha256_hex == sha256_hex(&expected_bytes)
                {
                    let max_commit_id =
                        prefix_frames.iter().map(|f| f.commit_id).max().unwrap_or(0);
                    *cached_index = Some((existing, etag.clone()));
                    return Ok(S3WalUploadOutcome::Uploaded {
                        etag,
                        start_lsn,
                        end_lsn: last.end_lsn,
                        max_commit_id,
                        frame_count: covered as u64,
                    });
                }
            }
            return Ok(S3WalUploadOutcome::Fenced {
                sealed_by_term: None,
            });
        }

        // 3. Any other overlap means conflicting history -> fail closed.
        if existing
            .segments
            .last()
            .is_some_and(|last| entry.start_lsn <= last.end_lsn)
        {
            return Ok(S3WalUploadOutcome::Fenced {
                sealed_by_term: None,
            });
        }

        // 4. Unsealed index strictly behind `entry.start_lsn`: append atomically via `If-Match`.
        let max_commit_id = frames.iter().map(|f| f.commit_id).max().unwrap_or(0);
        existing.segments.push(entry.clone());
        let updated_bytes = serde_json::to_vec(&existing)
            .map_err(|e| invalid_input(format!("serialize index: {e}")))?;
        match self
            .store
            .put_object_if_match(&idx_key, &updated_bytes, &etag)
            .map_err(tier_err_to_io)?
        {
            CasPutOutcome::Written { etag: new_etag } => {
                *cached_index = Some((existing, new_etag.clone()));
                Ok(S3WalUploadOutcome::Uploaded {
                    etag: new_etag,
                    start_lsn,
                    end_lsn,
                    max_commit_id,
                    frame_count: frames.len() as u64,
                })
            }
            CasPutOutcome::PreconditionFailed => {
                let sealed_by = self.inspect_sealed_by(term).ok().flatten();
                Ok(S3WalUploadOutcome::Fenced {
                    sealed_by_term: sealed_by,
                })
            }
        }
    }

    /// Atomically seal `term`'s `index.json` with `sealed_by_term` (`> term`) so no partitioned
    /// primary in `term` can ever publish another fallback segment, then return all segments in
    /// `term`.
    pub fn seal_and_list_segments(
        &self,
        term: u64,
        sealed_by_term: u64,
    ) -> io::Result<Vec<S3WalSegmentEntry>> {
        if sealed_by_term <= term {
            return Err(invalid_input(format!(
                "sealed_by_term ({sealed_by_term}) must be > term ({term})"
            )));
        }
        let idx_key = self.index_key(term);
        for _ in 0..MAX_SEAL_CAS_ATTEMPTS {
            match self
                .store
                .get_object_with_etag(&idx_key)
                .map_err(tier_err_to_io)?
            {
                None => {
                    let empty = S3WalTermIndex {
                        cluster_id: self.cluster_id.clone(),
                        term,
                        sealed_by_term: Some(sealed_by_term),
                        segments: Vec::new(),
                    };
                    let bytes = serde_json::to_vec(&empty)
                        .map_err(|e| invalid_input(format!("serialize sealed index: {e}")))?;
                    match self
                        .store
                        .put_object_if_none_match(&idx_key, &bytes)
                        .map_err(tier_err_to_io)?
                    {
                        CasPutOutcome::Written { .. } => return Ok(Vec::new()),
                        CasPutOutcome::PreconditionFailed => continue,
                    }
                }
                Some((bytes, etag)) => {
                    let mut idx = self.parse_index(term, &bytes)?;
                    if idx.sealed_by_term.is_some() {
                        return Ok(idx.segments);
                    }
                    idx.sealed_by_term = Some(sealed_by_term);
                    let sealed_bytes = serde_json::to_vec(&idx)
                        .map_err(|e| invalid_input(format!("serialize sealed index: {e}")))?;
                    match self
                        .store
                        .put_object_if_match(&idx_key, &sealed_bytes, &etag)
                        .map_err(tier_err_to_io)?
                    {
                        CasPutOutcome::Written { .. } => return Ok(idx.segments),
                        CasPutOutcome::PreconditionFailed => continue,
                    }
                }
            }
        }
        Err(io::Error::other(format!(
            "exceeded CAS retries sealing s3-wal-fallback index for term {term}"
        )))
    }

    /// List all currently published fallback segments for `term` without sealing it (for live
    /// standby catch-up while the primary is still active).
    pub fn list_segments(&self, term: u64) -> io::Result<Vec<S3WalSegmentEntry>> {
        let idx_key = self.index_key(term);
        let Some((bytes, _)) = self
            .store
            .get_object_with_etag(&idx_key)
            .map_err(tier_err_to_io)?
        else {
            return Ok(Vec::new());
        };
        Ok(self.parse_index(term, &bytes)?.segments)
    }

    /// Replay all missing S3 WAL fallback segments across `terms` onto `store` in strict LSN
    /// order, validating checksums, LSN contiguity, and term fencing.
    ///
    /// When `seal_as_term` is `Some(new_term)` (failover promotion), every term in `terms` is
    /// atomically sealed before its segments are replayed.
    pub fn replay_terms(
        &self,
        store: &KvistStore,
        terms: &[u64],
        seal_as_term: Option<u64>,
    ) -> io::Result<S3WalReplayReport> {
        let mut sorted_terms: Vec<u64> = terms.iter().copied().filter(|&t| t > 0).collect();
        sorted_terms.sort_unstable();
        sorted_terms.dedup();

        let mut all_entries: Vec<(u64, S3WalSegmentEntry)> = Vec::new();
        for term in sorted_terms {
            let entries = match seal_as_term {
                Some(seal_term) => self.seal_and_list_segments(term, seal_term)?,
                None => self.list_segments(term)?,
            };
            for entry in entries {
                all_entries.push((term, entry));
            }
        }
        all_entries.sort_by_key(|(term, e)| (e.start_lsn, e.end_lsn, *term));

        let mut current_lsn = store.current_lsn();
        let mut final_commit_id = store.latest_commits(1).first().map_or(0, |c| c.id.0);
        let mut segments_replayed = 0u64;
        let mut frames_replayed = 0u64;

        for (seg_term, entry) in all_entries {
            if entry.end_lsn <= current_lsn {
                continue;
            }
            let raw = self.store.get_object(&entry.key).map_err(tier_err_to_io)?;
            if sha256_hex(&raw) != entry.sha256_hex {
                return Err(invalid_data(format!(
                    "S3 WAL segment '{}' SHA-256 mismatch against index.json",
                    entry.key
                )));
            }
            let decoded = decode_wal_segment(&raw)?;
            if decoded.upload_term != seg_term
                || decoded.start_lsn != entry.start_lsn
                || decoded.end_lsn != entry.end_lsn
                || decoded.frames.len() != entry.frame_count as usize
            {
                return Err(invalid_data(format!(
                    "S3 WAL segment '{}' header disagrees with index.json metadata",
                    entry.key
                )));
            }

            let to_apply: Vec<WalFrame> = decoded
                .frames
                .into_iter()
                .filter(|f| f.lsn > current_lsn)
                .collect();
            if to_apply.is_empty() {
                continue;
            }
            let expected_first = current_lsn + 1;
            if to_apply[0].lsn != expected_first {
                return Err(invalid_data(format!(
                    "S3 WAL fallback LSN gap: standby at lsn {current_lsn}, next segment starts at {}",
                    to_apply[0].lsn
                )));
            }

            let applied_count = to_apply.len() as u64;
            let (new_lsn, commit_id) = store
                .apply_replicated_wal_frames(&to_apply)
                .map_err(store_err_to_io)?;
            current_lsn = new_lsn;
            final_commit_id = final_commit_id.max(commit_id);
            segments_replayed += 1;
            frames_replayed += applied_count;
        }

        Ok(S3WalReplayReport {
            segments_replayed,
            frames_replayed,
            final_lsn: current_lsn,
            final_commit_id,
        })
    }

    fn inspect_sealed_by(&self, term: u64) -> io::Result<Option<u64>> {
        let idx_key = self.index_key(term);
        let Some((bytes, _)) = self
            .store
            .get_object_with_etag(&idx_key)
            .map_err(tier_err_to_io)?
        else {
            return Ok(None);
        };
        Ok(self.parse_index(term, &bytes)?.sealed_by_term)
    }

    fn parse_index(&self, expected_term: u64, bytes: &[u8]) -> io::Result<S3WalTermIndex> {
        let idx: S3WalTermIndex = serde_json::from_slice(bytes)
            .map_err(|e| invalid_data(format!("invalid S3 WAL index JSON: {e}")))?;
        if idx.cluster_id != self.cluster_id || idx.term != expected_term {
            return Err(invalid_data(format!(
                "S3 WAL index mismatch: expected ({}, {}), got ({}, {})",
                self.cluster_id, expected_term, idx.cluster_id, idx.term
            )));
        }
        let mut prev_end = 0u64;
        for seg in &idx.segments {
            if seg.start_lsn == 0 || seg.end_lsn < seg.start_lsn || seg.frame_count == 0 {
                return Err(invalid_data("invalid S3 WAL segment entry in index.json"));
            }
            if prev_end > 0 && seg.start_lsn <= prev_end {
                return Err(invalid_data(
                    "overlapping or unsorted S3 WAL segments in index.json",
                ));
            }
            prev_end = seg.end_lsn;
        }
        Ok(idx)
    }
}

// ---------------------------------------------------------------------------
// S3WalWatermark — async durability future waited outside any KvistStore locks
// ---------------------------------------------------------------------------

#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
struct S3WatermarkSnapshot {
    term: u64,
    lsn: u64,
    commit_id: u64,
    fenced: bool,
    fenced_term: u64,
}

struct S3WalWatermarkInner {
    durable_term: AtomicU64,
    durable_lsn: AtomicU64,
    durable_commit_id: AtomicU64,
    segments_uploaded: AtomicU64,
    frames_uploaded: AtomicU64,
    fenced: AtomicBool,
    fenced_term: AtomicU64,
    update_lock: parking_lot::Mutex<()>,
    tx: watch::Sender<S3WatermarkSnapshot>,
}

/// Tracks the highest `(term, lsn)` durably uploaded to S3 WAL fallback storage.
#[derive(Clone)]
pub struct S3WalWatermark {
    inner: Arc<S3WalWatermarkInner>,
}

impl std::fmt::Debug for S3WalWatermark {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("S3WalWatermark")
            .field("durable_term", &self.durable_term())
            .field("durable_lsn", &self.durable_lsn())
            .field("segments_uploaded", &self.segments_uploaded())
            .field("frames_uploaded", &self.frames_uploaded())
            .field("fenced", &self.is_fenced())
            .finish()
    }
}

impl Default for S3WalWatermark {
    fn default() -> Self {
        Self::new()
    }
}

impl S3WalWatermark {
    pub fn new() -> Self {
        let (tx, _rx) = watch::channel(S3WatermarkSnapshot::default());
        Self {
            inner: Arc::new(S3WalWatermarkInner {
                durable_term: AtomicU64::new(0),
                durable_lsn: AtomicU64::new(0),
                durable_commit_id: AtomicU64::new(0),
                segments_uploaded: AtomicU64::new(0),
                frames_uploaded: AtomicU64::new(0),
                fenced: AtomicBool::new(false),
                fenced_term: AtomicU64::new(0),
                update_lock: parking_lot::Mutex::new(()),
                tx,
            }),
        }
    }

    pub fn durable_term(&self) -> u64 {
        self.inner.durable_term.load(Ordering::Acquire)
    }

    pub fn durable_lsn(&self) -> u64 {
        self.inner.durable_lsn.load(Ordering::Acquire)
    }

    pub fn durable_commit_id(&self) -> u64 {
        self.inner.durable_commit_id.load(Ordering::Acquire)
    }

    pub fn segments_uploaded(&self) -> u64 {
        self.inner.segments_uploaded.load(Ordering::Acquire)
    }

    pub fn frames_uploaded(&self) -> u64 {
        self.inner.frames_uploaded.load(Ordering::Acquire)
    }

    pub fn is_fenced(&self) -> bool {
        self.inner.fenced.load(Ordering::Acquire)
    }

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

    pub fn clear_fenced(&self) {
        let _guard = self.inner.update_lock.lock();
        self.inner.fenced.store(false, Ordering::Release);
        self.inner.tx.send_modify(|snap| {
            snap.fenced = false;
        });
    }

    /// Seed the initial durable baseline `(term, lsn)` already satisfied before S3 fallback
    /// uploads begin (e.g. commits already confirmed on standby or recovered on promotion) without
    /// inflating `segments_uploaded`/`frames_uploaded` counters.
    pub(crate) fn seed_durable(&self, term: u64, lsn: u64) {
        let _guard = self.inner.update_lock.lock();
        if self.inner.fenced.load(Ordering::Acquire) {
            return;
        }
        let cur_term = self.inner.durable_term.load(Ordering::Acquire);
        let cur_lsn = self.inner.durable_lsn.load(Ordering::Acquire);
        let (new_term, new_lsn) = if term > cur_term {
            self.inner.durable_term.store(term, Ordering::Release);
            self.inner.durable_lsn.store(lsn, Ordering::Release);
            (term, lsn)
        } else if term == cur_term {
            let l = cur_lsn.max(lsn);
            self.inner.durable_lsn.store(l, Ordering::Release);
            (cur_term, l)
        } else {
            (cur_term, cur_lsn)
        };
        let fenced_term = self.inner.fenced_term.load(Ordering::Acquire);
        let cid = self.inner.durable_commit_id.load(Ordering::Acquire);
        let next = S3WatermarkSnapshot {
            term: new_term,
            lsn: new_lsn,
            commit_id: cid,
            fenced: false,
            fenced_term,
        };
        self.inner.tx.send_if_modified(|cur| {
            if *cur != next {
                *cur = next;
                true
            } else {
                false
            }
        });
    }

    pub(crate) fn record_uploaded(&self, term: u64, lsn: u64, commit_id: u64, frame_count: u64) {
        let _guard = self.inner.update_lock.lock();
        if self.inner.fenced.load(Ordering::Acquire) {
            return;
        }
        let cur_term = self.inner.durable_term.load(Ordering::Acquire);
        let cur_lsn = self.inner.durable_lsn.load(Ordering::Acquire);
        let (new_term, new_lsn) = if term > cur_term {
            self.inner.durable_term.store(term, Ordering::Release);
            self.inner.durable_lsn.store(lsn, Ordering::Release);
            (term, lsn)
        } else if term == cur_term {
            let l = cur_lsn.max(lsn);
            self.inner.durable_lsn.store(l, Ordering::Release);
            (cur_term, l)
        } else {
            (cur_term, cur_lsn)
        };
        let new_cid = self
            .inner
            .durable_commit_id
            .fetch_max(commit_id, Ordering::AcqRel)
            .max(commit_id);
        self.inner.segments_uploaded.fetch_add(1, Ordering::AcqRel);
        self.inner
            .frames_uploaded
            .fetch_add(frame_count, Ordering::AcqRel);
        let fenced_term = self.inner.fenced_term.load(Ordering::Acquire);
        let next = S3WatermarkSnapshot {
            term: new_term,
            lsn: new_lsn,
            commit_id: new_cid,
            fenced: false,
            fenced_term,
        };
        self.inner.tx.send_if_modified(|cur| {
            if *cur != next {
                *cur = next;
                true
            } else {
                false
            }
        });
    }

    /// Wait until S3 WAL fallback has durably published `(term >= target_term, lsn >= target_lsn)`.
    ///
    /// Immediately returns [`io::ErrorKind::PermissionDenied`] if fenced, or
    /// [`io::ErrorKind::TimedOut`] if `timeout` elapses first.
    pub async fn wait_for_lsn(
        &self,
        target_term: u64,
        target_lsn: u64,
        timeout: Duration,
    ) -> io::Result<u64> {
        if self.is_fenced() {
            return Err(fenced_err(self.inner.fenced_term.load(Ordering::Acquire)));
        }
        let (cur_term, cur_lsn) = (self.durable_term(), self.durable_lsn());
        if cur_term >= target_term && cur_lsn >= target_lsn {
            return Ok(cur_lsn);
        }
        let mut rx = self.inner.tx.subscribe();
        {
            let snap = *rx.borrow_and_update();
            if snap.fenced {
                return Err(fenced_err(snap.fenced_term));
            }
            if snap.term >= target_term && snap.lsn >= target_lsn {
                return Ok(snap.lsn);
            }
        }
        match tokio::time::timeout(
            timeout,
            rx.wait_for(|snap| snap.fenced || (snap.term >= target_term && snap.lsn >= target_lsn)),
        )
        .await
        {
            Ok(Ok(snap)) if snap.fenced => Err(fenced_err(snap.fenced_term)),
            Ok(Ok(snap)) => Ok(snap.lsn),
            Ok(Err(_)) => Err(io::Error::new(
                io::ErrorKind::BrokenPipe,
                "S3 WAL watermark channel closed",
            )),
            Err(_) => Err(io::Error::new(
                io::ErrorKind::TimedOut,
                format!(
                    "timed out waiting for S3 WAL fallback (term >= {target_term}, lsn >= {target_lsn}) \
                     (durable term={}, lsn={})",
                    self.durable_term(),
                    self.durable_lsn()
                ),
            )),
        }
    }
}

// ---------------------------------------------------------------------------
// Non-blocking Flusher WalTap buffer & background async S3 uploader task
// ---------------------------------------------------------------------------

#[derive(Default)]
struct FallbackRing {
    frames: VecDeque<WalFrame>,
    bytes: usize,
}

/// Lock-safe, non-blocking WAL frame ring buffer attached to a [`KvistStore`] via `register_wal_tap`.
///
/// The `WalTap` callback NEVER performs I/O and NEVER acquires any `KvistStore` or coordinator
/// lock — it only appends cloned flushed frames to a bounded ring and notifies waiters.
pub(crate) struct S3WalFallbackHub {
    ring: parking_lot::Mutex<FallbackRing>,
    notify: Notify,
}

impl S3WalFallbackHub {
    pub(crate) fn new() -> Self {
        Self {
            ring: parking_lot::Mutex::new(FallbackRing::default()),
            notify: Notify::new(),
        }
    }

    pub(crate) fn push_frames(&self, frames: &[WalFrame]) {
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
            while ring.frames.len() > MAX_FALLBACK_RING_FRAMES
                || ring.bytes > MAX_FALLBACK_RING_BYTES
            {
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

    pub(crate) fn wake(&self) {
        self.notify.notify_waiters();
    }

    /// Gather up to one contiguous batch of flushed WAL frames strictly after `after_lsn`.
    pub(crate) fn frames_after(
        &self,
        store: &KvistStore,
        after_lsn: u64,
    ) -> io::Result<Option<Vec<WalFrame>>> {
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
                        && (out.len() >= MAX_S3_BATCH_FRAMES
                            || total_bytes + f.bytes.len() > MAX_S3_BATCH_BYTES)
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

        if store.current_lsn() == after_lsn {
            return Ok(Some(Vec::new()));
        }

        let disk_frames = store
            .read_wal_frames_since(after_lsn)
            .map_err(store_err_to_io)?;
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
        let mut total_bytes = 0usize;
        let mut keep = 0usize;
        for f in &frames {
            if keep > 0
                && (keep >= MAX_S3_BATCH_FRAMES || total_bytes + f.bytes.len() > MAX_S3_BATCH_BYTES)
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

/// RAII registration of an [`S3WalFallbackHub`] tap on a [`KvistStore`].
pub(crate) struct S3WalTapRegistration {
    store: KvistStore,
    tap_id: u64,
    hub: Arc<S3WalFallbackHub>,
}

impl S3WalTapRegistration {
    pub(crate) fn register(store: KvistStore) -> Self {
        let hub = Arc::new(S3WalFallbackHub::new());
        let tap_hub = Arc::clone(&hub);
        let tap_id = store.register_wal_tap(Arc::new(move |frames| {
            tap_hub.push_frames(frames);
        }));
        Self { store, tap_id, hub }
    }

    pub(crate) fn hub(&self) -> Arc<S3WalFallbackHub> {
        Arc::clone(&self.hub)
    }
}

impl Drop for S3WalTapRegistration {
    fn drop(&mut self) {
        self.store.unregister_wal_tap(self.tap_id);
        self.hub.wake();
    }
}

/// Spawn the background async S3 WAL uploader task for `upload_term`, streaming all flushed frames
/// strictly after `start_after_lsn` to `fallback_store` and advancing `watermark`.
///
/// Checks `is_lease_valid()` before and after each S3 upload, and invokes `on_fenced(term)` if S3
/// reports that `upload_term`'s index was sealed or conflicted.
#[allow(clippy::too_many_arguments)]
pub(crate) fn spawn_s3_wal_uploader<F, G>(
    store: KvistStore,
    hub: Arc<S3WalFallbackHub>,
    fallback_store: S3WalFallbackStore,
    upload_term: u64,
    start_after_lsn: u64,
    initial_cached_index: Option<(S3WalTermIndex, String)>,
    watermark: S3WalWatermark,
    is_lease_valid: F,
    on_fenced: G,
    mut shutdown: watch::Receiver<bool>,
) -> tokio::task::JoinHandle<()>
where
    F: Fn() -> bool + Send + Sync + 'static,
    G: Fn(u64) + Send + Sync + 'static,
{
    tokio::spawn(async move {
        let mut cursor_lsn = start_after_lsn;
        let mut cached_index: Option<(S3WalTermIndex, String)> = initial_cached_index;
        let mut backoff = Duration::from_millis(25);

        loop {
            if *shutdown.borrow() {
                break;
            }
            if !is_lease_valid() || store.role() != (StoreRole::Primary { term: upload_term }) {
                watermark.mark_fenced(store.fenced_term().max(upload_term));
                break;
            }

            // Enable notification BEFORE inspecting the ring buffer to prevent missed wakes.
            let notified = hub.notify.notified();
            tokio::pin!(notified);
            notified.as_mut().enable();

            let batch = match hub.frames_after(&store, cursor_lsn) {
                Ok(Some(frames)) => frames,
                Ok(None) => {
                    tracing::error!(
                        upload_term,
                        cursor_lsn,
                        "s3-wal-fallback cannot read contiguous WAL frames after cursor_lsn; fencing primary"
                    );
                    on_fenced(upload_term);
                    break;
                }
                Err(e) => {
                    tracing::warn!(error = %e, upload_term, cursor_lsn, "s3-wal-fallback frame read failed");
                    tokio::select! {
                        biased;
                        _ = wait_shutdown(&mut shutdown) => break,
                        _ = tokio::time::sleep(backoff) => {}
                    }
                    backoff = (backoff * 2).min(Duration::from_millis(500));
                    continue;
                }
            };

            if batch.is_empty() {
                tokio::select! {
                    biased;
                    _ = wait_shutdown(&mut shutdown) => break,
                    _ = notified => continue,
                    _ = tokio::time::sleep(UPLOADER_IDLE_POLL) => continue,
                }
            }

            if !is_lease_valid() || store.role() != (StoreRole::Primary { term: upload_term }) {
                watermark.mark_fenced(store.fenced_term().max(upload_term));
                break;
            }

            // Perform synchronous S3 conditional PUTs off the Tokio worker thread, racing against
            // shutdown so a stalled S3 socket never blocks fencing or coordinator teardown.
            let fb = fallback_store.clone();
            let mut idx_for_blocking = cached_index.take();
            let mut upload_handle = tokio::task::spawn_blocking(move || {
                let res = fb.upload_batch(upload_term, &batch, &mut idx_for_blocking);
                (res, idx_for_blocking)
            });
            let upload_res = tokio::select! {
                biased;
                _ = wait_shutdown(&mut shutdown) => break,
                res = &mut upload_handle => res,
            };

            match upload_res {
                Ok((
                    Ok(S3WalUploadOutcome::Uploaded {
                        end_lsn,
                        max_commit_id,
                        frame_count,
                        ..
                    }),
                    updated_idx,
                )) => {
                    cached_index = updated_idx;
                    backoff = Duration::from_millis(25);
                    if !is_lease_valid()
                        || store.role() != (StoreRole::Primary { term: upload_term })
                    {
                        watermark.mark_fenced(store.fenced_term().max(upload_term));
                        break;
                    }
                    cursor_lsn = end_lsn;
                    watermark.record_uploaded(upload_term, end_lsn, max_commit_id, frame_count);
                }
                Ok((Ok(S3WalUploadOutcome::Fenced { sealed_by_term }), _)) => {
                    let ft = sealed_by_term.unwrap_or(upload_term);
                    tracing::warn!(
                        upload_term,
                        fenced_term = ft,
                        "s3-wal-fallback index sealed or conflicted; self-fencing primary"
                    );
                    on_fenced(ft);
                    break;
                }
                Ok((Err(e), updated_idx)) => {
                    cached_index = updated_idx;
                    tracing::warn!(
                        error = %e,
                        upload_term,
                        cursor_lsn,
                        "s3-wal-fallback upload failed; retrying while lease remains valid"
                    );
                    tokio::select! {
                        biased;
                        _ = wait_shutdown(&mut shutdown) => break,
                        _ = tokio::time::sleep(backoff) => {}
                    }
                    backoff = (backoff * 2).min(Duration::from_millis(500));
                }
                Err(join_err) => {
                    tracing::error!(error = %join_err, "s3-wal-fallback upload task panicked");
                    on_fenced(upload_term);
                    break;
                }
            }
        }
    })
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

fn sha256_hex(bytes: &[u8]) -> String {
    let digest = Sha256::digest(bytes);
    let mut out = String::with_capacity(64);
    for b in digest {
        use std::fmt::Write as _;
        let _ = write!(&mut out, "{b:02x}");
    }
    out
}

fn invalid_input(msg: impl Into<String>) -> io::Error {
    io::Error::new(io::ErrorKind::InvalidInput, msg.into())
}

fn invalid_data(msg: impl Into<String>) -> io::Error {
    io::Error::new(io::ErrorKind::InvalidData, msg.into())
}

fn fenced_err(fenced_term: u64) -> io::Error {
    io::Error::new(
        io::ErrorKind::PermissionDenied,
        format!("primary fenced at term {fenced_term}; S3 WAL durability wait aborted"),
    )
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

fn store_err_to_io(err: StoreError) -> io::Error {
    match err {
        StoreError::Fenced { .. } | StoreError::ReadOnly => {
            io::Error::new(io::ErrorKind::PermissionDenied, err.to_string())
        }
        StoreError::Io(e) => e,
        other => io::Error::other(other.to_string()),
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::tiering::InMemoryObjectStore;

    fn sample_frames(term: u64, start_lsn: u64, count: u64) -> Vec<WalFrame> {
        (0..count)
            .map(|i| WalFrame {
                term,
                lsn: start_lsn + i,
                commit_id: start_lsn + i,
                bytes: format!("wal-payload-{term}-{}", start_lsn + i).into_bytes(),
            })
            .collect()
    }

    #[test]
    fn segment_encode_decode_and_corruption_detection() {
        let frames = sample_frames(2, 10, 3);
        let encoded = encode_wal_segment(2, &frames).unwrap();
        let decoded = decode_wal_segment(&encoded).unwrap();
        assert_eq!(decoded.upload_term, 2);
        assert_eq!(decoded.start_lsn, 10);
        assert_eq!(decoded.end_lsn, 12);
        assert_eq!(decoded.frames, frames);

        // Flip a payload byte -> SHA-256 mismatch rejected.
        let mut corrupt = encoded.clone();
        corrupt[S3_WAL_HEADER_LEN + 2] ^= 0xFF;
        assert_eq!(
            decode_wal_segment(&corrupt).unwrap_err().kind(),
            io::ErrorKind::InvalidData
        );
    }

    #[test]
    fn seal_prevents_late_primary_upload_and_preserves_order() {
        let obj = Arc::new(InMemoryObjectStore::new());
        let fb = S3WalFallbackStore::new(obj, "prod", "cluster-1");
        let mut cached = None;

        let f1 = sample_frames(2, 11, 2);
        let r1 = fb.upload_batch(2, &f1, &mut cached).unwrap();
        assert!(matches!(
            r1,
            S3WalUploadOutcome::Uploaded {
                start_lsn: 11,
                end_lsn: 12,
                ..
            }
        ));

        let f2 = sample_frames(2, 13, 2);
        let r2 = fb.upload_batch(2, &f2, &mut cached).unwrap();
        assert!(matches!(
            r2,
            S3WalUploadOutcome::Uploaded {
                start_lsn: 13,
                end_lsn: 14,
                ..
            }
        ));

        // Promoting standby seals term 2 with sealed_by_term = 3.
        let sealed = fb.seal_and_list_segments(2, 3).unwrap();
        assert_eq!(sealed.len(), 2);
        assert_eq!(sealed[0].start_lsn, 11);
        assert_eq!(sealed[1].end_lsn, 14);

        // Late upload from partitioned term-2 primary is fenced!
        let f3 = sample_frames(2, 15, 1);
        let r3 = fb.upload_batch(2, &f3, &mut cached).unwrap();
        assert_eq!(
            r3,
            S3WalUploadOutcome::Fenced {
                sealed_by_term: Some(3)
            }
        );
    }

    #[test]
    fn retry_after_dropped_index_commit_response_recovers_without_fencing() {
        use crate::tiering::TierResult;
        use std::sync::atomic::AtomicBool;

        struct DropOnceAfterIndexCommit {
            inner: InMemoryObjectStore,
            drop_next_match: AtomicBool,
        }

        impl ObjectStore for DropOnceAfterIndexCommit {
            fn put_object(&self, key: &str, bytes: &[u8]) -> TierResult<()> {
                self.inner.put_object(key, bytes)
            }
            fn get_object(&self, key: &str) -> TierResult<Vec<u8>> {
                self.inner.get_object(key)
            }
            fn exists(&self, key: &str) -> TierResult<bool> {
                self.inner.exists(key)
            }
            fn get_object_with_etag(&self, key: &str) -> TierResult<Option<(Vec<u8>, String)>> {
                self.inner.get_object_with_etag(key)
            }
            fn put_object_if_none_match(
                &self,
                key: &str,
                data: &[u8],
            ) -> TierResult<CasPutOutcome> {
                self.inner.put_object_if_none_match(key, data)
            }
            fn put_object_if_match(
                &self,
                key: &str,
                data: &[u8],
                expected_etag: &str,
            ) -> TierResult<CasPutOutcome> {
                let res = self.inner.put_object_if_match(key, data, expected_etag)?;
                if key.ends_with("/index.json")
                    && self.drop_next_match.swap(false, Ordering::AcqRel)
                {
                    return Err(TierError::Io(io::Error::new(
                        io::ErrorKind::ConnectionReset,
                        "simulated TCP drop after S3 commit",
                    )));
                }
                Ok(res)
            }
        }

        let obj = Arc::new(DropOnceAfterIndexCommit {
            inner: InMemoryObjectStore::new(),
            drop_next_match: AtomicBool::new(true),
        });
        let fb = S3WalFallbackStore::new(obj, "prod", "cluster-retry");
        let mut cached = None;

        // First batch succeeds normally and populates `cached`.
        let b1 = sample_frames(2, 1, 2);
        assert!(matches!(
            fb.upload_batch(2, &b1, &mut cached).unwrap(),
            S3WalUploadOutcome::Uploaded { end_lsn: 2, .. }
        ));

        // Second batch commits on S3, then TCP drops before response reaches client.
        let b2 = sample_frames(2, 3, 2); // LSN 3..=4
        let err = fb.upload_batch(2, &b2, &mut cached).unwrap_err();
        assert_eq!(err.kind(), io::ErrorKind::ConnectionReset);

        // Retry with an extra frame joined (LSN 3..=5): must recognize LSN 3..=4 already
        // committed with identical prefix bytes, advance cursor to 4 without fencing, and then
        // upload LSN 5 cleanly!
        let b2_plus = sample_frames(2, 3, 3); // LSN 3..=5
        let retry_res = fb.upload_batch(2, &b2_plus, &mut cached).unwrap();
        assert!(
            matches!(
                retry_res,
                S3WalUploadOutcome::Uploaded {
                    start_lsn: 3,
                    end_lsn: 4,
                    ..
                }
            ),
            "expected idempotent prefix recovery without fencing, got {retry_res:?}"
        );

        let b3 = sample_frames(2, 5, 1);
        assert!(matches!(
            fb.upload_batch(2, &b3, &mut cached).unwrap(),
            S3WalUploadOutcome::Uploaded { end_lsn: 5, .. }
        ));
    }
}
