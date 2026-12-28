//! Offline integrity verification for a local KvistDB data directory (`kvistdb verify`).
//!
//! Opens files strictly read-only and takes non-blocking shared locks on existing lock files so it
//! never mutates on-disk state and refuses to run against a directory held by a live process.

use std::fs::{File, OpenOptions, TryLockError};
use std::io::{self, Write};
use std::path::Path;

use kvist_store::page::{PAGE_SIZE, checksum64_prefix16, checksum64_prefix24};
use kvist_store::superblock::{SUPERBLOCK_A_PAGE, SUPERBLOCK_B_PAGE, Superblock};
use kvist_store::wal::{
    WAL_HEADER_SIZE, WAL_HEADER_SIZE_V2, WAL_MAGIC, WAL_MAGIC_V2, decode_wal_op,
};
use kvist_store::{KvistStore, OsFileIo, StorageIo, StoreConfig};
use serde::Serialize;

const DATA_FILE: &str = "kvist.data";
const WAL_FILE: &str = "kvist.wal";
const LOCK_FILES: [&str; 2] = ["kvistdb.lock", "kvist.lock"];

/// Summary of an offline integrity check.
#[derive(Debug, Clone, PartialEq, Eq, Serialize)]
pub struct VerifyReport {
    pub ok: bool,
    pub branches: usize,
    pub commits: usize,
    pub pages_checked: usize,
    pub errors: Vec<String>,
}

/// Verify a local KvistDB data directory without mutating it.
///
/// Returns `Err` when verification cannot run (missing directory, missing `kvist.data`, or the
/// directory is locked by a running process). Any on-disk corruption is reported inside
/// `VerifyReport` with `ok = false`.
pub fn verify_dir(data_dir: &Path) -> Result<VerifyReport, String> {
    if !data_dir.is_dir() {
        return Err(format!(
            "data directory does not exist: {}",
            data_dir.display()
        ));
    }
    let data_path = data_dir.join(DATA_FILE);
    if !data_path.is_file() {
        return Err(format!("no {DATA_FILE} found in {}", data_dir.display()));
    }

    // Hold shared locks on any existing lock files for the duration of the check so we fail
    // cleanly if a server or embedded writer is running, and block one from starting mid-verify.
    let _locks = acquire_read_locks(data_dir)?;

    let mut errors = Vec::new();
    let (latest_sb, superblocks_checked) = check_superblocks(&data_path, &mut errors)?;

    let mut branches = 0usize;
    let mut commits = 0usize;
    let mut pages_checked = superblocks_checked;

    if let Some(sb) = &latest_sb {
        let wal_path = data_dir.join(WAL_FILE);
        if wal_path.exists() {
            check_wal(&wal_path, sb.wal_checkpoint_lsn, sb.term, &mut errors)?;
        }

        let config = StoreConfig {
            cache_pages: Some(1024),
            background_checkpoints: false,
            ..StoreConfig::default()
        };
        match KvistStore::open_read_only(data_dir, config) {
            Ok(store) => {
                let stats = store.stats();
                branches = stats.branches;
                commits = stats.commits;
                match store.audit() {
                    Ok(audit) => {
                        pages_checked += audit.live + audit.old_metadata + audit.leaked.len();
                        if !audit.leaked.is_empty() {
                            let sample: Vec<String> = audit
                                .leaked
                                .iter()
                                .take(8)
                                .map(ToString::to_string)
                                .collect();
                            let more = if audit.leaked.len() > 8 { ", ..." } else { "" };
                            errors.push(format!(
                                "found {} leaked page(s): [{}{more}]",
                                audit.leaked.len(),
                                sample.join(", ")
                            ));
                        }
                    }
                    Err(e) => errors.push(format!("store audit failed: {e}")),
                }
            }
            Err(e) => errors.push(format!("failed to open store: {e}")),
        }
    }

    Ok(VerifyReport {
        ok: errors.is_empty(),
        branches,
        commits,
        pages_checked,
        errors,
    })
}

/// Run `kvistdb verify`, print the report as text or JSON, and return the exit code (0 or 1).
pub fn run_verify(data_dir: &Path, json: bool, out: &mut dyn Write) -> Result<u8, String> {
    let report = verify_dir(data_dir)?;
    if json {
        let encoded = serde_json::to_string(&report).map_err(|e| e.to_string())?;
        writeln!(out, "{encoded}").map_err(|e| e.to_string())?;
    } else {
        writeln!(out, "{}", describe(&report, data_dir)).map_err(|e| e.to_string())?;
    }
    Ok(u8::from(!report.ok))
}

fn acquire_read_locks(data_dir: &Path) -> Result<Vec<File>, String> {
    let mut held = Vec::new();
    for name in LOCK_FILES {
        let path = data_dir.join(name);
        let file = match OpenOptions::new().read(true).open(&path) {
            Ok(file) => file,
            Err(e) if e.kind() == io::ErrorKind::NotFound => continue,
            Err(e) => {
                return Err(format!("cannot open lock file {}: {e}", path.display()));
            }
        };
        match file.try_lock_shared() {
            Ok(()) => held.push(file),
            Err(TryLockError::WouldBlock) => {
                return Err(format!(
                    "data directory {} is locked by a running process; stop it before verifying",
                    data_dir.display()
                ));
            }
            Err(TryLockError::Error(e)) if e.kind() == io::ErrorKind::Unsupported => {
                held.push(file);
            }
            Err(TryLockError::Error(e)) => {
                return Err(format!("cannot lock {}: {e}", path.display()));
            }
        }
    }
    Ok(held)
}

fn check_superblocks(
    data_path: &Path,
    errors: &mut Vec<String>,
) -> Result<(Option<Superblock>, usize), String> {
    let data_io = OsFileIo::open_read_only(data_path)
        .map_err(|e| format!("cannot open {}: {e}", data_path.display()))?;
    let data_len = data_io
        .len()
        .map_err(|e| format!("cannot stat {}: {e}", data_path.display()))?;
    if data_len == 0 {
        errors.push(format!("{DATA_FILE} is empty (0 bytes)"));
        return Ok((None, 0));
    }
    let min_len = (SUPERBLOCK_B_PAGE + 1) * PAGE_SIZE as u64;
    if data_len < min_len {
        errors.push(format!(
            "{DATA_FILE} is truncated ({data_len} bytes; expected at least {min_len} bytes)"
        ));
    }

    let mut valid = Vec::new();
    let mut checked = 0usize;
    for (slot, pid) in [("A", SUPERBLOCK_A_PAGE), ("B", SUPERBLOCK_B_PAGE)] {
        let offset = pid * PAGE_SIZE as u64;
        if data_len < offset + PAGE_SIZE as u64 {
            continue;
        }
        let mut buf = [0u8; PAGE_SIZE];
        let n = data_io
            .read_at(offset, &mut buf)
            .map_err(|e| format!("cannot read superblock {slot} (page {pid}): {e}"))?;
        checked += 1;
        if n < PAGE_SIZE {
            errors.push(format!("superblock {slot} (page {pid}) is truncated"));
            continue;
        }
        match Superblock::decode(&buf) {
            Ok(sb) => valid.push(sb),
            Err(e) => errors.push(format!("superblock {slot} (page {pid}) is corrupt: {e}")),
        }
    }

    let latest = valid.into_iter().max_by_key(|sb| sb.generation);
    Ok((latest, checked))
}

fn check_wal(
    wal_path: &Path,
    checkpoint_lsn: u64,
    superblock_term: u64,
    errors: &mut Vec<String>,
) -> Result<(), String> {
    let wal_io = OsFileIo::open_read_only(wal_path)
        .map_err(|e| format!("cannot open {}: {e}", wal_path.display()))?;
    let file_len = wal_io
        .len()
        .map_err(|e| format!("cannot stat {}: {e}", wal_path.display()))?;
    if file_len == 0 {
        return Ok(());
    }

    let mut offset = 0u64;
    let mut last_lsn: Option<u64> = None;
    let mut last_active_term: u64 = 0;
    let mut payload = Vec::new();
    while offset < file_len {
        let remaining = file_len - offset;
        if remaining < WAL_HEADER_SIZE as u64 {
            let mut tail = vec![0u8; remaining as usize];
            let n = wal_io
                .read_at(offset, &mut tail)
                .map_err(|e| format!("cannot read {WAL_FILE} at offset {offset}: {e}"))?;
            if (offset == 0 || checkpoint_lsn == 0) && tail[..n].iter().any(|&b| b != 0) {
                errors.push(format!(
                    "{WAL_FILE} is truncated at offset {offset} ({n} bytes, header requires {WAL_HEADER_SIZE})"
                ));
            }
            break;
        }

        let mut hdr_v2 = [0u8; WAL_HEADER_SIZE_V2];
        let n = wal_io
            .read_at(offset, &mut hdr_v2[..WAL_HEADER_SIZE])
            .map_err(|e| format!("cannot read {WAL_FILE} header at offset {offset}: {e}"))?;
        if n < WAL_HEADER_SIZE {
            errors.push(format!(
                "{WAL_FILE} short read at offset {offset} ({n} of {WAL_HEADER_SIZE} bytes)"
            ));
            break;
        }
        let is_v2 = if hdr_v2[0..4] == WAL_MAGIC {
            false
        } else if hdr_v2[0..4] == WAL_MAGIC_V2 {
            true
        } else {
            // A blank WAL after `reset_after_checkpoint` starts with 24 zero bytes, and
            // preallocated space after the last active record is also zero. Recycled bytes from
            // before a checkpoint can only exist once `checkpoint_lsn > 0`.
            if (offset == 0 || checkpoint_lsn == 0)
                && hdr_v2[..WAL_HEADER_SIZE].iter().any(|&b| b != 0)
            {
                errors.push(format!(
                    "{WAL_FILE} has corrupt header at offset {offset}: invalid magic"
                ));
            }
            break;
        };

        let hdr_size = if is_v2 {
            if remaining < WAL_HEADER_SIZE_V2 as u64 {
                errors.push(format!(
                    "{WAL_FILE} is truncated at offset {offset} ({remaining} bytes, v2 header requires {WAL_HEADER_SIZE_V2})"
                ));
                break;
            }
            let extra = wal_io
                .read_at(
                    offset + WAL_HEADER_SIZE as u64,
                    &mut hdr_v2[WAL_HEADER_SIZE..WAL_HEADER_SIZE_V2],
                )
                .map_err(|e| format!("cannot read {WAL_FILE} v2 header at offset {offset}: {e}"))?;
            if extra < WAL_HEADER_SIZE_V2 - WAL_HEADER_SIZE {
                errors.push(format!(
                    "{WAL_FILE} short read at offset {offset} ({} of {WAL_HEADER_SIZE_V2} bytes)",
                    WAL_HEADER_SIZE + extra
                ));
                break;
            }
            WAL_HEADER_SIZE_V2
        } else {
            WAL_HEADER_SIZE
        };

        let payload_len = u32::from_le_bytes(hdr_v2[4..8].try_into().unwrap()) as usize;
        let lsn = u64::from_le_bytes(hdr_v2[8..16].try_into().unwrap());
        let (term, stored_csum) = if is_v2 {
            (
                u64::from_le_bytes(hdr_v2[16..24].try_into().unwrap()),
                u64::from_le_bytes(hdr_v2[24..32].try_into().unwrap()),
            )
        } else {
            (0u64, u64::from_le_bytes(hdr_v2[16..24].try_into().unwrap()))
        };

        let mut recycled_boundary = false;
        if let Some(last) = last_lsn {
            if lsn <= last {
                // Only an intact pre-checkpoint record can legitimately sit after the active log
                // in a recycled WAL file. Any LSN == 0, any LSN > checkpoint_lsn, or any record
                // with a bad checksum is corruption rather than a recycled tail.
                if checkpoint_lsn > 0 && (1..=checkpoint_lsn).contains(&lsn) {
                    recycled_boundary = true;
                } else {
                    errors.push(format!(
                        "{WAL_FILE} has non-contiguous LSN {lsn} after {last} at offset {offset}"
                    ));
                    break;
                }
            } else {
                let is_expected = lsn == last + 1 || (lsn > last && lsn <= checkpoint_lsn + 1);
                if !is_expected {
                    errors.push(format!(
                        "{WAL_FILE} has non-contiguous LSN {lsn} after {last} at offset {offset}"
                    ));
                    break;
                }
            }
        } else if lsn == 0 {
            errors.push(format!("{WAL_FILE} has invalid LSN 0 at offset {offset}"));
            break;
        } else if lsn > checkpoint_lsn + 1 {
            errors.push(format!(
                "{WAL_FILE} starts at LSN {lsn}, skipping past checkpoint LSN {checkpoint_lsn}"
            ));
            break;
        }

        let Some(rec_len) = (hdr_size as u64).checked_add(payload_len as u64) else {
            errors.push(format!(
                "{WAL_FILE} record at offset {offset} (LSN {lsn}) has overflowing length"
            ));
            break;
        };
        if offset.saturating_add(rec_len) > file_len {
            if !recycled_boundary && (lsn > checkpoint_lsn || last_lsn.is_none()) {
                errors.push(format!(
                    "{WAL_FILE} record at offset {offset} (LSN {lsn}) is truncated \
                     (needs {rec_len} bytes, {remaining} available)"
                ));
            }
            break;
        }

        payload.resize(payload_len, 0);
        let n = wal_io
            .read_at(offset + hdr_size as u64, &mut payload)
            .map_err(|e| format!("cannot read {WAL_FILE} payload at offset {offset}: {e}"))?;
        if n < payload_len {
            if !recycled_boundary {
                errors.push(format!(
                    "{WAL_FILE} record at offset {offset} (LSN {lsn}) ended early \
                     ({n} of {payload_len} bytes)"
                ));
            }
            break;
        }

        let computed = if is_v2 {
            let hdr24: [u8; 24] = hdr_v2[0..24].try_into().unwrap();
            checksum64_prefix24(&hdr24, &payload)
        } else {
            let hdr16: [u8; 16] = hdr_v2[0..16].try_into().unwrap();
            checksum64_prefix16(&hdr16, &payload)
        };
        if computed != stored_csum {
            errors.push(format!(
                "{WAL_FILE} checksum mismatch at offset {offset} \
                 (LSN {lsn}: stored {stored_csum:#018x}, computed {computed:#018x})"
            ));
            break;
        }
        if recycled_boundary {
            break;
        }
        if lsn > checkpoint_lsn {
            if term < last_active_term {
                errors.push(format!(
                    "{WAL_FILE} regressed term from {last_active_term} to {term} at offset {offset} (LSN {lsn})"
                ));
                break;
            }
            if term > superblock_term {
                errors.push(format!(
                    "{WAL_FILE} record at offset {offset} (LSN {lsn}) has term {term} > superblock term {superblock_term}"
                ));
                break;
            }
            last_active_term = term;
        }
        if let Err(e) = decode_wal_op(&payload)
            && lsn > checkpoint_lsn
        {
            errors.push(format!(
                "{WAL_FILE} corrupt payload at offset {offset} (LSN {lsn}): {e}"
            ));
            break;
        }

        last_lsn = Some(lsn);
        offset += rec_len;
    }

    Ok(())
}

fn describe(report: &VerifyReport, data_dir: &Path) -> String {
    let plural = |n: usize, one: &str, many: &str| {
        if n == 1 {
            format!("{n} {one}")
        } else {
            format!("{n} {many}")
        }
    };
    let counts = format!(
        "{}, {}, {} checked",
        plural(report.branches, "branch", "branches"),
        plural(report.commits, "commit", "commits"),
        plural(report.pages_checked, "page", "pages"),
    );
    if report.ok {
        return format!("OK: {} ({counts})", data_dir.display());
    }
    let mut lines = vec![format!(
        "FAILED: {} ({}; {counts})",
        data_dir.display(),
        plural(report.errors.len(), "error", "errors")
    )];
    for err in &report.errors {
        lines.push(format!("  - {err}"));
    }
    lines.join("\n")
}
