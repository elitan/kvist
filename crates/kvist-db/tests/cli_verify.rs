//! Integration tests for `kvistdb verify` offline integrity checking.

mod common;

use std::collections::BTreeSet;
use std::fs::OpenOptions;
use std::io::{Read, Seek, SeekFrom, Write};
use std::path::Path;
use std::process::Command;

use common::BIN;
use kvist_db::cli::verify_dir;
use kvist_db::{KvistDb, PAGE_SIZE};
use kvist_store::page::{Page, PageKind};
use kvist_store::wal::WAL_HEADER_SIZE;
use kvist_store::{FIRST_DATA_PAGE, OsFileIo, StorageIo};
use serde_json::Value;
use tempfile::tempdir;

fn seed_database(dir: &Path, checkpoint: bool, extra_wal_write: bool) {
    let db = KvistDb::open(dir).unwrap();
    db.execute(
        "CREATE TABLE items (id INT PRIMARY KEY, body TEXT);
         INSERT INTO items VALUES (1, 'alpha'), (2, 'beta');",
    )
    .unwrap();
    // Include an overflow value (> 4KB) so overflow-chain verification is exercised too.
    let big = "x".repeat(10_000);
    db.execute(&format!("INSERT INTO items VALUES (3, '{big}');"))
        .unwrap();
    db.create_branch("dev", "main").unwrap();
    db.execute_on("dev", "INSERT INTO items VALUES (4, 'dev-only');")
        .unwrap();
    if checkpoint {
        db.checkpoint().unwrap();
    }
    if extra_wal_write {
        db.execute("INSERT INTO items VALUES (5, 'wal-record');")
            .unwrap();
    }
}

fn flip_byte(path: &Path, offset: u64) {
    let mut file = OpenOptions::new()
        .read(true)
        .write(true)
        .open(path)
        .unwrap();
    file.seek(SeekFrom::Start(offset)).unwrap();
    let mut byte = [0u8; 1];
    file.read_exact(&mut byte).unwrap();
    byte[0] ^= 0xFF;
    file.seek(SeekFrom::Start(offset)).unwrap();
    file.write_all(&byte).unwrap();
    file.sync_all().unwrap();
}

fn dir_entries(dir: &Path) -> BTreeSet<String> {
    std::fs::read_dir(dir)
        .unwrap()
        .map(|e| e.unwrap().file_name().to_string_lossy().into_owned())
        .collect()
}

#[test]
fn verify_valid_database_text_and_json_is_read_only() {
    let dir = tempdir().unwrap();
    seed_database(dir.path(), true, true);

    let data_before = std::fs::read(dir.path().join("kvist.data")).unwrap();
    let wal_before = std::fs::read(dir.path().join("kvist.wal")).unwrap();
    let entries_before = dir_entries(dir.path());

    // Text mode via --data-dir
    let text = Command::new(BIN)
        .args(["verify", "--data-dir"])
        .arg(dir.path())
        .output()
        .unwrap();
    let stdout = String::from_utf8(text.stdout).unwrap();
    let stderr = String::from_utf8(text.stderr).unwrap();
    assert!(
        text.status.success(),
        "expected exit 0, stdout={stdout:?}, stderr={stderr:?}"
    );
    assert!(stdout.starts_with("OK:"), "{stdout:?}");
    assert!(stdout.contains("2 branches"), "{stdout:?}");

    // JSON mode via KVIST_DATA_DIR
    let json_out = Command::new(BIN)
        .args(["verify", "--json"])
        .env("KVIST_DATA_DIR", dir.path())
        .output()
        .unwrap();
    let stdout = String::from_utf8(json_out.stdout).unwrap();
    let stderr = String::from_utf8(json_out.stderr).unwrap();
    assert!(
        json_out.status.success(),
        "expected exit 0, stdout={stdout:?}, stderr={stderr:?}"
    );
    let report: Value = serde_json::from_str(stdout.trim()).unwrap();
    assert_eq!(report["ok"], Value::Bool(true));
    assert_eq!(report["branches"], Value::from(2));
    assert!(report["commits"].as_u64().unwrap() >= 3);
    assert!(report["pages_checked"].as_u64().unwrap() >= 4);
    assert_eq!(report["errors"].as_array().unwrap().len(), 0);

    // Must not mutate data, WAL, or create extra files.
    assert_eq!(
        std::fs::read(dir.path().join("kvist.data")).unwrap(),
        data_before
    );
    assert_eq!(
        std::fs::read(dir.path().join("kvist.wal")).unwrap(),
        wal_before
    );
    assert_eq!(dir_entries(dir.path()), entries_before);
}

/// Checkpoints use the pages of older metadata again, and a restart forgets some of these pages.
#[test]
fn verify_accepts_reused_metadata_pages() {
    let dir = tempdir().unwrap();
    seed_database(dir.path(), true, false);
    let size = || {
        let data = std::fs::metadata(dir.path().join("kvist.data")).unwrap();
        data.len() / PAGE_SIZE as u64
    };
    for _ in 0..5 {
        let db = KvistDb::open(dir.path()).unwrap();
        let mut before = 0;
        for i in 0..30 {
            if i == 5 {
                before = size();
            }
            db.execute("UPDATE items SET body = 'gamma' WHERE id = 1;")
                .unwrap();
            db.checkpoint().unwrap();

            // What a crash at this moment leaves, also with commits after the checkpoint.
            if i % 10 == 9 {
                db.execute("UPDATE items SET body = 'delta' WHERE id = 2;")
                    .unwrap();
                let crashed = tempdir().unwrap();
                for file in ["kvist.data", "kvist.wal"] {
                    std::fs::copy(dir.path().join(file), crashed.path().join(file)).unwrap();
                }
                let report = verify_dir(crashed.path()).unwrap();
                assert!(report.ok, "after {i} checkpoints: {:?}", report.errors);
            }
        }
        // An update takes a page. Without the reuse, each of the 25 checkpoints takes one as well.
        let grown = size() - before;
        assert!(grown < 40, "{grown} pages");
        drop(db);
        let report = verify_dir(dir.path()).unwrap();
        assert!(report.ok, "{:?}", report.errors);
    }
}

#[test]
fn verify_detects_bit_flipped_data_page() {
    let dir = tempdir().unwrap();
    seed_database(dir.path(), true, false);

    // Locate a live B+Tree leaf page in `kvist.data` and flip a byte inside it.
    let data_path = dir.path().join("kvist.data");
    let data_io = OsFileIo::open_read_only(&data_path).unwrap();
    let total_pages = data_io.len().unwrap() / PAGE_SIZE as u64;
    let leaf_pid = (FIRST_DATA_PAGE..total_pages)
        .find(|&pid| {
            let mut buf = [0u8; PAGE_SIZE];
            data_io
                .read_at(pid * PAGE_SIZE as u64, &mut buf)
                .ok()
                .filter(|&n| n == PAGE_SIZE)
                .and_then(|_| Page::from_bytes(pid, buf).ok())
                .is_some_and(|p| p.kind() == PageKind::Leaf)
        })
        .expect("seeded database must contain at least one B+Tree leaf page");
    drop(data_io);
    flip_byte(&data_path, leaf_pid * PAGE_SIZE as u64 + 128);

    let text = Command::new(BIN)
        .args(["verify", "--data-dir"])
        .arg(dir.path())
        .output()
        .unwrap();
    let stdout = String::from_utf8(text.stdout).unwrap();
    assert!(!text.status.success(), "expected non-zero exit: {stdout:?}");
    assert!(stdout.starts_with("FAILED:"), "{stdout:?}");
    assert!(
        stdout.to_lowercase().contains("corrupt") || stdout.to_lowercase().contains("checksum"),
        "expected clear corruption diagnostic, got: {stdout:?}"
    );

    let json_out = Command::new(BIN)
        .args(["verify", "--data-dir"])
        .arg(dir.path())
        .arg("--json")
        .output()
        .unwrap();
    let stdout = String::from_utf8(json_out.stdout).unwrap();
    assert!(
        !json_out.status.success(),
        "expected non-zero exit: {stdout:?}"
    );
    let report: Value = serde_json::from_str(stdout.trim()).unwrap();
    assert_eq!(report["ok"], Value::Bool(false));
    assert!(!report["errors"].as_array().unwrap().is_empty());
}

#[test]
fn verify_detects_bit_flipped_superblock() {
    let dir = tempdir().unwrap();
    seed_database(dir.path(), true, false);

    // Flip a byte inside superblock A (page 1).
    flip_byte(&dir.path().join("kvist.data"), (PAGE_SIZE + 20) as u64);

    let json_out = Command::new(BIN)
        .args(["verify", "--data-dir"])
        .arg(dir.path())
        .arg("--json")
        .output()
        .unwrap();
    let stdout = String::from_utf8(json_out.stdout).unwrap();
    assert!(
        !json_out.status.success(),
        "expected non-zero exit: {stdout:?}"
    );
    let report: Value = serde_json::from_str(stdout.trim()).unwrap();
    assert_eq!(report["ok"], Value::Bool(false));
    let errors: Vec<&str> = report["errors"]
        .as_array()
        .unwrap()
        .iter()
        .map(|v| v.as_str().unwrap())
        .collect();
    assert!(
        errors.iter().any(|e| e.contains("superblock A")),
        "expected superblock A diagnostic, got: {errors:?}"
    );
}

#[test]
fn verify_detects_corrupted_wal_checksum() {
    let dir = tempdir().unwrap();
    seed_database(dir.path(), false, true);

    // Flip a byte inside the first WAL record's payload (right past the 24-byte header).
    flip_byte(&dir.path().join("kvist.wal"), 24);

    let json_out = Command::new(BIN)
        .args(["verify", "--data-dir"])
        .arg(dir.path())
        .arg("--json")
        .output()
        .unwrap();
    let stdout = String::from_utf8(json_out.stdout).unwrap();
    assert!(
        !json_out.status.success(),
        "expected non-zero exit: {stdout:?}"
    );
    let report: Value = serde_json::from_str(stdout.trim()).unwrap();
    assert_eq!(report["ok"], Value::Bool(false));
    let errors: Vec<&str> = report["errors"]
        .as_array()
        .unwrap()
        .iter()
        .map(|v| v.as_str().unwrap())
        .collect();
    assert!(
        errors
            .iter()
            .any(|e| e.contains("kvist.wal") && e.contains("checksum")),
        "expected WAL checksum diagnostic, got: {errors:?}"
    );
}

#[test]
fn verify_refuses_active_locked_data_dir() {
    let dir = tempdir().unwrap();
    let db = KvistDb::open(dir.path()).unwrap();
    db.execute("CREATE TABLE t (id INT PRIMARY KEY); INSERT INTO t VALUES (1);")
        .unwrap();

    let out = Command::new(BIN)
        .args(["verify", "--data-dir"])
        .arg(dir.path())
        .output()
        .unwrap();
    let stderr = String::from_utf8(out.stderr).unwrap();
    assert!(
        !out.status.success(),
        "verify must fail while a live store holds the lock"
    );
    assert!(
        stderr.contains("locked"),
        "expected lock diagnostic on stderr, got: {stderr:?}"
    );

    drop(db);

    let ok = Command::new(BIN)
        .args(["verify", "--data-dir"])
        .arg(dir.path())
        .output()
        .unwrap();
    assert!(
        ok.status.success(),
        "verify should succeed after store closes: {}",
        String::from_utf8_lossy(&ok.stderr)
    );
}

#[test]
fn verify_fails_cleanly_on_missing_dir_without_creating_it() {
    let parent = tempdir().unwrap();
    let missing = parent.path().join("does-not-exist");

    let out = Command::new(BIN)
        .args(["verify", "--data-dir"])
        .arg(&missing)
        .arg("--json")
        .output()
        .unwrap();
    assert!(!out.status.success());
    let stderr = String::from_utf8(out.stderr).unwrap();
    let err_json: Value = serde_json::from_str(stderr.trim()).unwrap();
    assert!(
        err_json["error"]
            .as_str()
            .is_some_and(|e| e.contains("does not exist")),
        "expected JSON error on stderr, got: {stderr:?}"
    );
    assert!(
        !missing.exists(),
        "verify must not create a missing data directory"
    );
}

#[test]
fn verify_detects_wal_lsn_regression() {
    let dir = tempdir().unwrap();
    seed_database(dir.path(), false, true);

    // Locate the second WAL record and lower its LSN to 1 (simulating an LSN bit-flip).
    let wal_path = dir.path().join("kvist.wal");
    let mut wal = std::fs::read(&wal_path).unwrap();
    let first_payload_len = u32::from_le_bytes(wal[4..8].try_into().unwrap()) as usize;
    let second_off = WAL_HEADER_SIZE + first_payload_len;
    assert!(wal.len() > second_off + WAL_HEADER_SIZE);
    wal[second_off + 8..second_off + 16].copy_from_slice(&1u64.to_le_bytes());
    std::fs::write(&wal_path, &wal).unwrap();

    let json_out = Command::new(BIN)
        .args(["verify", "--data-dir"])
        .arg(dir.path())
        .arg("--json")
        .output()
        .unwrap();
    let stdout = String::from_utf8(json_out.stdout).unwrap();
    assert!(
        !json_out.status.success(),
        "verify must reject WAL LSN regression: {stdout:?}"
    );
    let report: Value = serde_json::from_str(stdout.trim()).unwrap();
    assert_eq!(report["ok"], Value::Bool(false));
    let errors: Vec<&str> = report["errors"]
        .as_array()
        .unwrap()
        .iter()
        .map(|v| v.as_str().unwrap())
        .collect();
    assert!(
        errors.iter().any(|e| e.contains("non-contiguous LSN")),
        "expected non-contiguous LSN diagnostic, got: {errors:?}"
    );
}

#[test]
fn verify_detects_empty_and_truncated_data_file() {
    let dir = tempdir().unwrap();
    let data_path = dir.path().join("kvist.data");
    std::fs::write(&data_path, b"").unwrap();

    let empty = Command::new(BIN)
        .args(["verify", "--data-dir"])
        .arg(dir.path())
        .arg("--json")
        .output()
        .unwrap();
    assert!(!empty.status.success());
    let report: Value =
        serde_json::from_str(String::from_utf8(empty.stdout).unwrap().trim()).unwrap();
    assert_eq!(report["ok"], Value::Bool(false));
    assert!(
        report["errors"]
            .as_array()
            .unwrap()
            .iter()
            .any(|e| e.as_str().is_some_and(|s| s.contains("empty")))
    );

    std::fs::write(&data_path, vec![0xABu8; 100]).unwrap();
    let truncated = Command::new(BIN)
        .args(["verify", "--data-dir"])
        .arg(dir.path())
        .arg("--json")
        .output()
        .unwrap();
    assert!(!truncated.status.success());
    let report: Value =
        serde_json::from_str(String::from_utf8(truncated.stdout).unwrap().trim()).unwrap();
    assert_eq!(report["ok"], Value::Bool(false));
    assert!(
        report["errors"]
            .as_array()
            .unwrap()
            .iter()
            .any(|e| e.as_str().is_some_and(|s| s.contains("truncated")))
    );
}

#[test]
fn verify_refuses_running_server_kvistdb_lock() {
    let dir = tempdir().unwrap();
    seed_database(dir.path(), true, false);

    // Hold an exclusive flock on `kvistdb.lock`, matching a live standalone server.
    let lock_file = OpenOptions::new()
        .create(true)
        .read(true)
        .write(true)
        .truncate(false)
        .open(dir.path().join("kvistdb.lock"))
        .unwrap();
    lock_file.try_lock().unwrap();

    let out = Command::new(BIN)
        .args(["verify", "--data-dir"])
        .arg(dir.path())
        .arg("--json")
        .output()
        .unwrap();
    assert!(!out.status.success());
    let stderr = String::from_utf8(out.stderr).unwrap();
    let err_json: Value = serde_json::from_str(stderr.trim()).unwrap();
    assert!(
        err_json["error"]
            .as_str()
            .is_some_and(|e| e.contains("locked")),
        "expected JSON lock diagnostic on stderr, got: {stderr:?}"
    );
    drop(lock_file);
}
