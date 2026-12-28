//! Test branch, never merge: when each commit did what, and variants of the writeback.

use std::sync::OnceLock;
use std::sync::atomic::{AtomicBool, Ordering};
use std::time::Instant;

use parking_lot::Mutex;

/// Microseconds with a fraction would do, but nanoseconds are what we get.
pub fn now() -> u64 {
    static START: OnceLock<Instant> = OnceLock::new();
    START.get_or_init(Instant::now).elapsed().as_nanos() as u64
}

/// asked for the lock, got it, checked, applied, in the log buffer, lock free, after throttle, awake
pub static COMMITS: Mutex<Vec<(u64, [u64; 8])>> = Mutex::new(Vec::new());
/// Last LSN, picked up, written, synced.
pub static LOG: Mutex<Vec<[u64; 4]>> = Mutex::new(Vec::new());
/// Start, written, synced, pages.
pub static DATA: Mutex<Vec<[u64; 4]>> = Mutex::new(Vec::new());
/// Run a checkpoint in the background after the next commit. For `<path>.checkpoint`.
pub static CHECKPOINT: AtomicBool = AtomicBool::new(false);

pub fn setting(name: &str, default: usize) -> usize {
    std::env::var(name)
        .ok()
        .and_then(|v| v.parse().ok())
        .unwrap_or(default)
}

/// Pages for each sync of the writeback.
pub fn sync_pages() -> usize {
    static N: OnceLock<usize> = OnceLock::new();
    *N.get_or_init(|| setting("KVIST_TEST_SYNC_PAGES", usize::MAX).max(1))
}

/// Changed pages that start the writeback. As many as in one sync, if not set.
pub fn due_pages() -> usize {
    static N: OnceLock<usize> = OnceLock::new();
    *N.get_or_init(|| setting("KVIST_TEST_DUE_PAGES", sync_pages()).max(1))
}

/// Let waiting writers go on after each sync, not only after the last one.
pub fn wake_after_each_sync() -> bool {
    static N: OnceLock<usize> = OnceLock::new();
    *N.get_or_init(|| setting("KVIST_TEST_WAKE", 0)) > 0
}

/// Have the kernel start writing after this many bytes, or never.
pub fn hint_bytes() -> usize {
    static N: OnceLock<usize> = OnceLock::new();
    *N.get_or_init(|| setting("KVIST_TEST_HINT_KB", 0) * 1024)
}

/// `KVIST_TIMES` is a path. Whenever `<path>.go` exists, write everything so far to `<path>`.
pub fn start() {
    static ONCE: OnceLock<()> = OnceLock::new();
    let Ok(path) = std::env::var("KVIST_TIMES") else {
        return;
    };
    ONCE.get_or_init(|| {
        now();
        std::thread::spawn(move || {
            let go = format!("{path}.go");
            loop {
                std::thread::sleep(std::time::Duration::from_millis(50));
                if std::fs::remove_file(format!("{path}.checkpoint")).is_ok() {
                    CHECKPOINT.store(true, Ordering::Relaxed);
                }
                if !std::path::Path::new(&go).exists() {
                    continue;
                }
                let (c, l, d) = (
                    std::mem::take(&mut *COMMITS.lock()),
                    std::mem::take(&mut *LOG.lock()),
                    std::mem::take(&mut *DATA.lock()),
                );
                let mut out = Vec::new();
                for (lsn, t) in c {
                    line(&mut out, 'c', &[&[lsn], &t[..]].concat());
                }
                l.iter().for_each(|r| line(&mut out, 'l', r));
                d.iter().for_each(|r| line(&mut out, 'd', r));
                std::fs::write(&path, out).expect("KVIST_TIMES");
                std::fs::remove_file(&go).expect("KVIST_TIMES");
            }
        });
    });
}

fn line(out: &mut Vec<u8>, kind: char, values: &[u64]) {
    use std::io::Write;
    write!(out, "{kind}").unwrap();
    values.iter().for_each(|v| write!(out, " {v}").unwrap());
    out.push(b'\n');
}
