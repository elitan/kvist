use std::collections::BTreeMap;
use std::fs::{File, OpenOptions, TryLockError};
use std::io;
use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};
use std::sync::{Arc, Mutex, Weak};
use std::time::{Duration, Instant, SystemTime, UNIX_EPOCH};

use rand::rngs::StdRng;
use rand::{Rng, SeedableRng};

use crate::error::{Result, StoreError};

/// Abstract random-access block/file storage for Deterministic Simulation Testing (DST).
pub trait StorageIo: Send + Sync {
    fn read_at(&self, offset: u64, buf: &mut [u8]) -> Result<usize>;
    fn write_at(&self, offset: u64, buf: &[u8]) -> Result<()>;
    fn sync(&self) -> Result<()>;
    /// Sync file data without necessarily flushing non-essential metadata (such as mtime).
    /// Safe when the file size is already durable (e.g. preallocated WAL writes); falls back to
    /// [`Self::sync`] where `fdatasync` is not used.
    fn sync_data(&self) -> Result<()> {
        self.sync()
    }
    fn len(&self) -> Result<u64>;
    fn is_empty(&self) -> Result<bool> {
        Ok(self.len()? == 0)
    }
    fn truncate(&self, len: u64) -> Result<()>;
    /// Optional hint to grow the file to `len` bytes, so that not every WAL `fsync` has to update
    /// its size on disk. Commits wait for this, so it must not write the new part. It reads as zeros.
    fn preallocate(&self, _len: u64) -> Result<()> {
        Ok(())
    }
    /// Is [`Self::will_read`] of any use?
    fn reads_ahead(&self) -> bool {
        false
    }
    /// Optional hint that this part is read soon. It must not wait for the disk.
    fn will_read(&self, _offset: u64, _len: u64) {}
}

/// Abstract wall clock so commit timestamps are deterministic under DST.
pub trait Clock: Send + Sync {
    fn now_ms(&self) -> u64;
}

pub struct SystemClock;

impl Clock for SystemClock {
    fn now_ms(&self) -> u64 {
        SystemTime::now()
            .duration_since(UNIX_EPOCH)
            .map(|d| d.as_millis() as u64)
            .unwrap_or(0)
    }
}

pub struct SimClock {
    now: AtomicU64,
}

impl SimClock {
    pub fn new(start_ms: u64) -> Self {
        Self {
            now: AtomicU64::new(start_ms),
        }
    }

    pub fn advance(&self, delta_ms: u64) -> u64 {
        self.now.fetch_add(delta_ms, Ordering::SeqCst) + delta_ms
    }
}

impl Clock for SimClock {
    fn now_ms(&self) -> u64 {
        self.now.load(Ordering::SeqCst)
    }
}

/// Real OS file I/O using positional `pread`/`pwrite` (`FileExt` on Unix).
pub struct OsFileIo {
    file: File,
    /// Does the system take hints about what is read next? Until one fails.
    reads_ahead: AtomicBool,
}

impl OsFileIo {
    fn new(file: File) -> Self {
        Self {
            file,
            reads_ahead: AtomicBool::new(cfg!(any(target_os = "linux", target_os = "macos"))),
        }
    }

    pub fn open(path: impl AsRef<Path>) -> Result<Self> {
        if let Some(parent) = path.as_ref().parent()
            && !parent.as_os_str().is_empty()
        {
            std::fs::create_dir_all(parent)?;
        }
        let file = private_file(path.as_ref())?;
        Ok(Self::new(file))
    }

    pub fn open_read_only(path: impl AsRef<Path>) -> Result<Self> {
        let file = OpenOptions::new().read(true).open(path.as_ref())?;
        Ok(Self::new(file))
    }
}

/// Open or create a file that other users can't read: the store holds every branch.
fn private_file(path: &Path) -> io::Result<File> {
    let mut opts = OpenOptions::new();
    opts.create(true).read(true).write(true).truncate(false);
    #[cfg(unix)]
    std::os::unix::fs::OpenOptionsExt::mode(&mut opts, 0o600);
    opts.open(path)
}

/// Exclusive claim on a database directory, held against both other processes and duplicate opens
/// within this process (which would otherwise run independent DAGs, page allocators, and WAL
/// offsets against the same files).
pub struct DirLock {
    _file: File,
}

impl DirLock {
    pub fn acquire(dir: &Path) -> Result<Arc<Self>> {
        static HELD: Mutex<BTreeMap<PathBuf, Weak<DirLock>>> = Mutex::new(BTreeMap::new());
        let dir = dir.canonicalize()?;
        let mut held = HELD.lock().unwrap();
        if held.get(&dir).and_then(Weak::upgrade).is_some() {
            return Err(StoreError::Locked(dir.display().to_string()));
        }
        let file = private_file(&dir.join("kvist.lock"))?;
        // A predecessor that is just shutting down gets a moment to let go.
        let deadline = Instant::now() + Duration::from_secs(5);
        loop {
            match file.try_lock() {
                Ok(()) => break,
                Err(TryLockError::WouldBlock) if Instant::now() < deadline => {
                    std::thread::sleep(Duration::from_millis(50));
                }
                Err(TryLockError::WouldBlock) => {
                    return Err(StoreError::Locked(dir.display().to_string()));
                }
                // Some network filesystems have no locks; keep working there.
                Err(TryLockError::Error(e)) if e.kind() == io::ErrorKind::Unsupported => break,
                Err(TryLockError::Error(e)) => return Err(e.into()),
            }
        }
        let lock = Arc::new(Self { _file: file });
        held.retain(|_, l| l.strong_count() > 0);
        held.insert(dir, Arc::downgrade(&lock));
        Ok(lock)
    }
}

/// Make newly created directory entries durable.
pub fn sync_dir(dir: &Path) -> Result<()> {
    #[cfg(unix)]
    File::open(dir)?.sync_all()?;
    #[cfg(not(unix))]
    let _ = dir;
    Ok(())
}

#[cfg(unix)]
impl StorageIo for OsFileIo {
    fn read_at(&self, offset: u64, buf: &mut [u8]) -> Result<usize> {
        use std::os::unix::fs::FileExt;
        let mut total = 0;
        while total < buf.len() {
            let n = self
                .file
                .read_at(&mut buf[total..], offset + total as u64)?;
            if n == 0 {
                break;
            }
            total += n;
        }
        Ok(total)
    }

    fn write_at(&self, offset: u64, buf: &[u8]) -> Result<()> {
        use std::os::unix::fs::FileExt;
        let mut total = 0;
        while total < buf.len() {
            let n = self.file.write_at(&buf[total..], offset + total as u64)?;
            if n == 0 {
                return Err(io::Error::new(io::ErrorKind::WriteZero, "short write").into());
            }
            total += n;
        }
        Ok(())
    }

    fn sync(&self) -> Result<()> {
        // Match PostgreSQL's default `wal_sync_method = fsync` (POSIX `fsync(fd)`), avoiding
        // macOS Rust stdlib's 50x-slower `F_FULLFSYNC` controller flush while preserving OS crash durability.
        use std::os::unix::io::AsRawFd;
        let rc = unsafe { libc::fsync(self.file.as_raw_fd()) };
        if rc != 0 {
            return Err(io::Error::last_os_error().into());
        }
        Ok(())
    }

    fn sync_data(&self) -> Result<()> {
        #[cfg(target_os = "linux")]
        {
            use std::os::unix::io::AsRawFd;
            let rc = unsafe { libc::fdatasync(self.file.as_raw_fd()) };
            if rc != 0 {
                return Err(io::Error::last_os_error().into());
            }
            Ok(())
        }
        #[cfg(not(target_os = "linux"))]
        {
            self.sync()
        }
    }

    fn len(&self) -> Result<u64> {
        Ok(self.file.metadata()?.len())
    }

    fn truncate(&self, len: u64) -> Result<()> {
        self.file.set_len(len)?;
        Ok(())
    }

    fn reads_ahead(&self) -> bool {
        self.reads_ahead.load(Ordering::Relaxed)
    }

    fn will_read(&self, offset: u64, len: u64) {
        use std::os::unix::io::AsRawFd;
        let fd = self.file.as_raw_fd();
        #[cfg(target_os = "linux")]
        let failed = {
            let (offset, len) = (offset as libc::off_t, len as libc::off_t);
            unsafe { libc::posix_fadvise(fd, offset, len, libc::POSIX_FADV_WILLNEED) != 0 }
        };
        #[cfg(target_os = "macos")]
        let failed = {
            let part = libc::radvisory {
                ra_offset: offset as libc::off_t,
                ra_count: len as libc::c_int,
            };
            unsafe { libc::fcntl(fd, libc::F_RDADVISE, &part) == -1 }
        };
        #[cfg(not(any(target_os = "linux", target_os = "macos")))]
        let failed = {
            let _ = (fd, offset, len);
            true
        };
        if failed {
            self.reads_ahead.store(false, Ordering::Relaxed);
        }
    }

    fn preallocate(&self, target_len: u64) -> Result<()> {
        let cur_len = self.file.metadata()?.len();
        if cur_len >= target_len {
            return Ok(());
        }
        reserve_blocks(&self.file, cur_len, target_len)?;
        // The next `sync` makes the size durable. Losing it in a crash does no harm.
        self.file.set_len(target_len)?;
        Ok(())
    }
}

/// Have the file system set aside blocks for `from..to`, without writing them. Does nothing where
/// that is not supported.
#[cfg(unix)]
fn reserve_blocks(file: &File, from: u64, to: u64) -> io::Result<()> {
    use std::os::unix::io::AsRawFd;
    let (fd, len) = (file.as_raw_fd(), (to - from) as libc::off_t);
    #[cfg(target_os = "linux")]
    let rc = unsafe { libc::fallocate(fd, 0, from as libc::off_t, len) };
    #[cfg(target_vendor = "apple")]
    let rc = {
        let mut store = libc::fstore_t {
            fst_flags: libc::F_ALLOCATEALL,
            fst_posmode: libc::F_PEOFPOSMODE,
            fst_offset: 0,
            fst_length: len,
            fst_bytesalloc: 0,
        };
        unsafe { libc::fcntl(fd, libc::F_PREALLOCATE, &mut store) }
    };
    #[cfg(not(any(target_os = "linux", target_vendor = "apple")))]
    let rc = {
        let _ = (fd, len);
        0
    };
    if rc == -1 {
        let e = io::Error::last_os_error();
        if e.kind() == io::ErrorKind::StorageFull {
            return Err(e);
        }
    }
    Ok(())
}

/// The smallest unit that a disk writes at once.
const SECTOR: usize = 512;

/// Seeded fault-injection configuration for [`SimIo`] (Linux fsyncgate `sync_drop`, short writes,
/// and `EIO`/`EROFS` errors).
#[derive(Debug, Clone, Default)]
pub struct SimFaultConfig {
    /// Deterministic PRNG seed controlling injected faults.
    pub seed: u64,
    /// Probability `[0.0, 1.0]` that `sync()` / `sync_data()` fails with `EIO` and drops all
    /// unpersisted dirty writes (fsyncgate: a naive second `sync()` sees clean pages and lies by
    /// returning `Ok(())`).
    pub sync_drop_prob: f64,
    /// Probability `[0.0, 1.0]` that `write_at()` writes only a partial prefix and fails with
    /// `WriteZero`.
    pub short_write_prob: f64,
    /// Probability `[0.0, 1.0]` that an I/O call fails with `EIO` (on sync, also drops dirty
    /// unpersisted writes).
    pub eio_prob: f64,
    /// Probability `[0.0, 1.0]` that a mutating I/O call fails with `EROFS` (on sync, also drops
    /// dirty unpersisted writes).
    pub erofs_prob: f64,
}

/// Counts of faults injected by [`SimIo`].
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub struct SimFaultStats {
    pub sync_drops: u64,
    pub short_writes: u64,
    pub eio_errors: u64,
    pub erofs_errors: u64,
}

struct SimFaultInjector {
    cfg: SimFaultConfig,
    rng: StdRng,
}

impl SimFaultInjector {
    fn new(cfg: SimFaultConfig) -> Self {
        let rng = StdRng::seed_from_u64(cfg.seed);
        Self { cfg, rng }
    }

    fn roll(&mut self, prob: f64) -> bool {
        prob > 0.0 && self.rng.random_bool(prob.clamp(0.0, 1.0))
    }
}

fn eio_error() -> StoreError {
    #[cfg(unix)]
    {
        io::Error::from_raw_os_error(libc::EIO).into()
    }
    #[cfg(not(unix))]
    {
        io::Error::other("simulated EIO").into()
    }
}

fn erofs_error() -> StoreError {
    #[cfg(unix)]
    {
        io::Error::from_raw_os_error(libc::EROFS).into()
    }
    #[cfg(not(unix))]
    {
        io::Error::new(io::ErrorKind::ReadOnlyFilesystem, "simulated EROFS").into()
    }
}

#[derive(Clone, Debug)]
struct PendingWrite {
    offset: u64,
    data: Vec<u8>,
}

#[derive(Default)]
struct SimIoState {
    durable: Vec<u8>,
    visible: Vec<u8>,
    pending: Vec<PendingWrite>,
    pending_truncate: Option<u64>,
    sync_count: u64,
    sync_data_count: u64,
    faults: Option<SimFaultInjector>,
    fault_stats: SimFaultStats,
}

impl SimIoState {
    fn drop_unsynced(&mut self) {
        self.visible = self.durable.clone();
        self.pending.clear();
        self.pending_truncate = None;
    }

    fn apply_write(&mut self, offset: u64, buf: &[u8]) {
        if buf.is_empty() {
            return;
        }
        let end = offset as usize + buf.len();
        if self.visible.len() < end {
            self.visible.resize(end, 0);
        }
        self.visible[offset as usize..end].copy_from_slice(buf);
        self.pending.push(PendingWrite {
            offset,
            data: buf.to_vec(),
        });
    }
}

/// Deterministic simulated disk supporting power cuts, dropped un-synced writes, torn sectors,
/// and seeded fsyncgate (`sync_drop`), `short_write`, and `EIO`/`EROFS` fault injection.
#[derive(Default)]
pub struct SimIo {
    state: Mutex<SimIoState>,
}

impl SimIo {
    pub fn new() -> Self {
        Self::default()
    }

    /// A disk that already has these bytes.
    pub fn with_contents(bytes: Vec<u8>) -> Self {
        let state = SimIoState {
            durable: bytes.clone(),
            visible: bytes,
            ..SimIoState::default()
        };
        Self {
            state: Mutex::new(state),
        }
    }

    /// Enable, replace, or disable seeded fault injection on this simulated disk.
    pub fn set_faults(&self, cfg: Option<SimFaultConfig>) {
        self.state.lock().unwrap().faults = cfg.map(SimFaultInjector::new);
    }

    pub fn fault_stats(&self) -> SimFaultStats {
        self.state.lock().unwrap().fault_stats
    }

    pub fn sync_count(&self) -> u64 {
        self.state.lock().unwrap().sync_count
    }

    pub fn sync_data_count(&self) -> u64 {
        self.state.lock().unwrap().sync_data_count
    }

    /// Simulate a sudden power loss:
    /// - All previously `sync()`ed bytes survive intact.
    /// - Un-synced writes may be dropped, applied whole, or torn at an arbitrary byte/sector boundary.
    pub fn simulate_crash<R: Rng>(&self, rng: &mut R) {
        let mut st = self.state.lock().unwrap();
        let mut crashed = st.durable.clone();

        // Un-synced truncate may or may not have landed.
        if let Some(tlen) = st.pending_truncate
            && rng.random_bool(0.5)
        {
            crashed.resize(tlen as usize, 0);
        }

        // Un-synced writes may be reordered, dropped, or torn mid-write.
        for pw in &st.pending {
            let roll: u8 = rng.random_range(0..100);
            if roll < 40 {
                // Dropped completely
                continue;
            } else if roll < 75 {
                if pw.data.is_empty() {
                    continue;
                }
                if rng.random_bool(0.5) {
                    // The disk writes sectors in any order, so any subset may have landed
                    let mut at = 0;
                    while at < pw.data.len() {
                        let pos = pw.offset as usize + at;
                        let n = (SECTOR - pos % SECTOR).min(pw.data.len() - at);
                        if rng.random_bool(0.5) {
                            if crashed.len() < pos + n {
                                crashed.resize(pos + n, 0);
                            }
                            crashed[pos..pos + n].copy_from_slice(&pw.data[at..at + n]);
                        }
                        at += n;
                    }
                    continue;
                }
                // Torn write: partial prefix or corrupted tail inside the written range
                let cut = rng.random_range(1..=pw.data.len());
                let end = pw.offset as usize + cut;
                if crashed.len() < end {
                    crashed.resize(end, 0);
                }
                crashed[pw.offset as usize..end].copy_from_slice(&pw.data[..cut]);
                // Occasionally flip a byte at the tear boundary to simulate half-flushed sector
                if rng.random_bool(0.3) {
                    crashed[end - 1] ^= 0xA5;
                }
            } else {
                // Landed completely
                let end = pw.offset as usize + pw.data.len();
                if crashed.len() < end {
                    crashed.resize(end, 0);
                }
                crashed[pw.offset as usize..end].copy_from_slice(&pw.data);
            }
        }

        st.durable = crashed.clone();
        st.visible = crashed;
        st.pending.clear();
        st.pending_truncate = None;
    }

    /// Cleanly drop un-synced writes (strict durable rollback without torn writes).
    pub fn drop_unsynced(&self) {
        self.state.lock().unwrap().drop_unsynced();
    }

    fn sync_inner(&self, data_only: bool) -> Result<()> {
        let mut st = self.state.lock().unwrap();
        let fault = if let Some(inj) = st.faults.as_mut() {
            if inj.roll(inj.cfg.sync_drop_prob) {
                Some(0u8)
            } else if inj.roll(inj.cfg.erofs_prob) {
                Some(1u8)
            } else if inj.roll(inj.cfg.eio_prob) {
                Some(2u8)
            } else {
                None
            }
        } else {
            None
        };
        match fault {
            Some(0) => {
                // Linux fsyncgate: failed sync discards dirty unpersisted pages so a naive retry
                // sync without rewriting returns Ok(()) while silently losing data.
                st.drop_unsynced();
                st.fault_stats.sync_drops += 1;
                return Err(eio_error());
            }
            Some(1) => {
                st.drop_unsynced();
                st.fault_stats.erofs_errors += 1;
                return Err(erofs_error());
            }
            Some(2) => {
                st.drop_unsynced();
                st.fault_stats.eio_errors += 1;
                return Err(eio_error());
            }
            _ => {}
        }
        st.durable = st.visible.clone();
        st.pending.clear();
        st.pending_truncate = None;
        st.sync_count += 1;
        if data_only {
            st.sync_data_count += 1;
        }
        Ok(())
    }
}

impl StorageIo for SimIo {
    fn read_at(&self, offset: u64, buf: &mut [u8]) -> Result<usize> {
        let mut st = self.state.lock().unwrap();
        if let Some(inj) = st.faults.as_mut()
            && inj.roll(inj.cfg.eio_prob)
        {
            st.fault_stats.eio_errors += 1;
            return Err(eio_error());
        }
        let off = offset as usize;
        if off >= st.visible.len() {
            return Ok(0);
        }
        let avail = st.visible.len() - off;
        let n = avail.min(buf.len());
        buf[..n].copy_from_slice(&st.visible[off..off + n]);
        Ok(n)
    }

    fn write_at(&self, offset: u64, buf: &[u8]) -> Result<()> {
        enum WriteFault {
            Erofs,
            Eio,
            Short(usize),
        }
        let mut st = self.state.lock().unwrap();
        let fault = if let Some(inj) = st.faults.as_mut() {
            if inj.roll(inj.cfg.erofs_prob) {
                Some(WriteFault::Erofs)
            } else if inj.roll(inj.cfg.eio_prob) {
                Some(WriteFault::Eio)
            } else if inj.roll(inj.cfg.short_write_prob) {
                let cut = if buf.len() > 1 {
                    inj.rng.random_range(1..buf.len())
                } else {
                    0
                };
                Some(WriteFault::Short(cut))
            } else {
                None
            }
        } else {
            None
        };
        match fault {
            Some(WriteFault::Erofs) => {
                st.fault_stats.erofs_errors += 1;
                return Err(erofs_error());
            }
            Some(WriteFault::Eio) => {
                st.fault_stats.eio_errors += 1;
                return Err(eio_error());
            }
            Some(WriteFault::Short(cut)) => {
                st.apply_write(offset, &buf[..cut]);
                st.fault_stats.short_writes += 1;
                return Err(
                    io::Error::new(io::ErrorKind::WriteZero, "simulated short write").into(),
                );
            }
            None => {}
        }
        st.apply_write(offset, buf);
        Ok(())
    }

    fn sync(&self) -> Result<()> {
        self.sync_inner(false)
    }

    fn sync_data(&self) -> Result<()> {
        self.sync_inner(true)
    }

    fn len(&self) -> Result<u64> {
        Ok(self.state.lock().unwrap().visible.len() as u64)
    }

    fn truncate(&self, len: u64) -> Result<()> {
        let mut st = self.state.lock().unwrap();
        let fault = if let Some(inj) = st.faults.as_mut() {
            if inj.roll(inj.cfg.erofs_prob) {
                Some(1u8)
            } else if inj.roll(inj.cfg.eio_prob) {
                Some(2u8)
            } else {
                None
            }
        } else {
            None
        };
        match fault {
            Some(1) => {
                st.fault_stats.erofs_errors += 1;
                return Err(erofs_error());
            }
            Some(2) => {
                st.fault_stats.eio_errors += 1;
                return Err(eio_error());
            }
            _ => {}
        }
        st.visible.resize(len as usize, 0);
        st.pending_truncate = Some(len);
        Ok(())
    }

    fn preallocate(&self, _len: u64) -> Result<()> {
        let mut st = self.state.lock().unwrap();
        let fault = if let Some(inj) = st.faults.as_mut() {
            if inj.roll(inj.cfg.erofs_prob) {
                Some(1u8)
            } else if inj.roll(inj.cfg.eio_prob) {
                Some(2u8)
            } else {
                None
            }
        } else {
            None
        };
        match fault {
            Some(1) => {
                st.fault_stats.erofs_errors += 1;
                return Err(erofs_error());
            }
            Some(2) => {
                st.fault_stats.eio_errors += 1;
                return Err(eio_error());
            }
            _ => {}
        }
        Ok(())
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    /// Not all file systems take hints. That must not be an error, and is not tried again.
    #[cfg(any(target_os = "linux", target_os = "macos"))]
    #[test]
    fn a_failed_hint_is_the_last_one() {
        let path = std::env::temp_dir().join(format!("kvist-hints-{}", std::process::id()));
        let file = OsFileIo::open(&path).unwrap();
        file.write_at(0, &[1; 8192]).unwrap();
        file.will_read(4096, 4096);
        assert!(file.reads_ahead());
        std::fs::remove_file(&path).unwrap();

        let (reader, _writer) = std::io::pipe().unwrap();
        let pipe = OsFileIo::new(std::os::fd::OwnedFd::from(reader).into());
        pipe.will_read(0, 4096);
        assert!(!pipe.reads_ahead());
    }
}
