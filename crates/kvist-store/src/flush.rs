//! Group commit: one background thread writes and syncs the WAL for everyone.
//!
//! Writers add their record to a buffer while they hold the writer lock, and wait for it to become
//! durable afterwards. Everything that piles up during one `fsync` shares the next one.

use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};
use std::sync::{Arc, OnceLock};
use std::task::Waker;
use std::thread::JoinHandle;

use parking_lot::{Condvar, Mutex, MutexGuard, RwLock};

use crate::error::{Result, StoreError};
use crate::io::StorageIo;
use crate::wal::{WAL_GROW_BYTES, Wal, WalOp};

/// A single committed WAL record frame tapped from the primary's WAL flusher for compact
/// replication streaming.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct WalFrame {
    pub term: u64,
    pub lsn: u64,
    pub commit_id: u64,
    /// Raw encoded WAL record bytes (`VLWL` or `VLW2` header + checksum + `WalOp` payload).
    pub bytes: Vec<u8>,
}

/// Callback invoked with durably flushed WAL frames for compact streaming replication.
pub type WalTap = Arc<dyn Fn(&[WalFrame]) + Send + Sync>;

#[derive(Debug, Clone)]
pub(crate) enum FlushError {
    Io(String),
    Fenced { current_term: u64, fenced_term: u64 },
}

#[derive(Default)]
struct State {
    written_lsn: u64,
    synced_lsn: u64,
    /// Encoded records that the thread has not picked up yet, and their place in the file.
    pending: Vec<u8>,
    pending_at: u64,
    /// Tapped frames corresponding to `pending` (only populated when at least one WAL tap is set).
    pending_frames: Vec<WalFrame>,
    /// Changes whenever a checkpoint starts the WAL over or fencing aborts pending frames.
    generation: u64,
    /// Active fenced term, if this store has been fenced.
    fenced_term: Option<u64>,
    /// True if `fence()` discarded unsynced WAL bytes so a subsequent `promote_to_primary`
    /// must checkpoint cleanly before resuming WAL writes.
    needs_checkpoint_after_fence: bool,
    has_work: bool,
    shutdown: bool,
    /// The last write failed (or was fenced), for records up to this LSN.
    error: Option<(u64, FlushError)>,
    /// Waiting futures: id, LSN, term, waker.
    waiters: Vec<(u64, u64, u64, Waker)>,
}

impl State {
    /// Is the record with `(lsn, term)` on disk? `None` = not known yet.
    /// Pass `term == u64::MAX` to check any active fencing regardless of term (used by `wait_for_all`).
    fn outcome(&self, lsn: u64, term: u64) -> Option<std::result::Result<(), FlushError>> {
        if let Some(fenced_term) = self.fenced_term
            && (term == u64::MAX || term <= fenced_term)
            && self.synced_lsn < lsn
        {
            return Some(Err(FlushError::Fenced {
                current_term: if term == u64::MAX { fenced_term } else { term },
                fenced_term,
            }));
        }
        if self.synced_lsn >= lsn {
            return Some(Ok(()));
        }
        match &self.error {
            Some((failed, e)) if *failed >= lsn => Some(Err(e.clone())),
            _ => None,
        }
    }
}

#[derive(Default)]
struct Shared {
    state: Mutex<State>,
    work: Condvar,
    done: Condvar,
    /// Held while the WAL file is written or started over. Taken before `state`.
    file: Mutex<()>,
    has_tap: AtomicBool,
    taps: RwLock<Vec<(u64, WalTap)>>,
}

impl Shared {
    fn finish(&self, mut st: MutexGuard<'_, State>) {
        let (ready, waiting) = std::mem::take(&mut st.waiters)
            .into_iter()
            .partition(|(_, lsn, term, _)| st.outcome(*lsn, *term).is_some());
        st.waiters = waiting;
        drop(st);
        self.done.notify_all();
        let ready: Vec<(u64, u64, u64, Waker)> = ready;
        for (_, _, _, waker) in ready {
            waker.wake();
        }
    }

    fn notify_taps(&self, frames: &[WalFrame]) {
        if frames.is_empty() || !self.has_tap.load(Ordering::Acquire) {
            return;
        }
        let taps: Vec<WalTap> = self
            .taps
            .read()
            .iter()
            .map(|(_, t)| Arc::clone(t))
            .collect();
        for tap in taps {
            tap(frames);
        }
    }

    fn run(&self, io: &dyn StorageIo) {
        // Records that are not on disk yet. After an error they are written again together with the
        // next ones, so that the file never has a gap.
        let mut buf = Vec::new();
        let mut frames = Vec::new();
        let mut buf_at = 0;
        let mut generation = 0;
        let mut allocated = 0;
        let mut synced_allocated = 0;
        loop {
            {
                let mut st = self.state.lock();
                while !st.has_work {
                    if st.shutdown {
                        return;
                    }
                    self.work.wait(&mut st);
                }
                st.has_work = false;
            }
            let _file = self.file.lock();
            let (lsn, fenced) = {
                let mut st = self.state.lock();
                if st.generation != generation {
                    generation = st.generation;
                    allocated = 0;
                    synced_allocated = 0;
                    buf.clear();
                    frames.clear();
                }
                if st.fenced_term.is_some() {
                    buf.clear();
                    frames.clear();
                    st.pending.clear();
                    st.pending_frames.clear();
                    (st.written_lsn, true)
                } else {
                    if buf.is_empty() {
                        buf_at = st.pending_at;
                        std::mem::swap(&mut buf, &mut st.pending);
                        std::mem::swap(&mut frames, &mut st.pending_frames);
                    } else {
                        buf.append(&mut st.pending);
                        frames.append(&mut st.pending_frames);
                    }
                    (st.written_lsn, false)
                }
            };
            if fenced || buf.is_empty() {
                continue;
            }
            let end = buf_at + buf.len() as u64;
            if end > allocated {
                let target = end.next_multiple_of(WAL_GROW_BYTES);
                // Only an optimization. If the disk is full, the write below reports it.
                if io.preallocate(target).is_ok() {
                    allocated = target;
                }
            }
            // Once the preallocated extent is durably synced, group-commit writes inside it only
            // need `fdatasync` (`sync_data`) rather than full inode metadata `fsync`.
            let use_sync_data = end <= synced_allocated;
            let res = io.write_at(buf_at, &buf).and_then(|()| {
                if use_sync_data {
                    io.sync_data()
                } else {
                    io.sync()
                }
            });
            let mut st = self.state.lock();
            match res {
                Ok(()) => {
                    buf.clear();
                    // Let go of the memory of a huge record.
                    buf.shrink_to(WAL_GROW_BYTES as usize);
                    synced_allocated = synced_allocated.max(allocated);
                    if st.fenced_term.is_none() && st.generation == generation {
                        // Notify WAL taps BEFORE advancing `synced_lsn` and waking `wait_durable`
                        // waiters, so callers that observe durability (and immediately unregister a
                        // tap or wait on downstream replication) are guaranteed to see the flushed
                        // frames first. No extra lock acquisition when no taps are registered.
                        if !frames.is_empty() {
                            let flushed_frames = std::mem::take(&mut frames);
                            drop(st);
                            self.notify_taps(&flushed_frames);
                            st = self.state.lock();
                        }
                        if st.fenced_term.is_none() && st.generation == generation {
                            st.synced_lsn = st.synced_lsn.max(lsn);
                            st.error = None;
                        }
                    } else {
                        frames.clear();
                    }
                }
                Err(e) => {
                    allocated = 0;
                    synced_allocated = 0;
                    if st.fenced_term.is_none() {
                        st.error = Some((lsn, FlushError::Io(e.to_string())));
                    }
                }
            }
            self.finish(st);
        }
    }
}

pub(crate) struct Flusher {
    shared: Arc<Shared>,
    io: Arc<dyn StorageIo>,
    thread: OnceLock<JoinHandle<()>>,
}

impl Flusher {
    pub fn new(io: Arc<dyn StorageIo>) -> Self {
        Self {
            shared: Arc::default(),
            io,
            thread: OnceLock::new(),
        }
    }

    pub fn has_tap(&self) -> bool {
        self.shared.has_tap.load(Ordering::Acquire)
    }

    pub fn register_tap(&self, tap: WalTap) -> u64 {
        static NEXT_TAP_ID: AtomicU64 = AtomicU64::new(1);
        let id = NEXT_TAP_ID.fetch_add(1, Ordering::Relaxed);
        let mut taps = self.shared.taps.write();
        taps.push((id, tap));
        self.shared.has_tap.store(true, Ordering::Release);
        id
    }

    pub fn unregister_tap(&self, id: u64) {
        let mut taps = self.shared.taps.write();
        taps.retain(|(tid, _)| *tid != id);
        if taps.is_empty() {
            self.shared.has_tap.store(false, Ordering::Release);
        }
    }

    pub fn emit_tapped_frames(&self, frames: &[WalFrame]) {
        self.shared.notify_taps(frames);
    }

    /// Append `op` to the WAL. Call `flush` afterwards.
    pub fn append(&self, wal: &mut Wal, op: &WalOp, commit_id: u64) -> Result<u64> {
        let mut st = self.shared.state.lock();
        let term = wal.current_term();
        if let Some(fenced_term) = st.fenced_term {
            // A commit already mutated in-memory DAG state before observing `fence()` / higher-term
            // `demote_to_standby()`: refuse to enqueue and force poisoning/reopen so aborted
            // in-memory mutations can never be resurrected.
            st.needs_checkpoint_after_fence = true;
            return Err(StoreError::Fenced {
                current_term: term,
                fenced_term,
            });
        }
        let was_empty = st.pending.is_empty();
        let frame_start = st.pending.len();
        let (lsn, at) = wal.encode_op_into(op, &mut st.pending)?;
        if was_empty {
            st.pending_at = at;
        }
        if self.shared.has_tap.load(Ordering::Acquire) {
            let bytes = st.pending[frame_start..].to_vec();
            st.pending_frames.push(WalFrame {
                term,
                lsn,
                commit_id,
                bytes,
            });
        }
        st.written_lsn = lsn;
        st.has_work = true;
        Ok(lsn)
    }

    /// Seal and append a pre-encoded `WalOp` buffer (with leading `WAL_HEADER_SIZE_V2` headroom)
    /// to the WAL. Call `flush` afterwards.
    ///
    /// Computes the WAL frame header + checksum in-place before acquiring `Flusher::state`, so the
    /// mutex section is a single `extend_from_slice`.
    pub fn append_preencoded(&self, wal: &mut Wal, buf: &mut [u8], commit_id: u64) -> Result<u64> {
        let term = wal.current_term();
        let (lsn, at, frame) = wal.seal_preencoded_frame(buf)?;
        let mut tap_frame = if self.shared.has_tap.load(Ordering::Acquire) {
            Some(WalFrame {
                term,
                lsn,
                commit_id,
                bytes: frame.to_vec(),
            })
        } else {
            None
        };
        let mut st = self.shared.state.lock();
        if let Some(fenced_term) = st.fenced_term {
            st.needs_checkpoint_after_fence = true;
            return Err(StoreError::Fenced {
                current_term: term,
                fenced_term,
            });
        }
        if st.pending.is_empty() {
            st.pending_at = at;
        }
        st.pending.extend_from_slice(frame);
        // Re-check `has_tap` under `Flusher::state` so a tap registered concurrently with off-lock
        // pre-encoding can never miss `lsn` and observe a WAL frame gap.
        if tap_frame.is_none() && self.shared.has_tap.load(Ordering::Acquire) {
            tap_frame = Some(WalFrame {
                term,
                lsn,
                commit_id,
                bytes: frame.to_vec(),
            });
        }
        if let Some(frame) = tap_frame {
            st.pending_frames.push(frame);
        }
        st.written_lsn = lsn;
        st.has_work = true;
        Ok(lsn)
    }

    /// Start writing everything appended so far.
    pub fn flush(&self) {
        self.thread.get_or_init(|| {
            let (shared, io) = (Arc::clone(&self.shared), Arc::clone(&self.io));
            std::thread::Builder::new()
                .name("kvist-wal-flush".into())
                .spawn(move || shared.run(&*io))
                .expect("cannot start the WAL thread")
        });
        self.shared.work.notify_one();
    }

    /// Immediately abort all unsynced in-flight WAL flushes at or below `fenced_term` and wake
    /// every blocked thread/future with a fenced error.
    ///
    /// Returns `true` if any unsynced WAL bytes were aborted/discarded (meaning in-memory ELR
    /// state may contain uncommitted mutations that must not be checkpointed or promoted).
    pub fn fence(&self, current_term: u64, fenced_term: u64) -> bool {
        let mut st = self.shared.state.lock();
        let had_unsynced = st.synced_lsn < st.written_lsn || !st.pending.is_empty();
        if had_unsynced {
            st.needs_checkpoint_after_fence = true;
        }
        st.fenced_term = Some(st.fenced_term.map_or(fenced_term, |t| t.max(fenced_term)));
        st.generation += 1;
        st.pending.clear();
        st.pending_frames.clear();
        st.error = Some((
            st.written_lsn,
            FlushError::Fenced {
                current_term,
                fenced_term,
            },
        ));
        self.shared.finish(st);
        had_unsynced
    }

    pub fn needs_checkpoint_after_fence(&self) -> bool {
        self.shared.state.lock().needs_checkpoint_after_fence
    }

    /// Clear fenced state after durable promotion to a strictly higher term.
    pub fn unfence(&self) {
        let mut st = self.shared.state.lock();
        st.fenced_term = None;
        st.needs_checkpoint_after_fence = false;
        if matches!(st.error, Some((_, FlushError::Fenced { .. }))) {
            st.error = None;
        }
    }

    /// Everything up to `lsn` counts as durable.
    pub fn mark_synced(&self, lsn: u64) {
        let mut st = self.shared.state.lock();
        st.written_lsn = st.written_lsn.max(lsn);
        st.synced_lsn = st.synced_lsn.max(lsn);
        self.shared.finish(st);
    }

    /// Start the WAL over after a checkpoint that includes all of its records.
    pub fn reset(&self, wal: &mut Wal) -> Result<()> {
        let _file = self.shared.file.lock();
        wal.reset_after_checkpoint(&*self.io)?;
        let mut st = self.shared.state.lock();
        st.generation += 1;
        st.pending.clear();
        st.pending_frames.clear();
        st.needs_checkpoint_after_fence = false;
        st.error = None;
        drop(st);
        self.mark_synced(wal.current_lsn());
        Ok(())
    }

    /// Highest LSN guaranteed to have been written and synced to `wal_io`.
    pub fn synced_lsn(&self) -> u64 {
        self.shared.state.lock().synced_lsn
    }

    /// Wait until everything appended so far is durable. Tries again if the last write failed.
    pub fn wait_for_all(&self) -> std::result::Result<(), FlushError> {
        let (lsn, fenced) = {
            let mut st = self.shared.state.lock();
            if st.synced_lsn >= st.written_lsn {
                return Ok(());
            }
            if let Some(ft) = st.fenced_term {
                return Err(FlushError::Fenced {
                    current_term: ft,
                    fenced_term: ft,
                });
            }
            if st.error.take().is_some() {
                st.has_work = true;
            }
            (st.written_lsn, st.fenced_term)
        };
        if let Some(ft) = fenced {
            return Err(FlushError::Fenced {
                current_term: ft,
                fenced_term: ft,
            });
        }
        // Whoever appended it may not have come to this yet.
        self.flush();
        self.wait(lsn, u64::MAX)
    }

    pub fn wait(&self, lsn: u64, term: u64) -> std::result::Result<(), FlushError> {
        let mut st = self.shared.state.lock();
        loop {
            if let Some(res) = st.outcome(lsn, term) {
                return res;
            }
            crate::worker_guard::assert_blocking_allowed("wal_sync");
            self.shared.done.wait(&mut st);
        }
    }

    /// Like `wait`, but calls `waker` instead of blocking. `id` identifies the waiting future.
    pub fn poll(
        &self,
        id: u64,
        lsn: u64,
        term: u64,
        waker: &Waker,
    ) -> Option<std::result::Result<(), FlushError>> {
        let mut st = self.shared.state.lock();
        let res = st.outcome(lsn, term);
        if res.is_none() {
            match st.waiters.iter_mut().find(|w| w.0 == id) {
                Some(w) => w.3.clone_from(waker),
                None => st.waiters.push((id, lsn, term, waker.clone())),
            }
        }
        res
    }

    pub fn forget(&self, id: u64) {
        self.shared.state.lock().waiters.retain(|w| w.0 != id);
    }
}

impl Drop for Flusher {
    fn drop(&mut self) {
        self.shared.state.lock().shutdown = true;
        self.shared.work.notify_one();
        if let Some(thread) = self.thread.take() {
            let _ = thread.join();
        }
    }
}
