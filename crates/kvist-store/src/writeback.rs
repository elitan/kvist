//! Writes changed pages to the data file in the background, between checkpoints.
//!
//! Every commit makes new copies of the pages it changes. Without this, they pile up in memory
//! until the next checkpoint, which then blocks all writers for as long as writing them takes.
//! Writing them early is safe: nothing on disk refers to them before the checkpoint does.

use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::{Arc, OnceLock};
use std::thread::JoinHandle;
use std::time::Duration;

use parking_lot::{Condvar, Mutex, MutexGuard};

use crate::cache::{MAX_PAGES_PER_SYNC, PAGES_PER_SYNC, PageCache};
use crate::error::{Result, StoreError};
use crate::io::StorageIo;

#[derive(Default)]
struct State {
    has_work: bool,
    shutdown: bool,
    /// Writers wait while there are more changed pages than this.
    limit: usize,
    /// A checkpoint is running.
    checkpoint: bool,
    /// The first failure. It stays, so that the next checkpoint fails and stops all writes.
    error: Option<String>,
}

struct Shared {
    cache: Arc<PageCache>,
    io: Arc<dyn StorageIo>,
    /// [`State::limit`] while there is no checkpoint, and what it goes down to during one.
    most: usize,
    low: usize,
    state: Mutex<State>,
    work: Condvar,
    done: Condvar,
    /// Held while the data file is written and synced: a failed sync is only reported once, so it
    /// must not go to someone else.
    file: Mutex<()>,
    /// Held while waiting for `file`, so that the next one in line gets it. A checkpoint takes
    /// `file` many times, and the background thread must not keep it for a long flush.
    next: Mutex<()>,
    /// How many pages to write per sync, and the count for [`next_part`]. `file` guards both.
    part: AtomicUsize,
    count: AtomicUsize,
}

/// Small parts keep commits from waiting, as a sync of the WAL is slow for as long as one of the
/// data file runs. But if each sync takes long, no matter how little it writes, and the disk does
/// one at a time, many of them leave no time for the commits. So after 4 slow syncs in a row, make
/// 32 of the largest size, and then try small ones again.
/// `count` is the number of slow small syncs in a row, or of large ones. Returns the next of both.
fn next_part(part: usize, count: usize, sync_took: Duration) -> (usize, usize) {
    let large = part > PAGES_PER_SYNC;
    if !large && sync_took <= Duration::from_millis(6) {
        return (part, 0);
    }
    match (large, count + 1) {
        (false, 4) => (MAX_PAGES_PER_SYNC, 0),
        (true, 32) => (PAGES_PER_SYNC, 0),
        (_, count) => (part, count),
    }
}

impl Shared {
    fn is_due(&self) -> bool {
        self.cache.dirty_count() >= self.part.load(Ordering::Relaxed).min(self.low / 2)
    }

    fn take_file(&self) -> MutexGuard<'_, ()> {
        let _next = self.next.lock();
        self.file.lock()
    }

    /// Write and sync all changed pages, or until `go_on` returns `false`. The caller holds `file`.
    fn flush(&self, go_on: impl Fn() -> bool) -> Result<()> {
        let part = self.part.load(Ordering::Relaxed);
        self.cache.flush_dirty(&*self.io, part, |sync_took| {
            let [part, count] = [&self.part, &self.count].map(|n| n.load(Ordering::Relaxed));
            let (next, count) = next_part(part, count, sync_took);
            self.part.store(next, Ordering::Relaxed);
            self.count.store(count, Ordering::Relaxed);
            let mut st = self.state.lock();
            if st.checkpoint {
                // Writers get half of the room, so they slow down, but don't have to stop.
                st.limit = st.limit.saturating_sub(part / 2).max(self.low);
            }
            // Let waiting writers go on as soon as there is room.
            self.done.notify_all();
            go_on().then_some(next)
        })
    }

    fn run(&self) {
        loop {
            {
                let mut st = self.state.lock();
                while !st.has_work && !st.shutdown {
                    self.work.wait(&mut st);
                }
                if st.shutdown || st.error.is_some() {
                    return;
                }
                st.has_work = false;
            }
            // A checkpoint may have been faster. Hold `file` while recording any error in `state`
            // so `pause()` (which acquires `file` then `state`) can never observe a clean state
            // after a failed flush or sync.
            if self.is_due() {
                let _file = self.take_file();
                let res = self.flush(|| !self.next.is_locked());
                let mut st = self.state.lock();
                // If we stopped early. If there is nothing left, the next round finds out.
                st.has_work |= self.next.is_locked();
                if let Err(e) = res {
                    st.error.get_or_insert_with(|| e.to_string());
                }
                self.done.notify_all();
            } else {
                let _st = self.state.lock();
                self.done.notify_all();
            }
        }
    }
}

pub(crate) struct Writeback {
    shared: Arc<Shared>,
    thread: OnceLock<JoinHandle<()>>,
}

impl Writeback {
    /// Writers wait at `most` changed pages, and during a checkpoint at fewer and fewer, down to
    /// `low`.
    pub fn new(cache: Arc<PageCache>, io: Arc<dyn StorageIo>, most: usize, low: usize) -> Self {
        let (most, low) = (most.max(4), low.min(most).max(4));
        Self {
            shared: Arc::new(Shared {
                cache,
                io,
                most,
                low,
                state: Mutex::new(State {
                    limit: most,
                    ..State::default()
                }),
                work: Condvar::new(),
                done: Condvar::new(),
                file: Mutex::default(),
                next: Mutex::default(),
                part: AtomicUsize::new(PAGES_PER_SYNC),
                count: AtomicUsize::new(0),
            }),
            thread: OnceLock::new(),
        }
    }

    /// Call this after changing pages, without holding locks. Waits if the disk can't keep up.
    pub fn throttle(&self) {
        let shared = &self.shared;
        if !shared.is_due() {
            return;
        }
        self.thread.get_or_init(|| {
            let shared = Arc::clone(&self.shared);
            std::thread::Builder::new()
                .name("kvist-writeback".into())
                .spawn(move || shared.run())
                .expect("cannot start the writeback thread")
        });
        let mut st = shared.state.lock();
        // After an error, the next checkpoint reports it.
        while st.error.is_none() {
            if !st.has_work {
                st.has_work = true;
                shared.work.notify_one();
            }
            if shared.cache.dirty_count() < st.limit {
                return;
            }
            shared.done.wait(&mut st);
        }
    }

    /// Call this at the start of a checkpoint. Until the result is dropped, writers have to wait
    /// earlier with each sync, so that few pages are left for the part that locks them out.
    pub fn slow_down(&self) -> SlowDown<'_> {
        let mut st = self.shared.state.lock();
        st.checkpoint = true;
        st.limit = (self.shared.cache.dirty_count()).clamp(self.shared.low, self.shared.most);
        SlowDown(&self.shared)
    }

    /// Write and sync all changed pages, and let waiting writers go on in the meantime.
    pub fn flush(&self, _paused: &MutexGuard<'_, ()>) -> Result<()> {
        self.shared.flush(|| true)
    }

    /// Keep the data file to ourselves for a checkpoint. Fails if earlier pages got lost.
    pub fn pause(&self) -> Result<MutexGuard<'_, ()>> {
        let file = self.shared.take_file();
        match &self.shared.state.lock().error {
            None => Ok(file),
            Some(e) => Err(StoreError::Io(std::io::Error::other(e.clone()))),
        }
    }
}

pub(crate) struct SlowDown<'a>(&'a Shared);

impl Drop for SlowDown<'_> {
    fn drop(&mut self) {
        let mut st = self.0.state.lock();
        st.checkpoint = false;
        st.limit = self.0.most;
        self.0.done.notify_all();
    }
}

impl Drop for Writeback {
    fn drop(&mut self) {
        self.shared.state.lock().shutdown = true;
        self.shared.work.notify_one();
        if let Some(thread) = self.thread.take() {
            let _ = thread.join();
        }
    }
}

#[cfg(test)]
mod tests {
    use std::sync::mpsc::{Receiver, Sender, channel};

    use super::*;
    use crate::cache::CacheBudget;
    use crate::cache::tests::flush_all;
    use crate::io::SimIo;
    use crate::page::{PAGE_SIZE, Page, PageKind};

    /// Asks before each sync. Fails it on `false`.
    struct AsksIo {
        disk: SimIo,
        /// Pages written since the last sync.
        written: Mutex<usize>,
        syncs: Mutex<Sender<usize>>,
        answers: Mutex<Receiver<bool>>,
    }

    impl StorageIo for AsksIo {
        fn read_at(&self, o: u64, b: &mut [u8]) -> Result<usize> {
            self.disk.read_at(o, b)
        }
        fn write_at(&self, o: u64, b: &[u8]) -> Result<()> {
            *self.written.lock() += b.len() / PAGE_SIZE;
            self.disk.write_at(o, b)
        }
        fn sync(&self) -> Result<()> {
            let written = std::mem::take(&mut *self.written.lock());
            self.syncs.lock().send(written).unwrap();
            if self.answers.lock().recv() != Ok(true) {
                return Err(std::io::Error::other("no sync").into());
            }
            self.disk.sync()
        }
        fn len(&self) -> Result<u64> {
            self.disk.len()
        }
        fn truncate(&self, len: u64) -> Result<()> {
            self.disk.truncate(len)
        }
    }

    const PAGES: usize = 2 * PAGES_PER_SYNC + 3;

    fn setup() -> (Arc<PageCache>, Arc<AsksIo>, Receiver<usize>, Sender<bool>) {
        let cache = Arc::new(PageCache::new(CacheBudget::new(1_000)));
        for id in 0..PAGES as u64 {
            cache.put_dirty(id, Page::new(PageKind::Overflow, 1));
        }
        let ((syncs, asked), (answer, answers)) = (channel(), channel());
        let io = AsksIo {
            disk: SimIo::new(),
            written: Mutex::default(),
            syncs: Mutex::new(syncs),
            answers: Mutex::new(answers),
        };
        (cache, Arc::new(io), asked, answer)
    }

    #[test]
    fn a_sync_covers_few_pages_and_a_failed_one_keeps_the_rest() {
        let (cache, io, asked, answer) = setup();
        [true, false]
            .into_iter()
            .for_each(|a| answer.send(a).unwrap());
        assert!(flush_all(&cache, &*io).is_err());
        assert_eq!(cache.dirty_count(), PAGES - PAGES_PER_SYNC);

        [true, true]
            .into_iter()
            .for_each(|a| answer.send(a).unwrap());
        flush_all(&cache, &*io).unwrap();
        assert_eq!(cache.dirty_count(), 0);

        // The caller may have written something itself.
        answer.send(true).unwrap();
        flush_all(&cache, &*io).unwrap();
        const N: usize = PAGES_PER_SYNC;
        assert_eq!(asked.try_iter().collect::<Vec<_>>(), [N, N, N, 3, 0]);
    }

    /// Each sync takes 7 ms, and says how many pages were written before it.
    struct SlowIo(SimIo, Mutex<Vec<usize>>);

    impl StorageIo for SlowIo {
        fn read_at(&self, o: u64, b: &mut [u8]) -> Result<usize> {
            self.0.read_at(o, b)
        }
        fn write_at(&self, o: u64, b: &[u8]) -> Result<()> {
            *self.1.lock().last_mut().unwrap() += b.len() / PAGE_SIZE;
            self.0.write_at(o, b)
        }
        fn sync(&self) -> Result<()> {
            std::thread::sleep(Duration::from_millis(7));
            self.1.lock().push(0);
            self.0.sync()
        }
        fn len(&self) -> Result<u64> {
            self.0.len()
        }
        fn truncate(&self, len: u64) -> Result<()> {
            self.0.truncate(len)
        }
    }

    #[test]
    fn a_disk_with_slow_syncs_gets_fewer_of_them() {
        const N: usize = PAGES_PER_SYNC;
        let cache = Arc::new(PageCache::new(CacheBudget::new(1_000)));
        for id in 0..32 * N as u64 {
            cache.put_dirty(id, Page::new(PageKind::Overflow, 1));
        }
        let io = Arc::new(SlowIo(SimIo::new(), Mutex::new(vec![0])));
        let writeback = Writeback::new(cache, io.clone(), 64 * N, 64 * N);
        writeback.flush(&writeback.pause().unwrap()).unwrap();
        assert_eq!(*io.1.lock(), [N, N, N, N, 8 * N, 8 * N, 8 * N, 4 * N, 0]);
        // The thread does not start for less than that either.
        for id in 0..8 * N as u64 {
            assert!(!writeback.shared.is_due());
            let page = Page::new(PageKind::Overflow, 1);
            writeback.shared.cache.put_dirty(id, page);
        }
        assert!(writeback.shared.is_due());

        // One slow sync now and then changes nothing, and small parts get another try.
        let ms = Duration::from_millis;
        assert_eq!(next_part(N, 3, ms(1)), (N, 0));
        assert_eq!(next_part(N, 0, ms(7)), (N, 1));
        assert_eq!(next_part(8 * N, 30, ms(1)), (8 * N, 31));
        assert_eq!(next_part(8 * N, 31, ms(7)), (N, 0));
    }

    const SOON: Duration = Duration::from_secs(20);

    /// `checkpoint`: a checkpoint writes the pages, so the thread can't.
    fn writer_goes_on_after_one_sync(checkpoint: bool) {
        let (cache, io, asked, answer) = setup();
        let writeback = &Writeback::new(cache, io, PAGES, PAGES);
        std::thread::scope(|s| {
            let ((send, go_on), (paused, is_paused), (start, started)) =
                (channel(), channel(), channel());
            if checkpoint {
                s.spawn(move || {
                    let file = writeback.pause().unwrap();
                    paused.send(()).unwrap();
                    started.recv().unwrap();
                    writeback.flush(&file)
                });
                is_paused.recv().unwrap();
            }
            s.spawn(move || {
                writeback.throttle();
                send.send(()).unwrap();
            });
            if checkpoint {
                assert!(go_on.recv_timeout(Duration::from_millis(100)).is_err());
                start.send(()).unwrap();
            }
            asked.recv_timeout(SOON).unwrap();
            assert!(go_on.try_recv().is_err(), "there is no room yet");
            answer.send(true).unwrap();
            // The next sync has started, and gets no answer before the writer goes on.
            let next = asked.recv_timeout(SOON);
            let went_on = go_on.recv_timeout(SOON);
            drop(answer);
            next.expect("one sync for all pages");
            went_on.expect("still waiting");
        });
    }

    #[test]
    fn writers_wait_for_one_sync_and_not_for_all() {
        writer_goes_on_after_one_sync(false);
    }

    #[test]
    fn writers_wait_for_one_sync_of_a_checkpoint() {
        writer_goes_on_after_one_sync(true);
    }

    #[test]
    fn a_checkpoint_waits_for_one_sync_and_not_for_all() {
        let (cache, io, asked, answer) = setup();
        let writeback = &Writeback::new(cache, io, 10 * PAGES, 10 * PAGES);
        writeback.throttle();
        asked.recv_timeout(SOON).unwrap();
        std::thread::scope(|s| {
            let ((send, paused), (go_on, resume)) = (channel(), channel::<()>());
            s.spawn(move || {
                let _file = writeback.pause();
                send.send(()).unwrap();
                let _ = resume.recv();
            });
            while !writeback.shared.next.is_locked() {
                std::thread::yield_now();
            }
            answer.send(true).unwrap();
            let is_paused = paused.recv_timeout(SOON);
            let synced_too = asked.try_recv();
            // The thread goes on by itself afterwards.
            drop(go_on);
            let next = asked.recv_timeout(SOON);
            drop(answer);
            is_paused.expect("still waiting");
            assert!(synced_too.is_err());
            next.expect("the other pages");
        });
    }

    #[test]
    fn writers_wait_earlier_and_earlier_during_a_checkpoint() {
        const N: usize = PAGES_PER_SYNC;
        let cache = Arc::new(PageCache::new(CacheBudget::new(1_000)));
        let change = |pages: usize| {
            for id in 0..pages as u64 {
                cache.put_dirty(id, Page::new(PageKind::Overflow, 1));
            }
        };
        let io = Arc::new(SimIo::new());
        let writeback = &Writeback::new(cache.clone(), io, 32 * N, 4 * N);
        let limit = || writeback.shared.state.lock().limit;
        change(24 * N);
        let file = writeback.pause().unwrap();
        writeback.flush(&file).unwrap();
        assert_eq!(limit(), 32 * N, "no checkpoint");

        change(24 * N);
        let slow_down = writeback.slow_down();
        assert_eq!(limit(), 24 * N, "no more than there are");
        writeback.flush(&file).unwrap();
        assert_eq!(limit(), 12 * N);
        change(24 * N);
        writeback.flush(&file).unwrap();
        assert_eq!(limit(), 4 * N);

        // The thread can't write anything, as we have `file`.
        change(5 * N);
        std::thread::scope(|s| {
            let (send, go_on) = channel();
            s.spawn(move || {
                writeback.throttle();
                send.send(()).unwrap();
            });
            let waits = go_on.recv_timeout(Duration::from_millis(100)).is_err();
            drop(slow_down);
            let went_on = go_on.recv_timeout(SOON);
            drop(file);
            assert!(waits);
            went_on.expect("still waiting after the checkpoint");
        });
        assert_eq!(limit(), 32 * N);
    }

    #[test]
    fn a_flush_lets_go_of_pages_after_their_sync() {
        let (cache, io, asked, answer) = setup();
        // The thread ends, so that its own small cache does not keep the page.
        let get = |id| Arc::downgrade(&cache.get(&*io, id).unwrap());
        let (first, last) =
            std::thread::scope(|s| s.spawn(|| (get(0), get(PAGES as u64 - 1))).join().unwrap());
        std::thread::scope(|s| {
            s.spawn(|| flush_all(&cache, &*io));
            asked.recv_timeout(SOON).unwrap();
            answer.send(true).unwrap();
            asked.recv_timeout(SOON).unwrap();
            (0..PAGES as u64).for_each(|id| cache.remove(id));
            let held = [&first, &last].map(|page| page.strong_count() > 0);
            drop(answer);
            assert_eq!(held, [false, true]);
        });
    }
}
