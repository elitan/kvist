//! Crashes at any moment of a checkpoint, a vacuum or a recovery, with commits running alongside.
//!
//! The deterministic simulation in `dst` only crashes between two operations of one thread. Here,
//! every write and sync of a real multi-threaded run is recorded. Any prefix of that recording is
//! a possible crash: what was synced is there, and anything later may be there, missing or torn.

use std::collections::{BTreeMap, BTreeSet};
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, mpsc};
use std::time::Duration;

use parking_lot::Mutex;
use rand::rngs::StdRng;
use rand::{Rng, SeedableRng};

use crate::page::PAGE_SIZE;
use crate::superblock::{SUPERBLOCK_A_PAGE, SUPERBLOCK_B_PAGE};
use crate::{
    Clock, KvistStore, OnlineCheckpoint, Result, SimClock, SimIo, StorageIo, StoreConfig,
    SystemClock, WriteBatch,
};

const DATA: usize = 0;
const WAL: usize = 1;
const SUPERBLOCKS: [u64; 2] = [
    SUPERBLOCK_A_PAGE * PAGE_SIZE as u64,
    SUPERBLOCK_B_PAGE * PAGE_SIZE as u64,
];

enum Event {
    Write(usize, u64, Vec<u8>),
    Truncate(usize, u64),
    /// Everything before the event with this number is on disk.
    Synced(usize, usize),
    /// Two threads wrote to a file at once. The older content could end up on top.
    Overlap,
    /// The commit `n` of writer `t` was acknowledged.
    Acked(u32, u32),
}

type Log = Arc<Mutex<Vec<Event>>>;

struct RecordingIo {
    inner: SimIo,
    file: usize,
    log: Log,
    /// Makes room for commits in the middle of a checkpoint.
    sync_time: Duration,
    writing: Mutex<()>,
}

impl StorageIo for RecordingIo {
    fn read_at(&self, o: u64, b: &mut [u8]) -> Result<usize> {
        self.inner.read_at(o, b)
    }
    fn write_at(&self, o: u64, b: &[u8]) -> Result<()> {
        let alone = self.writing.try_lock();
        if alone.is_none() {
            self.log.lock().push(Event::Overlap);
        }
        if self.file == DATA && !self.sync_time.is_zero() {
            std::thread::sleep(self.sync_time / 10);
        }
        let mut log = self.log.lock();
        log.push(Event::Write(self.file, o, b.to_vec()));
        self.inner.write_at(o, b)
    }
    fn sync(&self) -> Result<()> {
        let start = self.log.lock().len();
        std::thread::sleep(self.sync_time);
        self.log.lock().push(Event::Synced(self.file, start));
        // Only this recording decides what is durable.
        Ok(())
    }
    fn len(&self) -> Result<u64> {
        self.inner.len()
    }
    fn truncate(&self, len: u64) -> Result<()> {
        let mut log = self.log.lock();
        log.push(Event::Truncate(self.file, len));
        self.inner.truncate(len)
    }
}

type Files = [Vec<u8>; 2];

/// What the files can look like after a crash right after the first `cut` events.
fn crash(before: &Files, log: &[Event], cut: usize, rng: &mut StdRng) -> Files {
    let mut files = before.clone();
    let mut durable = [0; 2];
    for ev in &log[..cut] {
        if let Event::Synced(f, start) = *ev {
            durable[f] = durable[f].max(start);
        }
    }
    // Usually some of the later writes made it, but sometimes none or all.
    let chance = [0.0, 0.5, 0.9, 1.0][rng.random_range(0..4)];
    for (i, ev) in log[..cut].iter().enumerate() {
        match ev {
            Event::Write(f, offset, data) => {
                let mut n = data.len();
                if i >= durable[*f] {
                    if !rng.random_bool(chance) {
                        continue;
                    }
                    if chance < 1.0 && rng.random_bool(0.3) {
                        // A superblock only uses the start of its page.
                        let most = if rng.random() { n } else { n.min(100) };
                        n = rng.random_range(0..most);
                    }
                }
                let (file, start) = (&mut files[*f], *offset as usize);
                if file.len() < start + n {
                    // `resize` goes byte by byte in a debug build.
                    file.extend_from_slice(&vec![0; start + n - file.len()]);
                }
                file[start..start + n].copy_from_slice(&data[..n]);
            }
            Event::Truncate(f, len) if i < durable[*f] || rng.random_bool(chance) => {
                files[*f].resize(*len as usize, 0);
            }
            _ => {}
        }
    }
    files
}

/// Open `files`, recording all changes to them.
fn open(files: &Files, sync_time: Duration, retention: Option<Duration>) -> (KvistStore, Log) {
    let clock = Arc::new(SystemClock);
    // 12 KiB ensures > 10 checkpoints even when parallel cross-branch writers finish the 1,000
    // commits much faster during online `write_in_advance()`.
    open_with(files, sync_time, retention, 12 * 1024, clock)
}

fn open_with(
    files: &Files,
    sync_time: Duration,
    retention: Option<Duration>,
    auto_checkpoint_wal_bytes: u64,
    clock: Arc<dyn Clock>,
) -> (KvistStore, Log) {
    let log = Log::default();
    let io = |file: usize| {
        Arc::new(RecordingIo {
            inner: SimIo::with_contents(files[file].clone()),
            file,
            log: log.clone(),
            sync_time,
            writing: Mutex::default(),
        })
    };
    let config = StoreConfig {
        cache_pages: Some(64),
        auto_checkpoint_wal_bytes,
        history_retention: retention,
        max_replay_steps: 100,
        ..StoreConfig::default()
    };
    let store = KvistStore::open_with_io(io(DATA), io(WAL), clock, config);
    (store.expect("recovery failed"), log)
}

fn branch(t: u32) -> &'static str {
    ["main", "dev"][t as usize % 2]
}

/// Commit `n` of writer `t` adds one key, and overwrites the number of the last commit.
fn commit(store: &KvistStore, t: u32, n: u32) {
    let mut wb = WriteBatch::new(branch(t));
    // Now and then a value that needs overflow pages.
    let size = if n.is_multiple_of(40) { 9_000 } else { 100 };
    wb.put(format!("{t}/{n:06}"), n.to_string().repeat(size / 6));
    wb.put(format!("{t}/last"), n.to_string());
    store.commit(wb).unwrap();
}

/// Every commit is there completely or not at all, without gaps, and none is lost that was
/// acknowledged. Returns the last commit of each writer.
fn verify(store: &KvistStore, writers: u32, acked: &BTreeMap<u32, u32>) -> Vec<u32> {
    let mut last = Vec::new();
    for t in 0..writers {
        let snap = store.read_branch(branch(t)).unwrap();
        let mut rows = snap.scan_prefix(format!("{t}/").as_bytes()).unwrap();
        let n = match rows.pop() {
            Some((key, val)) => {
                assert_eq!(key, format!("{t}/last").into_bytes());
                String::from_utf8(val).unwrap().parse::<u32>().unwrap()
            }
            None => 0,
        };
        let known = acked.get(&t).copied().unwrap_or(0);
        assert!(n >= known, "writer {t} lost commits {n}..{known}");
        assert_eq!(rows.len(), n as usize);
        for (i, (key, val)) in (1..).zip(rows) {
            assert_eq!(key, format!("{t}/{i:06}").into_bytes());
            assert!(val.starts_with(i.to_string().as_bytes()));
        }
        last.push(n);
    }
    last
}

// The longer the history, the more of it a checkpoint writes without locking out writers.

#[test]
fn a_crash_at_any_moment_loses_nothing_without_history() {
    crash_at_any_moment(1, 0, Some(Duration::ZERO));
}

#[test]
fn a_crash_at_any_moment_loses_nothing_with_a_short_history() {
    crash_at_any_moment(2, 300, Some(Duration::from_millis(60)));
}

#[test]
fn a_crash_at_any_moment_loses_nothing_with_all_history() {
    let online = crash_at_any_moment(3, 3_000, None);
    assert!(online > 10, "{online}");
}

/// Returns the number of checkpoints that wrote history without locking out writers.
fn crash_at_any_moment(seed: u64, sync_us: u64, retention: Option<Duration>) -> u64 {
    const WRITERS: u32 = 4;
    let mut rng = StdRng::seed_from_u64(seed);
    let sync_time = Duration::from_micros(sync_us);
    let empty = [Vec::new(), Vec::new()];
    let (store, log) = open(&empty, sync_time, retention);
    store.create_branch("dev", "main").unwrap();
    let ready = log.lock().len();
    let stop = AtomicBool::new(false);
    std::thread::scope(|sc| {
        let writers: Vec<_> = (0..WRITERS)
            .map(|t| {
                let (store, log) = (&store, &log);
                sc.spawn(move || {
                    for n in 1..=250 {
                        commit(store, t, n);
                        log.lock().push(Event::Acked(t, n));
                    }
                })
            })
            .collect();
        let (store, stop) = (&store, &stop);
        sc.spawn(move || {
            let mut i = 0;
            while !stop.load(Ordering::Relaxed) {
                i += 1;
                match i % 5 {
                    0 => {
                        store.vacuum().unwrap();
                    }
                    1 => store.checkpoint().unwrap(),
                    // As a backup does it. The copy has to be a complete database.
                    2 => {
                        let reader = store.read_checkpoint().unwrap();
                        let pages = 0..reader.total_pages();
                        let copy = pages.flat_map(|p| reader.read_page(p).unwrap());
                        let copy = [copy.collect(), Vec::new()];
                        drop(reader);
                        verify(
                            &open(&copy, Duration::ZERO, None).0,
                            WRITERS,
                            &Default::default(),
                        );
                    }
                    _ => {
                        let name = format!("tmp{i}");
                        store.create_branch(&name, "main").unwrap();
                        store.delete_branch(&name).unwrap();
                    }
                }
            }
        });
        for w in writers {
            w.join().unwrap();
        }
        stop.store(true, Ordering::Relaxed);
    });
    assert!(store.stats().checkpoint_generation > 10);
    let online = store.stats().online_checkpoints;
    // Checkpoints wrote pages while commits changed them.
    store.checkpoint().unwrap();
    store.check_cache();
    assert_eq!(store.audit().unwrap().leaked, []);
    drop(store);

    let log = log.lock();
    assert!(!log.iter().any(|ev| matches!(ev, Event::Overlap)));
    let is_superblock =
        |i: &usize| matches!(&log[*i], Event::Write(DATA, o, _) if SUPERBLOCKS.contains(o));
    let superblocks: Vec<usize> = (ready..log.len()).filter(is_superblock).collect();
    for i in 0..200 {
        // Half of them close to the most delicate moment: from before the first superblock of a
        // checkpoint until after the reset of the WAL.
        let cut = if i % 2 == 0 {
            let near = superblocks[rng.random_range(0..superblocks.len())];
            (near + rng.random_range(0..8)).clamp(ready + 2, log.len() + 2) - 2
        } else {
            rng.random_range(ready..=log.len())
        };
        let mut acked = BTreeMap::new();
        for ev in &log[..cut] {
            if let Event::Acked(t, n) = *ev {
                acked.insert(t, n);
            }
        }
        let files = crash(&empty, &log, cut, &mut rng);
        let (store, again) = open(&files, Duration::ZERO, Some(Duration::ZERO));
        let last = verify(&store, WRITERS, &acked);
        // Not one page may have two uses. A crash during a vacuum can leave some unused.
        store.audit().unwrap();

        // What was recovered counts as committed: crash again, during or right after recovery.
        let recovered = again.lock().len();
        commit(&store, 0, last[0] + 1);
        store.checkpoint().unwrap();
        store.vacuum().unwrap();
        commit(&store, 1, last[1] + 1);
        let end = again.lock().len();
        verify(&store, WRITERS, &acked);
        assert_eq!(store.audit().unwrap().leaked, []);
        drop(store);
        let cuts = [rng.random_range(0..=recovered), rng.random_range(0..=end)];
        for cut in cuts {
            let files = crash(&files, &again.lock(), cut, &mut rng);
            let (store, _) = open(&files, Duration::ZERO, None);
            verify(&store, WRITERS, &acked);
        }
    }
    online
}

/// A vacuum makes a checkpoint without the old commits, then hands out the pages that only those
/// used, and makes another checkpoint. In between, commits and the second checkpoint already write
/// to these pages, while the superblock is still that of the first one.
fn crash_during_vacuums(seeds: std::ops::Range<u64>) {
    const WRITERS: u32 = 3;
    let (mut cuts, mut reused, mut acked_between) = (0, 0, 0);
    for seed in seeds {
        let mut rng = StdRng::seed_from_u64(seed);
        let empty = [Vec::new(), Vec::new()];
        let sync_time = Duration::from_micros(300);
        // Only the vacuum makes checkpoints.
        let clock = Arc::new(SimClock::new(1_000_000));
        let (store, log) = open_with(&empty, sync_time, Some(Duration::ZERO), 0, clock.clone());
        store.create_branch("dev", "main").unwrap();
        for n in 1..=5 {
            commit(&store, 0, n);
            log.lock().push(Event::Acked(0, n));
        }
        store.create_snapshot("keep", "main").unwrap();
        let kept = store.read_snapshot("keep").unwrap().range(None, None);
        let kept = kept.unwrap();
        let (stop, mut vacuums) = (AtomicBool::new(false), Vec::new());
        std::thread::scope(|sc| {
            for t in 0..WRITERS {
                let (store, log, stop) = (&store, &log, &stop);
                sc.spawn(move || {
                    for n in if t == 0 { 6 } else { 1 }.. {
                        if stop.load(Ordering::Relaxed) {
                            return;
                        }
                        commit(store, t, n);
                        log.lock().push(Event::Acked(t, n));
                    }
                });
            }
            for _ in 0..4 {
                // These are too new for the vacuum, and enough history to write some of it early.
                clock.advance(10);
                let enough = store.stats().wal_lsn + 200;
                while store.stats().wal_lsn < enough {
                    std::thread::sleep(Duration::from_millis(1));
                }
                let start = log.lock().len();
                let freed = store.vacuum().unwrap().pages_freed;
                vacuums.push((start, log.lock().len(), freed));
            }
            stop.store(true, Ordering::Relaxed);
        });
        assert!(store.stats().online_checkpoints > 0);
        drop(store);

        let log = log.lock();
        for (start, end, freed) in vacuums {
            let superblocks: Vec<usize> = (start..end)
                .filter(|&i| matches!(&log[i], Event::Write(DATA, o, _) if SUPERBLOCKS.contains(o)))
                .collect();
            // The first checkpoint is done, and the second one has not switched yet.
            let &[_, first, second, ..] = &superblocks[..] else {
                continue;
            };
            assert!(freed > 0);
            let written = |events: &[Event]| -> BTreeSet<u64> {
                let writes = events.iter().filter_map(|ev| match ev {
                    Event::Write(DATA, o, data) => {
                        Some(o / PAGE_SIZE as u64..(o + data.len() as u64) / PAGE_SIZE as u64)
                    }
                    _ => None,
                });
                writes.flatten().collect()
            };
            let (old, new) = (written(&log[..start]), written(&log[first + 1..second]));
            reused += new.intersection(&old).count();
            let acks = log[first..second].iter();
            acked_between += acks.filter(|ev| matches!(ev, Event::Acked(..))).count();
            for cut in first..=second + 1 {
                cuts += 1;
                let mut acked = BTreeMap::new();
                for ev in &log[..cut] {
                    if let Event::Acked(t, n) = *ev {
                        acked.insert(t, n);
                    }
                }
                let files = crash(&empty, &log, cut, &mut rng);
                let (store, _) = open(&files, Duration::ZERO, Some(Duration::ZERO));
                let last = verify(&store, WRITERS, &acked);
                let snap = store.read_snapshot("keep").unwrap();
                assert!(snap.range(None, None).unwrap() == kept);
                store.audit().unwrap();
                commit(&store, 1, last[1] + 1);
                store.vacuum().unwrap();
                verify(&store, WRITERS, &acked);
                assert_eq!(store.audit().unwrap().leaked, []);
            }
        }
    }
    println!("{cuts} crashes, {reused} pages used again, {acked_between} commits in between");
    assert!(cuts > 0 && reused > 0 && acked_between > 0);
}

// Three tests, so that they can run at the same time.

#[test]
fn a_crash_between_the_checkpoints_of_a_vacuum_loses_nothing_seeds_0_and_1() {
    crash_during_vacuums(0..2);
}

#[test]
fn a_crash_between_the_checkpoints_of_a_vacuum_loses_nothing_seeds_2_and_3() {
    crash_during_vacuums(2..4);
}

#[test]
fn a_crash_between_the_checkpoints_of_a_vacuum_loses_nothing_seeds_4_and_5() {
    crash_during_vacuums(4..6);
}

/// Blocks the first write to the file after `armed` was set, until told to go on.
struct GatedIo {
    inner: SimIo,
    armed: AtomicBool,
    started: mpsc::Sender<()>,
    resume: Mutex<mpsc::Receiver<()>>,
}

impl GatedIo {
    /// Also returns what tells that the write has started, and what lets it go on.
    fn new() -> (Arc<Self>, mpsc::Receiver<()>, mpsc::Sender<()>) {
        let (started, on_start) = mpsc::channel();
        let (go, resume) = mpsc::channel();
        let io = Self {
            inner: SimIo::new(),
            armed: AtomicBool::new(false),
            started,
            resume: Mutex::new(resume),
        };
        (Arc::new(io), on_start, go)
    }
}

impl StorageIo for GatedIo {
    fn read_at(&self, o: u64, b: &mut [u8]) -> Result<usize> {
        self.inner.read_at(o, b)
    }
    fn write_at(&self, o: u64, b: &[u8]) -> Result<()> {
        if self.armed.swap(false, Ordering::SeqCst) {
            self.started.send(()).unwrap();
            self.resume.lock().recv().unwrap();
        }
        self.inner.write_at(o, b)
    }
    fn sync(&self) -> Result<()> {
        self.inner.sync()
    }
    fn len(&self) -> Result<u64> {
        self.inner.len()
    }
    fn truncate(&self, len: u64) -> Result<()> {
        self.inner.truncate(len)
    }
}

/// Checkpoints used to keep everybody waiting while they wrote the whole history.
#[test]
fn reads_and_commits_go_on_during_a_checkpoint() {
    let (data, on_start, go) = GatedIo::new();
    let wal = Arc::new(SimIo::new());
    let open = || {
        let (clock, config) = (Arc::new(SystemClock), StoreConfig::default());
        KvistStore::open_with_io(data.clone(), wal.clone(), clock, config).unwrap()
    };
    let store = open();
    for n in 1..=100 {
        commit(&store, 0, n);
    }
    // Flush dirty pages so the background writeback thread cannot steal the gate before the
    // checkpoint thread acquires `checkpoint_lock`.
    store.checkpoint().unwrap();
    let generation = store.stats().checkpoint_generation;
    data.armed.store(true, Ordering::SeqCst);
    let checkpoint = std::thread::spawn({
        let store = store.clone();
        move || store.checkpoint().unwrap()
    });
    on_start.recv().unwrap();
    assert!(
        store.is_checkpoint_locked(),
        "checkpoint thread must hold checkpoint_lock when the gate fires"
    );

    // The checkpoint is stuck. If one of these waits for it, the test times out.
    let (done, all_done) = mpsc::channel();
    std::thread::spawn({
        let store = store.clone();
        move || {
            assert!(store.get("main", b"0/last").unwrap().is_some());
            for n in 101..=150 {
                commit(&store, 0, n);
            }
            store.create_branch("late", "main").unwrap();
            done.send(()).unwrap();
        }
    });
    let timeout = Duration::from_secs(30);
    all_done.recv_timeout(timeout).expect("blocked");
    assert_eq!(store.stats().checkpoint_generation, generation);
    go.send(()).unwrap();
    checkpoint.join().unwrap();

    // It includes everything that came in meanwhile, so the WAL is not needed any more.
    assert_eq!(store.stats().wal_bytes, 0);
    let commits =
        |s: &KvistStore| -> Vec<_> { s.latest_commits(usize::MAX).iter().map(|c| c.id).collect() };
    let before = commits(&store);
    drop(store);
    data.inner.drop_unsynced();
    wal.drop_unsynced();
    let store = open();
    assert_eq!(commits(&store), before);
    assert_eq!(verify(&store, 1, &BTreeMap::from([(0, 150)])), [150]);
    store.read_branch("late").unwrap();
}

/// The checkpoint has written the old commits without the writer lock, and still needs them.
#[test]
fn a_vacuum_removes_no_commits_during_a_checkpoint() {
    let (data, on_start, go) = GatedIo::new();
    let wal = Arc::new(SimIo::new());
    let clock = Arc::new(SimClock::new(1_000_000));
    let open = || {
        let config = StoreConfig {
            history_retention: Some(Duration::ZERO),
            online_checkpoint: OnlineCheckpoint::EARLY,
            ..StoreConfig::default()
        };
        KvistStore::open_with_io(data.clone(), wal.clone(), clock.clone(), config).unwrap()
    };
    let store = open();
    for n in 1..=100 {
        commit(&store, 0, n);
    }
    // Flush dirty pages so the background writeback thread cannot steal the gate before the
    // checkpoint thread acquires `checkpoint_lock`.
    store.checkpoint().unwrap();
    clock.advance(10);
    let commits = store.stats().commits;
    data.armed.store(true, Ordering::SeqCst);
    std::thread::scope(|sc| {
        let checkpoint = sc.spawn(|| store.checkpoint());
        on_start.recv().unwrap();
        assert!(
            store.is_checkpoint_locked(),
            "checkpoint thread must hold checkpoint_lock when the gate fires"
        );
        let vacuum = sc.spawn(|| store.vacuum());
        std::thread::sleep(Duration::from_millis(100));
        let during = store.stats().commits;
        go.send(()).unwrap();
        checkpoint.join().unwrap().unwrap();
        assert!(vacuum.join().unwrap().unwrap().commits_removed > 50);
        assert_eq!(during, commits);
    });
    assert!(store.stats().online_checkpoints > 0);
    drop(store);
    data.inner.drop_unsynced();
    wal.drop_unsynced();
    assert_eq!(verify(&open(), 1, &BTreeMap::from([(0, 100)])), [100]);
}

/// Condition 1: commits running during `shrink_data_file`'s off-lock `write_in_advance` can
/// allocate pages past the pre-shrink tail; the final `truncate` must use the live `next_page_id`
/// read under `write_state`, never the pre-drop length.
#[test]
fn online_shrink_commits_during_write_in_advance_never_truncated() {
    let (data, on_start, go) = GatedIo::new();
    let wal = Arc::new(SimIo::new());
    let clock = Arc::new(SimClock::new(1_000_000));
    let open = || {
        let config = StoreConfig {
            history_retention: None,
            online_checkpoint: OnlineCheckpoint::EARLY,
            auto_checkpoint_wal_bytes: 0,
            ..StoreConfig::default()
        };
        KvistStore::open_with_io(data.clone(), wal.clone(), clock.clone(), config).unwrap()
    };
    let store = open();
    // Build 100 commits (> 1 full Meta page so `write_history` writes to disk off-lock), then
    // allocate > 300 tail pages via a failed batch so `shrink_data_file` crosses
    // `MIN_SHRINK_PAGES` (256) on a no-op vacuum.
    for n in 1..=100 {
        commit(&store, 0, n);
    }
    store.vacuum().unwrap();
    let mut wb = WriteBatch::new("main");
    for i in 0..80u32 {
        wb.put(format!("tail/{i:04}"), vec![7u8; 20_000]);
    }
    wb.put(vec![0xFF; 5_000], "too long");
    assert!(store.commit(wb).is_err());
    let tail_before = store.stats().next_page_id;
    let online_before = store.stats().online_checkpoints;

    // Gate the first write of `shrink_data_file`'s `write_in_advance` (`write_history`).
    data.armed.store(true, Ordering::SeqCst);
    let vacuum = std::thread::spawn({
        let store = store.clone();
        move || store.vacuum().unwrap()
    });
    on_start.recv().unwrap();

    // While `shrink_data_file` is paused off-lock, commits must NOT block and may allocate pages.
    let (done, all_done) = mpsc::channel();
    std::thread::spawn({
        let store = store.clone();
        move || {
            for n in 101..=140 {
                commit(&store, 0, n);
            }
            done.send(()).unwrap();
        }
    });
    all_done
        .recv_timeout(Duration::from_secs(30))
        .expect("commits blocked during shrink_data_file");
    go.send(()).unwrap();

    let report = vacuum.join().unwrap();
    assert!(report.pages_truncated >= 256, "{report:?}");
    assert!(store.stats().online_checkpoints > online_before);
    let stats = store.stats();
    assert!(stats.next_page_id < tail_before);
    assert!(data.inner.len().unwrap() <= stats.next_page_id * PAGE_SIZE as u64);
    assert_eq!(store.audit().unwrap().leaked, []);

    drop(store);
    data.inner.drop_unsynced();
    wal.drop_unsynced();
    let reopened = open();
    assert_eq!(verify(&reopened, 1, &BTreeMap::from([(0, 140)])), [140]);
    assert_eq!(reopened.audit().unwrap().leaked, []);
}

/// Storage wrapper that fails the Nth mutating operation (`write_at`, `sync`, or `truncate`).
struct FailAtNthIo {
    inner: SimIo,
    armed: AtomicBool,
    target: usize,
    count: std::sync::atomic::AtomicUsize,
    fired: AtomicBool,
}

impl FailAtNthIo {
    fn new(inner: SimIo, target: usize) -> Arc<Self> {
        Arc::new(Self {
            inner,
            armed: AtomicBool::new(false),
            target,
            count: std::sync::atomic::AtomicUsize::new(0),
            fired: AtomicBool::new(false),
        })
    }

    fn maybe_fail(&self) -> Result<()> {
        if self.armed.load(Ordering::SeqCst)
            && self.count.fetch_add(1, Ordering::SeqCst) == self.target
        {
            self.fired.store(true, Ordering::SeqCst);
            return Err(crate::StoreError::Io(std::io::Error::other(
                "injected disk full",
            )));
        }
        Ok(())
    }
}

impl StorageIo for FailAtNthIo {
    fn read_at(&self, o: u64, b: &mut [u8]) -> Result<usize> {
        self.inner.read_at(o, b)
    }
    fn write_at(&self, o: u64, b: &[u8]) -> Result<()> {
        self.maybe_fail()?;
        self.inner.write_at(o, b)
    }
    fn sync(&self) -> Result<()> {
        self.maybe_fail()?;
        self.inner.sync()
    }
    fn len(&self) -> Result<u64> {
        self.inner.len()
    }
    fn truncate(&self, len: u64) -> Result<()> {
        self.maybe_fail()?;
        self.inner.truncate(len)
    }
}

/// Condition 2: inject an I/O error at every single write, sync, and truncate step of
/// `shrink_data_file` (`write_in_advance` + `checkpoint_and_trim_tail` + `truncate`). No pages
/// may be lost in memory or after recovery, and a follow-up vacuum must reclaim everything.
#[test]
fn shrink_error_at_every_step_preserves_pages_and_recovers() {
    // Build a base snapshot with > 25 commits and > 300 free tail pages ready to shrink.
    let base_data = Arc::new(SimIo::new());
    let base_wal = Arc::new(SimIo::new());
    let clock = Arc::new(SimClock::new(1_000_000));
    let config = StoreConfig {
        history_retention: None,
        online_checkpoint: OnlineCheckpoint::EARLY,
        auto_checkpoint_wal_bytes: 0,
        ..StoreConfig::default()
    };
    {
        let store = KvistStore::open_with_io(
            base_data.clone(),
            base_wal.clone(),
            clock.clone(),
            config.clone(),
        )
        .unwrap();
        for n in 1..=100 {
            commit(&store, 0, n);
        }
        store.vacuum().unwrap();
        let mut wb = WriteBatch::new("main");
        for i in 0..80u32 {
            wb.put(format!("tail/{i:04}"), vec![3u8; 20_000]);
        }
        wb.put(vec![0xFF; 5_000], "too long");
        assert!(store.commit(wb).is_err());
        store.checkpoint().unwrap();
    }
    let read_all = |io: &SimIo| -> Vec<u8> {
        let len = io.len().unwrap() as usize;
        let mut buf = vec![0u8; len];
        let n = io.read_at(0, &mut buf).unwrap();
        buf.truncate(n);
        buf
    };
    let saved_data = read_all(&base_data);
    let saved_wal = read_all(&base_wal);

    let mut failed_steps = 0usize;
    for target in 0..200usize {
        let data = FailAtNthIo::new(SimIo::with_contents(saved_data.clone()), target);
        let wal = Arc::new(SimIo::with_contents(saved_wal.clone()));
        let store =
            KvistStore::open_with_io(data.clone(), wal.clone(), clock.clone(), config.clone())
                .unwrap();
        // Warm `gc.refs` only if needed, then arm fault injection for the shrink vacuum.
        let before = store.stats();
        data.armed.store(true, Ordering::SeqCst);
        let res = store.vacuum();
        data.armed.store(false, Ordering::SeqCst);

        if !data.fired.load(Ordering::SeqCst) {
            // Reached past the last I/O operation of shrink: this run must succeed and shrink.
            let report = res.unwrap();
            assert!(report.pages_truncated >= 256, "target={target}: {report:?}");
            break;
        }
        assert!(
            res.is_err(),
            "target={target}: injected error must fail vacuum"
        );
        failed_steps += 1;

        // If the superblock did not advance, in-memory `next_page_id` and `free_pages` must not
        // have lost the drained tail.
        let after = store.stats();
        if after.checkpoint_generation == before.checkpoint_generation {
            assert!(
                after.next_page_id >= before.next_page_id,
                "target={target}: next_page_id shrunk on failed checkpoint: {before:?} -> {after:?}"
            );
            assert!(
                after.free_pages >= before.free_pages.saturating_sub(64),
                "target={target}: drained tail pages lost on failure: {before:?} -> {after:?}"
            );
        }

        // Simulate crash + reopen + clean recovery + follow-up shrink.
        drop(store);
        data.inner.drop_unsynced();
        wal.drop_unsynced();
        let reopened = KvistStore::open_with_io(data, wal, clock.clone(), config.clone()).unwrap();
        assert_eq!(verify(&reopened, 1, &BTreeMap::from([(0, 100)])), [100]);
        assert_eq!(reopened.audit().unwrap().leaked, []);
        let rep = reopened.vacuum().unwrap();
        assert!(
            reopened.stats().next_page_id < before.next_page_id || rep.pages_truncated > 0,
            "target={target}: follow-up vacuum must finish shrinking"
        );
        assert_eq!(reopened.audit().unwrap().leaked, []);
    }
    assert!(
        failed_steps >= 6,
        "expected failures across history, flush, meta, sb1, sb2, truncate; got {failed_steps}"
    );
}

/// Condition 3: power cut at every single disk write, sync, and truncate during online
/// `shrink_data_file` while concurrent writers commit across the superblock flip.
#[test]
fn power_cut_during_online_shrink_with_concurrent_commits_loses_nothing() {
    let mut rng = StdRng::seed_from_u64(0x5A1C_9001);
    let empty = [Vec::new(), Vec::new()];
    let clock = Arc::new(SimClock::new(1_000_000));
    let (store, log) = open_with(
        &empty,
        Duration::from_micros(300),
        Some(Duration::ZERO),
        0,
        clock.clone(),
    );

    // 1. Seed > 100 commits so `write_in_advance` writes full history Meta pages off-lock.
    store.create_branch("dev", "main").unwrap();
    for n in 1..=105 {
        commit(&store, 0, n);
        log.lock().push(Event::Acked(0, n));
    }
    commit(&store, 1, 1);
    log.lock().push(Event::Acked(1, 1));
    // 2. Allocate `low_br` (~200 pages) followed by `tail_br` (~500 pages at the tail).
    store.create_branch("low_br", "main").unwrap();
    let mut low_wb = WriteBatch::new("low_br");
    for i in 0..50u32 {
        low_wb.put(format!("low/{i:04}"), vec![4u8; 20_000]);
    }
    store.commit(low_wb).unwrap();
    store.create_branch("tail_br", "main").unwrap();
    let mut tail_wb = WriteBatch::new("tail_br");
    for i in 0..120u32 {
        tail_wb.put(format!("tail/{i:04}"), vec![5u8; 20_000]);
    }
    store.commit(tail_wb).unwrap();
    // 3. Delete `low_br` and vacuum: frees ~200 low pages into `free_pages` without shrinking
    //    because `tail_br` is still live at the tail.
    store.delete_branch("low_br").unwrap();
    store.vacuum().unwrap();
    // 4. Now delete `tail_br` and run `vacuum()` while 2 concurrent writers allocate from the low
    //    `free_pages` pool: `vacuum()` frees and online-shrinks `tail_br`'s ~500 tail pages!
    store.delete_branch("tail_br").unwrap();

    let stop = AtomicBool::new(false);
    let mut shrink_window = (0usize, 0usize);
    let mut truncated = 0usize;
    std::thread::scope(|sc| {
        for t in 0..2u32 {
            let (store, log, stop) = (&store, &log, &stop);
            sc.spawn(move || {
                for n in if t == 0 { 106 } else { 2 }.. {
                    if stop.load(Ordering::Relaxed) {
                        return;
                    }
                    commit(store, t, n);
                    log.lock().push(Event::Acked(t, n));
                }
            });
        }
        let enough = store.stats().wal_lsn + 10;
        while store.stats().wal_lsn < enough {
            std::thread::sleep(Duration::from_millis(1));
        }
        let start = log.lock().len();
        let rep = store.vacuum().unwrap();
        let end = log.lock().len();
        shrink_window = (start, end);
        truncated = rep.pages_truncated;
        stop.store(true, Ordering::Relaxed);
    });
    assert!(
        truncated >= 256,
        "expected real shrink >= 256 pages, got {truncated}"
    );
    assert!(store.stats().online_checkpoints > 0);
    drop(store);

    let log = log.lock();
    assert!(
        !log.iter().any(|ev| matches!(ev, Event::Overlap)),
        "overlapping data writes observed during online shrink"
    );
    let (start, end) = shrink_window;
    let trunc_pos = (start..end)
        .find(|&i| matches!(log[i], Event::Truncate(DATA, _)))
        .expect("expected Event::Truncate(DATA, _) during shrink");
    let acks_during = log[start..trunc_pos]
        .iter()
        .filter(|ev| matches!(ev, Event::Acked(..)))
        .count();
    assert!(
        acks_during > 0,
        "expected concurrent commits during online shrink before truncate"
    );

    // Crash at every single event around the shrink checkpoint superblock flip and truncate.
    let superblocks: Vec<usize> = (start..trunc_pos)
        .filter(|&i| matches!(&log[i], Event::Write(DATA, o, _) if SUPERBLOCKS.contains(o)))
        .collect();
    assert!(
        superblocks.len() >= 2,
        "expected dual-superblock writes before truncate"
    );
    // Test from the start of the last checkpoint before truncate through the sync after truncate.
    let window_start = superblocks[superblocks.len() - 2]
        .saturating_sub(8)
        .max(start);
    let window_end = (trunc_pos + 2).min(end);
    let mut cuts = 0usize;
    for cut in window_start..=window_end {
        cuts += 1;
        let mut acked = BTreeMap::new();
        for ev in &log[..cut] {
            if let Event::Acked(t, n) = *ev {
                acked.insert(t, n);
            }
        }
        let files = crash(&empty, &log, cut, &mut rng);
        let (reopened, _) = open(&files, Duration::ZERO, Some(Duration::ZERO));
        let last = verify(&reopened, 2, &acked);
        reopened.audit().unwrap();
        commit(&reopened, 0, last[0] + 1);
        reopened.vacuum().unwrap();
        verify(&reopened, 2, &acked);
        assert_eq!(reopened.audit().unwrap().leaked, []);
    }
    assert!(
        cuts >= 10,
        "expected >= 10 crash cuts around shrink flip/truncate, got {cuts}"
    );
}

/// Online shrink with PacificA HA term > 0 must preserve `cluster_id`, `term`, `fenced_term`, and
/// `role` in both superblock slots across crash/reopen, and a Standby or Fenced store must refuse
/// vacuum/shrink without modifying the data file.
#[test]
fn online_shrink_with_term_gt_zero_crash_reopen_keeps_term_trailer_and_rows() {
    use crate::StoreError;
    use crate::superblock::{
        HA_TRAILER_MAGIC, SUPERBLOCK_A_PAGE, SUPERBLOCK_B_PAGE, StoreRole, Superblock,
        SuperblockRole,
    };

    let data = Arc::new(SimIo::new());
    let wal = Arc::new(SimIo::new());
    let clock = Arc::new(SimClock::new(1_000_000));
    let open = || {
        let config = StoreConfig {
            history_retention: None,
            online_checkpoint: OnlineCheckpoint::EARLY,
            auto_checkpoint_wal_bytes: 0,
            ..StoreConfig::default()
        };
        KvistStore::open_with_io(data.clone(), wal.clone(), clock.clone(), config).unwrap()
    };

    let cluster_id: u128 = 0x0123_4567_89ab_cdef_fedc_ba98_7654_3210;
    let store = open();
    store.set_cluster_id(cluster_id).unwrap();
    store.fence(4).unwrap();
    store.promote_to_primary(7).unwrap();

    for n in 1..=100 {
        commit(&store, 0, n);
    }
    store.vacuum().unwrap();

    // Grow tail past `MIN_SHRINK_PAGES` (256) so `shrink_data_file` runs `checkpoint_and_trim_tail`.
    let mut wb = WriteBatch::new("main");
    for i in 0..80u32 {
        wb.put(format!("tail/{i:04}"), vec![7u8; 20_000]);
    }
    wb.put(vec![0xFF; 5_000], "too long");
    assert!(store.commit(wb).is_err());
    let tail_before = store.stats().next_page_id;
    let online_before = store.stats().online_checkpoints;

    let report = store.vacuum().unwrap();
    assert!(report.pages_truncated >= 256, "{report:?}");
    assert!(store.stats().online_checkpoints > online_before);
    assert!(store.stats().next_page_id < tail_before);
    assert_eq!(store.audit().unwrap().leaked, []);

    // Verify both on-disk superblock slots carry the full HA trailer with term=7, fenced_term=4.
    for slot_page in [SUPERBLOCK_A_PAGE, SUPERBLOCK_B_PAGE] {
        let mut raw = [0u8; PAGE_SIZE];
        data.read_at(slot_page * PAGE_SIZE as u64, &mut raw)
            .unwrap();
        assert_eq!(&raw[72..76], &HA_TRAILER_MAGIC);
        let sb = Superblock::decode(&raw).unwrap();
        assert_eq!(sb.cluster_id, cluster_id);
        assert_eq!(sb.term, 7);
        assert_eq!(sb.fenced_term, 4);
        assert_eq!(sb.role, SuperblockRole::Primary);
    }

    // Simulate crash + reopen and confirm HA metadata, rows, and page accounting all survive.
    drop(store);
    data.drop_unsynced();
    wal.drop_unsynced();
    let reopened = open();
    assert_eq!(reopened.cluster_id(), cluster_id);
    assert_eq!(reopened.term(), 7);
    assert_eq!(reopened.fenced_term(), 4);
    assert_eq!(reopened.role(), StoreRole::Primary { term: 7 });
    assert_eq!(verify(&reopened, 1, &BTreeMap::from([(0, 100)])), [100]);
    assert_eq!(reopened.audit().unwrap().leaked, []);

    // A Standby or Fenced store must refuse vacuum/shrink without altering file length.
    let len_before = data.len().unwrap();
    let next_before = reopened.stats().next_page_id;
    reopened.demote_to_standby(8).unwrap();
    assert!(matches!(reopened.vacuum(), Err(StoreError::ReadOnly)));
    assert_eq!(data.len().unwrap(), len_before);
    assert_eq!(reopened.stats().next_page_id, next_before);

    reopened.fence(9).unwrap();
    assert!(matches!(
        reopened.vacuum(),
        Err(StoreError::Fenced { fenced_term: 9, .. })
    ));
    assert_eq!(data.len().unwrap(), len_before);
    assert_eq!(reopened.stats().next_page_id, next_before);
}
