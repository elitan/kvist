//! Disk errors in the part of a checkpoint that runs next to commits.
//!
//! Every write and every sync of a checkpoint fails once, or finds the disk full. Then the process
//! restarts, often after a power cut. For a longer run:
//! `KVIST_FAULT_SEEDS=200 cargo test --release -p kvist-store --test checkpoint_faults`

use std::collections::{BTreeMap, HashSet};
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, Ordering::SeqCst};
use std::time::Duration;

use kvist_store::page::{Page, PageKind};
use kvist_store::{
    Clock, FIRST_DATA_PAGE, KvistStore, OnlineCheckpoint, PAGE_SIZE, Result, SimClock, SimIo,
    StorageIo, StoreConfig, StoreError, WriteBatch,
};
use parking_lot::Mutex;
use rand::prelude::*;
use rand::rngs::StdRng;

const WRITERS: usize = 3;
const CHECKPOINT: &str = "test-checkpoint";
const WRITEBACK: &str = "kvist-writeback";

#[derive(Clone, Copy, Debug, PartialEq, Eq, PartialOrd, Ord)]
enum Fault {
    /// Half of a write gets to the disk.
    Write,
    /// Everything since the last sync is lost, as Linux may do.
    Sync,
    /// From some write on, only places that were written before can be written.
    Full,
    /// Like `Sync`, but in the background writeback, after the checkpoint wrote history.
    WritebackSync,
}

/// What the checkpoint was doing.
#[derive(Clone, Copy, Debug, PartialEq, Eq, PartialOrd, Ord)]
enum Step {
    /// Before the first sync, writers are not locked out.
    History,
    OnlinePages,
    OnlineSync,
    /// Everything between the first sync and the first superblock.
    Rest,
    Superblocks,
}

#[derive(Default)]
struct Control {
    /// The operation to fail: so many of the same kind come before it, in this step if there is one.
    armed: Option<(Fault, Option<Step>, usize)>,
    full: bool,
    failed_in: Option<Step>,
    // Of the running checkpoint:
    wrote_history: bool,
    synced: bool,
    superblocks: usize,
    /// Superblocks written after a failure. There must not be any.
    superblocks_after: usize,
}

#[derive(Default)]
struct Disk {
    io: SimIo,
    is_wal: bool,
    /// Places in the file that have space on the disk.
    allocated: Mutex<HashSet<u64>>,
    control: Arc<Mutex<Control>>,
}

fn thread_is(name: &str) -> bool {
    std::thread::current().name() == Some(name)
}

impl Disk {
    fn new(control: &Arc<Mutex<Control>>, is_wal: bool) -> Arc<Self> {
        Arc::new(Self {
            is_wal,
            control: Arc::clone(control),
            ..Self::default()
        })
    }

    /// Is this the operation that has to fail?
    fn is_due(control: &mut Control, fault: Fault, step: Step) -> bool {
        match &mut control.armed {
            Some((armed, only, _)) if *armed != fault || only.is_some_and(|s| s != step) => false,
            Some((_, _, 0)) => {
                control.armed = None;
                control.failed_in = Some(step);
                true
            }
            Some((_, _, left)) => {
                *left -= 1;
                false
            }
            None => false,
        }
    }
}

impl StorageIo for Disk {
    fn read_at(&self, o: u64, b: &mut [u8]) -> Result<usize> {
        self.io.read_at(o, b)
    }

    fn write_at(&self, o: u64, b: &[u8]) -> Result<()> {
        let mut control = self.control.lock();
        let mut step = Step::Rest;
        if !self.is_wal && thread_is(CHECKPOINT) {
            let pid = o / PAGE_SIZE as u64;
            step = if pid < FIRST_DATA_PAGE {
                control.superblocks += 1;
                control.superblocks_after += usize::from(control.failed_in.is_some());
                Step::Superblocks
            } else if control.synced {
                Step::Rest
            } else {
                let page = Page::from_bytes(pid, b[..PAGE_SIZE].try_into().unwrap()).unwrap();
                if page.kind() == PageKind::Meta {
                    control.wrote_history = true;
                    Step::History
                } else {
                    Step::OnlinePages
                }
            };
            if Self::is_due(&mut control, Fault::Write, step) {
                self.io.write_at(o, &b[..b.len() / 2])?;
                return Err(std::io::Error::other("injected write error").into());
            }
            if Self::is_due(&mut control, Fault::Full, step) {
                control.full = true;
                // Perhaps this one still finds space. The next ones say.
                control.failed_in = None;
            }
        }
        let blocks = o / 4096..(o + b.len() as u64).div_ceil(4096);
        let mut allocated = self.allocated.lock();
        if control.full && blocks.clone().any(|n| !allocated.contains(&n)) {
            if thread_is(CHECKPOINT) {
                control.failed_in.get_or_insert(step);
            }
            return Err(std::io::Error::from(std::io::ErrorKind::StorageFull).into());
        }
        allocated.extend(blocks);
        drop(allocated);
        drop(control);
        if step == Step::History {
            // Lets writeback get in line for the file, so that it goes next.
            std::thread::sleep(Duration::from_millis(2));
        }
        self.io.write_at(o, b)
    }

    fn sync(&self) -> Result<()> {
        let mut control = self.control.lock();
        let due = if self.is_wal {
            false
        } else if thread_is(CHECKPOINT) {
            let step = match (control.superblocks, control.synced) {
                (0, false) => Step::OnlineSync,
                (0, true) => Step::Rest,
                _ => Step::Superblocks,
            };
            control.synced = true;
            Self::is_due(&mut control, Fault::Sync, step)
        } else {
            thread_is(WRITEBACK)
                && control.wrote_history
                && !control.synced
                && Self::is_due(&mut control, Fault::WritebackSync, Step::History)
        };
        if due {
            self.io.drop_unsynced();
            return Err(std::io::Error::other("injected sync error").into());
        }
        self.io.sync()
    }

    fn len(&self) -> Result<u64> {
        self.io.len()
    }

    fn truncate(&self, len: u64) -> Result<()> {
        self.allocated.lock().retain(|&n| n * 4096 < len);
        self.io.truncate(len)
    }
}

/// A database that every run starts from, as making it takes longer than the rest of a run.
struct Start {
    data: Vec<u8>,
    wal: Vec<u8>,
    now_ms: u64,
    acked: Vec<u32>,
    vacuumed: bool,
}

fn contents(io: &SimIo) -> Vec<u8> {
    let mut bytes = vec![0; io.len().unwrap() as usize];
    io.read_at(0, &mut bytes).unwrap();
    bytes
}

impl Start {
    fn new(seed: u64) -> Self {
        let machine = Machine::new(4_096);
        let store = machine.open();
        let mut acked = vec![0; WRITERS];
        let vacuumed = seed % 2 == 1;
        if vacuumed {
            // The checkpoint also uses pages that were free before.
            fill(&store, &mut acked, 40);
            machine.clock.advance(10);
            assert!(store.vacuum().unwrap().pages_freed > 50);
        }
        fill(&store, &mut acked, 40);
        drop(store);
        Self {
            data: contents(&machine.data.io),
            wal: contents(&machine.wal.io),
            now_ms: machine.clock.now_ms(),
            acked,
            vacuumed,
        }
    }
}

fn fill(store: &KvistStore, acked: &mut [u32], n: u32) {
    for _ in 0..n {
        for (w, acked) in acked.iter_mut().enumerate() {
            *acked += 1;
            commit(store, w, *acked).unwrap();
        }
    }
}

struct Machine {
    control: Arc<Mutex<Control>>,
    data: Arc<Disk>,
    wal: Arc<Disk>,
    clock: Arc<SimClock>,
    cache_pages: usize,
}

impl Machine {
    fn new(cache_pages: usize) -> Self {
        let control = Arc::default();
        Self {
            data: Disk::new(&control, false),
            wal: Disk::new(&control, true),
            control,
            clock: Arc::new(SimClock::new(1_000_000)),
            cache_pages,
        }
    }

    /// A copy of `start` on other disks.
    fn copy_of(start: &Start, cache_pages: usize) -> Self {
        let mut machine = Self::new(cache_pages);
        let disk = |bytes: &[u8], is_wal| {
            Arc::new(Disk {
                io: SimIo::with_contents(bytes.to_vec()),
                is_wal,
                allocated: Mutex::new((0..(bytes.len() as u64).div_ceil(4096)).collect()),
                control: Arc::clone(&machine.control),
            })
        };
        (machine.data, machine.wal) = (disk(&start.data, false), disk(&start.wal, true));
        machine.clock.advance(start.now_ms - machine.clock.now_ms());
        machine
    }

    fn open(&self) -> KvistStore {
        let config = StoreConfig {
            cache_pages: Some(self.cache_pages),
            auto_checkpoint_wal_bytes: 0,
            history_retention: Some(Duration::ZERO),
            online_checkpoint: OnlineCheckpoint::EARLY,
            ..StoreConfig::default()
        };
        let (data, wal, clock) = (self.data.clone(), self.wal.clone(), self.clock.clone());
        KvistStore::open_with_io(data, wal, clock, config).unwrap()
    }
}

/// Commit `n` of writer `w` adds a key, and counts.
fn commit(store: &KvistStore, w: usize, n: u32) -> Result<()> {
    let mut batch = WriteBatch::new("main");
    batch.put(format!("{w}/{n:06}"), vec![w as u8; 50 + n as usize % 300]);
    batch.put(format!("{w}/last"), n.to_le_bytes());
    store.commit(batch).map(drop)
}

/// Every commit must be there completely or not at all, without gaps, and none may be missing that
/// was acknowledged.
fn verify(store: &KvistStore, acked: &[u32], ctx: &str) -> Vec<u32> {
    let snap = store.read_branch("main").unwrap();
    let rows: BTreeMap<_, _> = snap.range(None, None).unwrap().into_iter().collect();
    let last: Vec<u32> = (0..WRITERS)
        .map(|w| {
            let last = rows.get(format!("{w}/last").as_bytes());
            last.map_or(0, |v| u32::from_le_bytes(v[..].try_into().unwrap()))
        })
        .collect();
    for (w, (&last, &acked)) in last.iter().zip(acked).enumerate() {
        assert!(last >= acked, "{ctx}: writer {w} lost {last}..{acked}");
        for n in 1..=last {
            let value = &rows[format!("{w}/{n:06}").as_bytes()];
            assert_eq!(*value, vec![w as u8; 50 + n as usize % 300], "{ctx}");
        }
    }
    assert_eq!(
        rows.len(),
        last.iter().map(|&n| n as usize + 1).sum::<usize>(),
        "{ctx}"
    );
    last
}

/// Outcome of a single fault-injection run.
struct Outcome {
    /// Whether the armed fault was reached (false means `nth` is past the end of the checkpoint).
    fired: bool,
    /// The step in which the checkpoint thread itself hit the failure, if any. For `Fault::Full`,
    /// a concurrent writer can hit `StorageFull` on the WAL first, leaving this `None`.
    failed_in: Option<Step>,
}

/// Fail operation number `nth` of a checkpoint, or of only one step of it.
fn run(start: &Start, fault: Fault, only: Option<Step>, nth: usize, seed: u64) -> Outcome {
    let ctx = format!("{fault:?} {only:?} {nth} seed {seed}");
    let mut rng = StdRng::seed_from_u64(seed * 1_000 + nth as u64);
    // With a tiny cache, writeback always has something to do.
    let cache_pages = if fault == Fault::WritebackSync {
        16
    } else {
        4_096
    };
    let machine = Machine::copy_of(start, cache_pages);
    let store = machine.open();
    let (mut acked, vacuumed) = (start.acked.clone(), start.vacuumed);
    fill(&store, &mut acked, 40);

    *machine.control.lock() = Control {
        armed: Some((fault, only, nth)),
        ..Control::default()
    };
    let stop = AtomicBool::new(false);
    let res = std::thread::scope(|s| {
        let writers: Vec<_> = (acked.iter().enumerate())
            .map(|(w, &last)| {
                let (store, stop) = (&store, &stop);
                s.spawn(move || {
                    // A limit, or a slow checkpoint gets more and more to write.
                    (last + 1..=last + 100)
                        .take_while(|&n| !stop.load(SeqCst) && commit(store, w, n).is_ok())
                        .last()
                        .unwrap_or(last)
                })
            })
            .collect();
        let checkpoint = std::thread::Builder::new().name(CHECKPOINT.into());
        let checkpoint = checkpoint.spawn_scoped(s, || store.checkpoint()).unwrap();
        let res = checkpoint.join().unwrap();
        stop.store(true, SeqCst);
        for (acked, writer) in acked.iter_mut().zip(writers) {
            *acked = writer.join().unwrap();
        }
        res
    });
    let (fired, failed_in) = {
        let mut control = machine.control.lock();
        assert_eq!(control.superblocks_after, 0, "{ctx}");
        let fired = control.armed.is_none();
        control.armed = None;
        control.full = false;
        (fired, control.failed_in)
    };
    // On a full disk, a commit may be the first to notice.
    let expected = failed_in.is_some() || fault == Fault::Full && res.is_err();
    assert_eq!(res.is_err(), expected, "{ctx}: {res:?}");
    if res.is_err() {
        // Nobody knows what is on the disk now, so there must be no more writes. Reads go on.
        assert!(store.put("main", "x", "x").is_err(), "{ctx}");
        verify(&store, &acked, &ctx);
    } else {
        assert!(store.stats().online_checkpoints > 0, "{ctx}");
    }
    drop(store);
    if rng.random_bool(0.7) {
        machine.data.io.simulate_crash(&mut rng);
        machine.wal.io.simulate_crash(&mut rng);
    }

    let store = machine.open();
    let last = verify(&store, &acked, &ctx);
    let audit = store.audit().unwrap_or_else(|e| panic!("{ctx}: {e}"));
    // The metadata that a vacuum replaced is not on the free list on disk before the next checkpoint.
    // If that one fails after using such a page, only the next vacuum finds it.
    assert!(vacuumed || audit.leaked.is_empty(), "{ctx}: {audit:?}");
    // It works as before, and uses no page twice.
    commit(&store, 0, last[0] + 1).unwrap();
    store.checkpoint().unwrap();
    machine.clock.advance(10);
    store.vacuum().unwrap();
    commit(&store, 1, last[1] + 1).unwrap();
    drop(store);
    machine.data.io.simulate_crash(&mut rng);
    machine.wal.io.simulate_crash(&mut rng);
    let store = machine.open();
    verify(&store, &[last[0] + 1, last[1] + 1, last[2]], &ctx);
    assert!(store.audit().unwrap().leaked.is_empty(), "{ctx}");
    Outcome { fired, failed_in }
}

fn seeds(default: u64) -> std::ops::Range<u64> {
    let seeds = std::env::var("KVIST_FAULT_SEEDS");
    0..seeds.map_or(default, |n| n.parse().unwrap())
}

/// Extra attempts to hit a required step when concurrent writers shift operation counts or hit a
/// full disk first.
const MAX_STEP_RETRIES: u64 = 16;

/// Fail every operation of a checkpoint once, or every one of only one step. All of `steps` must have
/// been hit.
fn fail_everything(fault: Fault, only: Option<Step>, steps: &[Step]) {
    let mut hits: BTreeMap<Step, u32> = BTreeMap::new();
    let mut next_seed = 0;
    for seed in seeds(4) {
        next_seed = seed + 1;
        let start = Start::new(seed);
        for nth in 0.. {
            let out = run(&start, fault, only, nth, seed);
            if !out.fired {
                break;
            }
            if let Some(step) = out.failed_in {
                *hits.entry(step).or_default() += 1;
            }
        }
    }
    // Concurrent writers change how many writes happen in each step (and on a full disk a writer
    // can fail on the WAL first, or a vacuumed seed can reuse already-allocated blocks), so
    // counting from the start of a checkpoint may skip a step. Arm any missing step directly so
    // every required step is still tested without weakening the assertions.
    for &step in steps {
        let mut tries = 0;
        while !hits.contains_key(&step) && tries < MAX_STEP_RETRIES {
            let seed = next_seed;
            next_seed += 1;
            tries += 1;
            let start = Start::new(seed);
            for nth in 0.. {
                let out = run(&start, fault, Some(step), nth, seed);
                if !out.fired {
                    break;
                }
                if let Some(hit) = out.failed_in {
                    *hits.entry(hit).or_default() += 1;
                    if hit == step {
                        break;
                    }
                }
            }
        }
    }
    println!("{fault:?} {hits:?}");
    for step in steps {
        assert!(hits.contains_key(step), "{fault:?} {step:?}: {hits:?}");
    }
}

#[test]
fn a_failed_write_of_a_checkpoint_loses_nothing() {
    fail_everything(Fault::Write, None, &[Step::History, Step::OnlinePages]);
}

#[test]
fn a_failed_sync_of_a_checkpoint_loses_nothing() {
    fail_everything(Fault::Sync, None, &[Step::OnlineSync]);
}

#[test]
fn a_disk_that_gets_full_during_a_checkpoint_loses_nothing() {
    fail_everything(Fault::Full, None, &[Step::History, Step::OnlinePages]);
}

/// The number of operations differs between runs, so counting from the start of a checkpoint rarely
/// gets to the last ones.
#[test]
fn a_disk_error_at_a_superblock_loses_nothing() {
    for fault in [Fault::Write, Fault::Sync] {
        fail_everything(fault, Some(Step::Superblocks), &[Step::Superblocks]);
    }
}

/// The error goes to the writeback thread, but the lost pages belong to the checkpoint.
#[test]
fn a_failed_background_sync_stops_the_checkpoint_that_lost_pages() {
    let starts = [Start::new(0), Start::new(1)];
    let run = |seed: u64| {
        run(
            &starts[seed as usize % 2],
            Fault::WritebackSync,
            None,
            0,
            seed,
        )
        .failed_in
    };
    let range = seeds(30);
    let mut next_seed = range.end;
    let limit = next_seed + MAX_STEP_RETRIES * 4;
    let mut hits = range.filter(|&seed| run(seed).is_some()).count();
    while hits == 0 && next_seed < limit {
        if run(next_seed).is_some() {
            hits += 1;
        }
        next_seed += 1;
    }
    println!("{hits} failed syncs between the history and the sync of the checkpoint");
    assert!(hits > 0);
}

/// Pages that a checkpoint took and did not write were holes in the file. A backup took them for
/// damage, and checked the whole database once more.
#[test]
fn a_checkpoint_leaves_no_unwritten_pages() {
    let machine = Machine::new(4_096);
    let store = machine.open();
    for n in 1..=300 {
        commit(&store, 0, n).unwrap();
        if n % 100 == 0 {
            let reader = store.read_checkpoint().unwrap();
            for pid in FIRST_DATA_PAGE..reader.total_pages() {
                Page::from_bytes(pid, reader.read_page(pid).unwrap()).unwrap();
            }
        }
    }
    assert!(store.stats().online_checkpoints > 1);
}

/// Holds back all writes until the WAL has some length. Then they fail.
struct FailsLater {
    io: SimIo,
    wal: Arc<SimIo>,
    until_wal_bytes: u64,
    armed: AtomicBool,
}

impl StorageIo for FailsLater {
    fn read_at(&self, o: u64, b: &mut [u8]) -> Result<usize> {
        self.io.read_at(o, b)
    }

    fn write_at(&self, o: u64, b: &[u8]) -> Result<()> {
        if !self.armed.load(SeqCst) {
            return self.io.write_at(o, b);
        }
        while self.wal.len()? < self.until_wal_bytes {
            std::thread::sleep(Duration::from_millis(1));
        }
        Err(std::io::Error::other("injected write error").into())
    }

    fn sync(&self) -> Result<()> {
        self.io.sync()
    }

    fn len(&self) -> Result<u64> {
        self.io.len()
    }

    fn truncate(&self, len: u64) -> Result<()> {
        self.io.truncate(len)
    }
}

/// `Poisoned` means that nothing was written. A change that waits for a background checkpoint is
/// already in the WAL, so it has to report something else if that checkpoint fails.
#[test]
fn a_change_that_waits_for_a_failed_checkpoint_is_not_reported_as_refused() {
    const LIMIT: u64 = 16 * 1024;
    type Change = fn(&KvistStore, usize) -> (&'static str, Result<()>);
    let changes: [Change; 5] = [
        |store, n| ("commit", put(store, "main", n)),
        |store, n| match n % 2 {
            0 => (
                "create branch",
                store.create_branch("new", "main").map(drop),
            ),
            _ => ("delete branch", store.delete_branch("new")),
        },
        |store, n| {
            let to = ["a", "b"][n % 2];
            ("reset", store.reset_branch_to_branch("reset", to))
        },
        |store, n| match n % 2 {
            0 => (
                "create snapshot",
                store.create_snapshot("new", "main").map(drop),
            ),
            _ => ("delete snapshot", store.delete_snapshot("new")),
        },
        |store, _| ("restore", store.restore_snapshot("s", "main").map(drop)),
    ];
    let contents = |store: &KvistStore| {
        let branches = store.list_branches().into_iter().map(|b| (b.name, b.head));
        let snapshots = store.list_snapshots().into_iter().map(|s| s.name);
        (
            branches.collect::<BTreeMap<_, _>>(),
            snapshots.collect::<HashSet<_>>(),
        )
    };
    let mut failed = HashSet::new();
    let cases = (0..5 * 2 * 4).map(|n| (changes[n % 5], n / 5 % 2 == 0, n / 10 * 15));
    for (change, sync_wal_on_commit, extra_bytes) in cases {
        let config = StoreConfig {
            sync_wal_on_commit,
            auto_checkpoint_wal_bytes: LIMIT,
            online_checkpoint: OnlineCheckpoint::EARLY,
            ..StoreConfig::default()
        };
        let wal = Arc::new(SimIo::default());
        let data = Arc::new(FailsLater {
            io: SimIo::default(),
            wal: Arc::clone(&wal),
            until_wal_bytes: 2 * LIMIT,
            armed: AtomicBool::new(false),
        });
        let open = || {
            let clock = Arc::new(SimClock::new(1_700_000_000_000));
            KvistStore::open_with_io(data.clone(), wal.clone(), clock, config.clone()).unwrap()
        };

        let store = open();
        for name in ["a", "b", "reset"] {
            store.create_branch(name, "main").unwrap();
            put(&store, name, 0).unwrap();
        }
        store.create_snapshot("s", "a").unwrap();
        // Enough history that the checkpoint already writes before it locks writers out.
        (0..40).for_each(|n| put(&store, "main", n).unwrap());
        data.armed.store(true, SeqCst);
        // Decides which change of a pair reaches the limit.
        put_bytes(&store, "main", 0, extra_bytes).unwrap();
        let (n, before, name, error) = (0..)
            .find_map(|n| {
                let before = contents(&store);
                let (name, res) = change(&store, n);
                Some((n, before, name, res.err()?))
            })
            .unwrap();
        assert!(matches!(error, StoreError::Io(_)), "{name}: {error}");
        let after = contents(&store);
        assert!(after != before, "{name}");
        let refused = change(&store, n + 1).1;
        assert!(
            matches!(refused, Err(StoreError::Poisoned(_))),
            "{name}: {refused:?}"
        );
        assert!(contents(&store) == after, "{name}");
        drop(store);
        failed.insert(name);

        data.armed.store(false, SeqCst);
        assert!(contents(&open()) == after, "{name}");
    }
    println!("waited for the checkpoint: {failed:?}");
    assert_eq!(failed.len(), 7);
}

fn put(store: &KvistStore, branch: &str, n: usize) -> Result<()> {
    put_bytes(store, branch, n, 100)
}

fn put_bytes(store: &KvistStore, branch: &str, n: usize, len: usize) -> Result<()> {
    let mut batch = WriteBatch::new(branch);
    batch.put(n.to_be_bytes(), vec![0; len]);
    store.commit(batch).map(drop)
}
