//! Power cuts and I/O errors in the middle of everything the store does.
//!
//! `src/dst.rs` crashes between two operations. Here, the disk stops (or fails once) at any single
//! write, sync or truncate, also while the store recovers from the crash before. Afterwards the
//! store must be in a state that it was in at some time, and no older than the last commit it
//! reported as durable. For a longer run:
//! `KVIST_CHAOS_SEEDS=2000 cargo test --release -p kvist-store --test crash_chaos`

use std::collections::BTreeMap;
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering::SeqCst};
use std::time::Duration;

use kvist_store::{
    KvOp, KvistStore, MergeStrategy, OnlineCheckpoint, Result, SimClock, StorageIo, StoreConfig,
    StoreError, WriteBatch,
};
use parking_lot::Mutex;
use rand::prelude::*;
use rand::rngs::StdRng;

const SECTOR: usize = 512;

fn seeds(default: u64) -> std::ops::Range<u64> {
    let var = |name, default| std::env::var(name).map_or(default, |n| n.parse().unwrap());
    let first = var("KVIST_CHAOS_SEED", 0);
    first..first + var("KVIST_CHAOS_SEEDS", default)
}

#[derive(Clone, Copy, Debug, PartialEq)]
enum Trouble {
    PowerCut,
    /// One operation fails, the next ones work again.
    Glitch,
}

/// The power supply of both disks.
#[derive(Default)]
struct Power {
    off: AtomicBool,
    /// Writes, syncs and truncates until the trouble starts.
    armed: Mutex<Option<(u64, Trouble)>>,
}

impl Power {
    fn arm(&self, after: u64, trouble: Trouble) {
        *self.armed.lock() = Some((after, trouble));
    }

    fn step(&self) -> std::result::Result<(), Option<Trouble>> {
        if self.off.load(SeqCst) {
            return Err(None);
        }
        let mut armed = self.armed.lock();
        match armed.as_mut() {
            Some((0, trouble)) => {
                let trouble = *trouble;
                *armed = None;
                self.off.store(trouble == Trouble::PowerCut, SeqCst);
                Err(Some(trouble))
            }
            Some((left, _)) => {
                *left -= 1;
                Ok(())
            }
            None => Ok(()),
        }
    }
}

enum Pending {
    Write(usize, Vec<u8>),
    Truncate(usize),
}

impl Pending {
    fn apply(&self, file: &mut Vec<u8>) {
        match self {
            Self::Write(at, data) => write(file, *at, data),
            Self::Truncate(len) => file.resize(*len, 0),
        }
    }
}

fn write(file: &mut Vec<u8>, at: usize, data: &[u8]) {
    if file.len() < at + data.len() {
        file.resize(at + data.len(), 0);
    }
    file[at..at + data.len()].copy_from_slice(data);
}

#[derive(Default)]
struct Files {
    durable: Vec<u8>,
    /// What the process sees.
    cached: Vec<u8>,
    pending: Vec<Pending>,
}

struct Disk {
    files: Mutex<Files>,
    power: Arc<Power>,
}

impl Disk {
    fn new(power: &Arc<Power>) -> Arc<Self> {
        Arc::new(Self {
            files: Mutex::default(),
            power: Arc::clone(power),
        })
    }

    /// What was not synced is lost, or not, sector by sector and in any order.
    fn lose_power(&self, rng: &mut StdRng) {
        let mut files = self.files.lock();
        let pending = std::mem::take(&mut files.pending);
        let chance = [0.0, 0.3, 0.9, 1.0][rng.random_range(0..4)];
        for op in pending {
            match op {
                Pending::Write(at, data) => {
                    let mut from = 0;
                    while from < data.len() {
                        // Sectors are aligned to the file, not to the write.
                        let to = ((at + from) / SECTOR * SECTOR + SECTOR - at).min(data.len());
                        if rng.random_bool(chance) {
                            write(&mut files.durable, at + from, &data[from..to]);
                        }
                        from = to;
                    }
                }
                Pending::Truncate(len) if rng.random_bool(chance) => files.durable.resize(len, 0),
                Pending::Truncate(_) => {}
            }
        }
        files.cached = files.durable.clone();
    }

    fn change(&self, op: Pending) -> Result<()> {
        let step = self.power.step();
        if step == Err(None) {
            return Err(failed());
        }
        // Also if it fails: part of the data may have arrived.
        let mut files = self.files.lock();
        op.apply(&mut files.cached);
        files.pending.push(op);
        step.map_err(|_| failed())
    }
}

fn failed() -> StoreError {
    std::io::Error::other("no power").into()
}

impl StorageIo for Disk {
    fn read_at(&self, offset: u64, buf: &mut [u8]) -> Result<usize> {
        // Works without power, so that the test can look at any time. Nothing it reads then is
        // reported as durable.
        let files = self.files.lock();
        let from = (offset as usize).min(files.cached.len());
        let n = buf.len().min(files.cached.len() - from);
        buf[..n].copy_from_slice(&files.cached[from..from + n]);
        Ok(n)
    }

    fn write_at(&self, offset: u64, buf: &[u8]) -> Result<()> {
        self.change(Pending::Write(offset as usize, buf.to_vec()))
    }

    fn sync(&self) -> Result<()> {
        let step = self.power.step();
        let mut files = self.files.lock();
        match step {
            Ok(()) => {
                for op in std::mem::take(&mut files.pending) {
                    op.apply(&mut files.durable);
                }
                Ok(())
            }
            // Like Linux: the data is still cached, but no later sync will write it.
            Err(Some(Trouble::Glitch)) => {
                files.pending.clear();
                Err(failed())
            }
            Err(_) => Err(failed()),
        }
    }

    fn len(&self) -> Result<u64> {
        Ok(self.files.lock().cached.len() as u64)
    }

    fn truncate(&self, len: u64) -> Result<()> {
        self.change(Pending::Truncate(len as usize))
    }
}

struct Machine {
    power: Arc<Power>,
    data: Arc<Disk>,
    wal: Arc<Disk>,
    clock: Arc<SimClock>,
    config: StoreConfig,
}

impl Machine {
    fn new(config: StoreConfig) -> Self {
        let power = Arc::new(Power::default());
        Self {
            data: Disk::new(&power),
            wal: Disk::new(&power),
            power,
            clock: Arc::new(SimClock::new(1_700_000_000_000)),
            config,
        }
    }

    fn open(&self) -> Result<KvistStore> {
        let (data, wal, clock) = (self.data.clone(), self.wal.clone(), self.clock.clone());
        KvistStore::open_with_io(data, wal, clock, self.config.clone())
    }

    /// Kill the process, often together with the power, and get ready for the next one.
    fn crash(&self, store: Option<KvistStore>, rng: &mut StdRng) {
        let had_power = !self.power.off.swap(true, SeqCst);
        drop(store);
        *self.power.armed.lock() = None;
        if !had_power && rng.random_bool(0.9) || rng.random_bool(0.6) {
            self.data.lose_power(rng);
            self.wal.lose_power(rng);
        }
        self.power.off.store(false, SeqCst);
    }
}

type Map = BTreeMap<Vec<u8>, Vec<u8>>;

/// Everything in the store.
#[derive(Clone, Default, PartialEq)]
struct Contents {
    branches: BTreeMap<String, Map>,
    snapshots: BTreeMap<String, Map>,
}

impl Contents {
    fn read(store: &KvistStore) -> Self {
        let all = |snap: kvist_store::ReadSnapshot| -> Map {
            let map: Map = snap.range(None, None).unwrap().into_iter().collect();
            for (key, value) in map.iter().step_by(7) {
                assert_eq!(snap.get(key).unwrap().as_ref(), Some(value));
            }
            map
        };
        let branches = (store.list_branches().into_iter())
            .map(|b| (b.name.clone(), all(store.read_branch(&b.name).unwrap())));
        let snapshots = (store.list_snapshots().into_iter())
            .map(|s| (s.name.clone(), all(store.read_snapshot(&s.name).unwrap())));
        Self {
            branches: branches.collect(),
            snapshots: snapshots.collect(),
        }
    }

    fn summary(&self) -> String {
        let sizes = |m: &BTreeMap<String, Map>| -> Vec<String> {
            m.iter()
                .map(|(name, map)| format!("{name}:{}", map.len()))
                .collect()
        };
        format!("{:?} {:?}", sizes(&self.branches), sizes(&self.snapshots))
    }
}

#[derive(Debug)]
enum Op {
    Commit(String, Vec<KvOp>),
    CreateBranch(String, String),
    DeleteBranch(String),
    ResetBranch(String, String),
    CreateSnapshot(String, String),
    DeleteSnapshot(String),
    RestoreSnapshot(String, String),
    Merge(String, String, MergeStrategy),
    Checkpoint,
    Vacuum,
    Gc,
}

fn pick(rng: &mut StdRng, from: &BTreeMap<String, Map>) -> String {
    from.keys()
        .nth(rng.random_range(0..from.len()))
        .unwrap()
        .clone()
}

fn random_op(rng: &mut StdRng, now: &Contents, n: usize) -> Op {
    let branch = pick(rng, &now.branches);
    let other = pick(rng, &now.branches);
    match rng.random_range(0..100) {
        60..68 if now.branches.len() < 6 => Op::CreateBranch(format!("b{n}"), branch),
        68..72 if branch != "main" => Op::DeleteBranch(branch),
        72..75 if branch != other => Op::ResetBranch(branch, other),
        75..79 if now.snapshots.len() < 4 => Op::CreateSnapshot(format!("s{n}"), branch),
        79..81 if !now.snapshots.is_empty() => Op::DeleteSnapshot(pick(rng, &now.snapshots)),
        81..84 if !now.snapshots.is_empty() => {
            Op::RestoreSnapshot(pick(rng, &now.snapshots), branch)
        }
        84..90 if branch != other => {
            let winner = [MergeStrategy::SourceWins, MergeStrategy::TargetWins];
            Op::Merge(branch, other, winner[rng.random_range(0..2)])
        }
        90..93 => Op::Checkpoint,
        93..97 => Op::Vacuum,
        97..100 => Op::Gc,
        _ => {
            // Mostly small, and sometimes enough to split or empty many pages.
            let len = if rng.random_bool(0.1) {
                150
            } else {
                rng.random_range(1..12)
            };
            let deletes = [0.2, 0.2, 0.9, 0.0][rng.random_range(0..4)];
            let ops = (0..len)
                .map(|_| {
                    let key = format!("key/{:04}", rng.random_range(0..300)).into_bytes();
                    if rng.random_bool(deletes) {
                        return KvOp::Delete { key };
                    }
                    let len = match rng.random_range(0..12) {
                        0 => rng.random_range(1_200..9_000),
                        _ => rng.random_range(0..150),
                    };
                    let mut value = vec![0; len];
                    rng.fill(&mut value[..]);
                    KvOp::Put { key, value }
                })
                .collect();
            Op::Commit(branch, ops)
        }
    }
}

/// What the store should contain after `op`.
fn after(store: &KvistStore, now: &Contents, op: &Op) -> Contents {
    let mut next = now.clone();
    match op {
        Op::Commit(branch, ops) => {
            let map = next.branches.get_mut(branch).unwrap();
            for op in ops {
                match op {
                    KvOp::Put { key, value } => {
                        map.insert(key.clone(), value.clone());
                    }
                    KvOp::Delete { key } => {
                        map.remove(key);
                    }
                    KvOp::DeleteRange { start, end } => {
                        map.retain(|k, _| {
                            k.as_slice() < start.as_slice() || k.as_slice() >= end.as_slice()
                        });
                    }
                }
            }
        }
        Op::CreateBranch(name, from) => {
            next.branches
                .insert(name.clone(), now.branches[from].clone());
        }
        Op::DeleteBranch(name) => {
            next.branches.remove(name);
        }
        Op::ResetBranch(name, to) => {
            next.branches.insert(name.clone(), now.branches[to].clone());
        }
        Op::CreateSnapshot(name, branch) => {
            next.snapshots
                .insert(name.clone(), now.branches[branch].clone());
        }
        Op::DeleteSnapshot(name) => {
            next.snapshots.remove(name);
        }
        Op::RestoreSnapshot(name, branch) => {
            next.branches
                .insert(branch.clone(), now.snapshots[name].clone());
        }
        Op::Merge(source, target, winner) => {
            let base = store
                .read_commit(store.merge_base(source, target).unwrap())
                .unwrap();
            let base: Map = base.range(None, None).unwrap().into_iter().collect();
            let source = &now.branches[source];
            let map = next.branches.get_mut(target).unwrap();
            for key in base.keys().chain(source.keys()) {
                let (old, new) = (base.get(key), source.get(key));
                let is_ours =
                    *winner == MergeStrategy::TargetWins && now.branches[target].get(key) != old;
                if new != old && !is_ours {
                    match new {
                        Some(value) => map.insert(key.clone(), value.clone()),
                        None => map.remove(key),
                    };
                }
            }
        }
        Op::Checkpoint | Op::Vacuum | Op::Gc => {}
    }
    next
}

fn run(store: &KvistStore, op: &Op) -> Result<()> {
    match op {
        Op::Commit(branch, ops) => {
            let mut batch = WriteBatch::new(branch);
            for op in ops {
                match op {
                    KvOp::Put { key, value } => batch.put(key.clone(), value.clone()),
                    KvOp::Delete { key } => batch.delete(key.clone()),
                    KvOp::DeleteRange { start, end } => {
                        batch.delete_range(start.clone(), end.clone())
                    }
                };
            }
            store.commit(batch).map(drop)
        }
        Op::CreateBranch(name, from) => store.create_branch(name, from).map(drop),
        Op::DeleteBranch(name) => store.delete_branch(name),
        Op::ResetBranch(name, to) => store.reset_branch_to_branch(name, to),
        Op::CreateSnapshot(name, branch) => store.create_snapshot(name, branch).map(drop),
        Op::DeleteSnapshot(name) => store.delete_snapshot(name),
        Op::RestoreSnapshot(name, branch) => store.restore_snapshot(name, branch).map(drop),
        Op::Merge(source, target, winner) => store.merge_branch(source, target, *winner).map(drop),
        Op::Checkpoint => store.checkpoint(),
        Op::Vacuum => store.vacuum().map(drop),
        Op::Gc => store.gc_pages(true).map(drop),
    }
}

#[test]
fn a_crash_at_any_moment_loses_nothing_durable() {
    let (mut crashes, mut online) = ([0; 3], 0);
    for seed in seeds(12) {
        let mut rng = StdRng::seed_from_u64(seed);
        let sync = rng.random_bool(0.85);
        let machine = Machine::new(StoreConfig {
            cache_pages: Some([16, 64, 4096][rng.random_range(0..3)]),
            sync_wal_on_commit: sync,
            auto_checkpoint_wal_bytes: [4 * 1024, 64 * 1024, 0][rng.random_range(0..3)],
            history_retention: [None, Some(Duration::from_secs(1))][rng.random_range(0..2)],
            history_policy: None,
            max_branch_bytes: None,
            background_checkpoints: rng.random_bool(0.5),
            online_checkpoint: OnlineCheckpoint::EARLY,
            max_replay_steps: [50, 100_000][rng.random_range(0..2)],
            ..StoreConfig::default()
        });
        // The states that a crash may leave behind, the newest last.
        let empty = Contents {
            branches: BTreeMap::from([("main".into(), Map::new())]),
            ..Contents::default()
        };
        let mut possible = vec![empty];
        let mut log = Vec::new();
        for round in 0..12 {
            let trouble = [Trouble::PowerCut, Trouble::Glitch][usize::from(rng.random_bool(0.3))];
            let longest = [6, 25, 150][rng.random_range(0..3)];
            let after_ops = rng.random_range(0..longest);
            log.push(format!(
                "-- round {round}: {trouble:?} after {after_ops} writes"
            ));
            machine.power.arm(after_ops, trouble);
            let store = match machine.open() {
                Ok(store) => store,
                Err(e) => {
                    log.push(format!("cannot open: {e}"));
                    assert!(
                        machine.power.armed.lock().is_none(),
                        "seed {seed}: {e}\n{}",
                        log.join("\n")
                    );
                    crashes[0] += 1;
                    machine.crash(None, &mut rng);
                    continue;
                }
            };
            let fail = |why: String, log: &[String]| -> ! {
                panic!("seed {seed}: {why}\n{}", log.join("\n"))
            };
            let found = Contents::read(&store);
            if !possible.contains(&found) {
                let known: Vec<_> = possible.iter().map(Contents::summary).collect();
                fail(
                    format!("found {}\nexpected {known:#?}", found.summary()),
                    &log,
                );
            }
            match store.audit() {
                // A crash in the middle of a GC can leave some pages for the next one to free.
                Ok(_) => {}
                Err(_) if machine.power.off.load(SeqCst) => {}
                other => fail(format!("{other:?}"), &log),
            }
            // Clients see this now, so it must not get lost any more.
            possible = vec![found];
            for n in 0..60 {
                machine.clock.advance(rng.random_range(1..60));
                if machine.power.off.load(SeqCst) {
                    break;
                }
                let now = possible.last().unwrap().clone();
                let op = random_op(&mut rng, &now, round * 100 + n);
                let next = after(&store, &now, &op);
                let res = run(&store, &op);
                let mut text = format!("{op:?}");
                text.truncate(80);
                log.push(format!(
                    "{text}: {:?}",
                    res.as_ref().map_err(|e| e.to_string())
                ));
                match res {
                    // Checkpoints make everything durable, commits only if we asked for that.
                    Ok(()) if sync || matches!(op, Op::Checkpoint | Op::Vacuum | Op::Gc) => {
                        possible = vec![next];
                    }
                    Ok(()) => possible.push(next),
                    Err(_) if machine.power.off.load(SeqCst) => {
                        possible.push(next);
                        crashes[1] += 1;
                        break;
                    }
                    Err(StoreError::Poisoned(_)) => break,
                    Err(e) => {
                        if machine
                            .power
                            .armed
                            .lock()
                            .is_some_and(|(_, t)| t == Trouble::Glitch)
                        {
                            fail(format!("failed for no reason: {e}"), &log);
                        }
                        crashes[2] += 1;
                        // Nobody knows if it is durable, but readers see one or the other.
                        let live = Contents::read(&store);
                        if live != now && live != next {
                            fail(format!("half done: {}", live.summary()), &log);
                        }
                        possible.push(next);
                        possible.push(live);
                    }
                }
            }
            online += store.stats().online_checkpoints;
            machine.crash(Some(store), &mut rng);
        }
    }
    println!("{online} online checkpoints");
    assert!(online > 0);
    println!("{crashes:?} crashes while opening and working, and I/O errors");
    assert!(crashes.iter().all(|&n| n > 0), "{crashes:?}");
}

/// Several writers, each of whom also counts in a shared total, next to checkpoints, vacuums and
/// branches. Whatever was reported as durable is there after a power cut, together with everything
/// it was based on.
#[test]
fn concurrent_writers_survive_power_cuts() {
    const WRITERS: u64 = 4;
    let number =
        |v: Option<Vec<u8>>| v.map_or(0, |v| u64::from_le_bytes(v[..8].try_into().unwrap()));
    let writer_key = |w: u64| format!("writer/{w}").into_bytes();
    let (mut lost, mut online) = (0, 0);
    for seed in seeds(12) {
        let mut rng = StdRng::seed_from_u64(seed);
        let machine = Machine::new(StoreConfig {
            cache_pages: Some(32),
            auto_checkpoint_wal_bytes: [8 * 1024, 100 * 1024][rng.random_range(0..2)],
            history_retention: [None, Some(Duration::ZERO)][rng.random_range(0..2)],
            online_checkpoint: OnlineCheckpoint::EARLY,
            max_replay_steps: [50, 100_000][rng.random_range(0..2)],
            ..StoreConfig::default()
        });
        let tried: Vec<_> = (0..WRITERS).map(|_| AtomicU64::new(0)).collect();
        let durable: Vec<_> = (0..WRITERS).map(|_| AtomicU64::new(0)).collect();
        for round in 0..5 {
            let store = machine.open().unwrap();
            for branch in store.list_branches() {
                let snap = store.read_branch(&branch.name).unwrap();
                let counts: Vec<u64> = (0..WRITERS)
                    .map(|w| number(snap.get(&writer_key(w)).unwrap()))
                    .collect();
                let total = number(snap.get(b"total").unwrap());
                assert_eq!(
                    total,
                    counts.iter().sum::<u64>(),
                    "seed {seed} {round} {counts:?}"
                );
                if branch.name == "main" {
                    for (w, &n) in counts.iter().enumerate() {
                        let (low, high) = (durable[w].load(SeqCst), tried[w].load(SeqCst));
                        assert!(
                            (low..=high).contains(&n),
                            "seed {seed}: {n} in {low}..={high}"
                        );
                        lost += high - n;
                        tried[w].store(n, SeqCst);
                    }
                }
            }
            machine
                .power
                .arm(rng.random_range(5..120), Trouble::PowerCut);
            std::thread::scope(|scope| {
                for w in 0..WRITERS {
                    let (store, tried, durable) =
                        (&store, &tried[w as usize], &durable[w as usize]);
                    let mut rng = StdRng::seed_from_u64(seed * 100 + w);
                    scope.spawn(move || {
                        loop {
                            let n = tried.load(SeqCst) + 1;
                            let mut batch = WriteBatch::new("main");
                            batch.put(writer_key(w), n.to_le_bytes());
                            batch.put(
                                format!("data/{w}/{}", n % 50),
                                vec![w as u8; rng.random_range(0..3_000)],
                            );
                            tried.store(n, SeqCst);
                            let count = |head: &kvist_store::ReadSnapshot, ops: &mut Vec<KvOp>| {
                                let total = number(head.get(b"total")?) + 1;
                                ops.push(KvOp::Put {
                                    key: b"total".to_vec(),
                                    value: total.to_le_bytes().to_vec(),
                                });
                                Ok::<_, StoreError>(())
                            };
                            if store.commit_validated(batch, count, || {}).is_err() {
                                return;
                            }
                            durable.store(n, SeqCst);
                        }
                    });
                }
                let (store, clock) = (&store, &machine.clock);
                scope.spawn(move || {
                    for n in 0.. {
                        clock.advance(10);
                        let name = format!("b{round}-{n}");
                        let res = match n % 4 {
                            0 => store.create_branch(&name, "main").map(drop),
                            1 => store.checkpoint(),
                            2 => store.vacuum().map(drop),
                            _ => store.delete_branch(&format!("b{round}-{}", n - 3)),
                        };
                        if res.is_err() {
                            return;
                        }
                    }
                });
            });
            assert!(
                machine.power.off.load(SeqCst),
                "seed {seed}: writers gave up early"
            );
            online += store.stats().online_checkpoints;
            machine.crash(Some(store), &mut rng);
        }
    }
    println!("{online} online checkpoints");
    assert!(online > 0);
    println!("{lost} commits were lost before anyone was told that they are durable");
}

/// Cut power at EVERY single disk write, sync, and truncate during a bulk range replace (with
/// neighbour tables, overflow values, and a branch holding the old root), checkpoint, branch
/// deletion, and vacuum. After every cut the store must reopen cleanly, pass `audit()`, and match
/// one of the valid committed states.
#[test]
fn bulk_replace_survives_a_crash_at_every_write() {
    let config = StoreConfig {
        cache_pages: Some(128),
        sync_wal_on_commit: true,
        auto_checkpoint_wal_bytes: 0,
        background_checkpoints: false,
        online_checkpoint: OnlineCheckpoint::EARLY,
        max_replay_steps: 200,
        history_retention: Some(Duration::ZERO),
        history_policy: None,
        max_branch_bytes: None,
        ..StoreConfig::default()
    };
    let row_key = |table: u32, pfx: u8, id: u32| -> Vec<u8> {
        let mut k = Vec::with_capacity(10);
        k.push(0x02);
        k.extend_from_slice(&table.to_be_bytes());
        k.push(pfx);
        k.extend_from_slice(&id.to_be_bytes());
        k
    };
    let build_base = || -> (Machine, Contents, Contents, Contents) {
        let m = Machine::new(config.clone());
        let store = m.open().unwrap();
        let mut wb = WriteBatch::new("main");
        for i in 0..40u32 {
            wb.put(row_key(1, 0, i), vec![1; 40]);
            wb.put(row_key(3, 0, i), vec![3; 40]);
        }
        for i in 0..160u32 {
            let v = if i % 20 == 0 {
                vec![2; 4_500]
            } else {
                vec![2; 40]
            };
            wb.put(row_key(2, 0, i), v);
        }
        store.commit(wb).unwrap();
        store.create_branch("old", "main").unwrap();
        store.checkpoint().unwrap();
        let s0 = Contents::read(&store);

        let mut rekey = WriteBatch::new("main");
        for i in 0..160u32 {
            rekey.delete(row_key(2, 0, i));
        }
        for i in 0..160u32 {
            let pk = (i * 37) % 160;
            let v = if i % 20 == 0 {
                vec![9; 4_500]
            } else {
                vec![9; 40]
            };
            rekey.put(row_key(2, 1, pk), v);
        }
        rekey.put(b"\x01cat/tbl/2".to_vec(), b"v2".to_vec());
        store.commit(rekey).unwrap();
        let s1 = Contents::read(&store);
        store.delete_branch("old").unwrap();
        let s2 = Contents::read(&store);
        drop(store);
        (m, s0, s1, s2)
    };
    let (_, state_before, state_rekeyed, state_dropped) = build_base();

    let run_sequence = |m: &Machine| -> Result<()> {
        let store = m.open()?;
        let mut rekey = WriteBatch::new("main");
        for i in 0..160u32 {
            rekey.delete(row_key(2, 0, i));
        }
        for i in 0..160u32 {
            let pk = (i * 37) % 160;
            let v = if i % 20 == 0 {
                vec![9; 4_500]
            } else {
                vec![9; 40]
            };
            rekey.put(row_key(2, 1, pk), v);
        }
        rekey.put(b"\x01cat/tbl/2".to_vec(), b"v2".to_vec());
        store.commit(rekey)?;
        store.checkpoint()?;
        store.delete_branch("old")?;
        m.clock.advance(10);
        store.vacuum()?;
        Ok(())
    };

    let init_machine = || -> Machine {
        let m = Machine::new(config.clone());
        let store = m.open().unwrap();
        let mut wb = WriteBatch::new("main");
        for i in 0..40u32 {
            wb.put(row_key(1, 0, i), vec![1; 40]);
            wb.put(row_key(3, 0, i), vec![3; 40]);
        }
        for i in 0..160u32 {
            let v = if i % 20 == 0 {
                vec![2; 4_500]
            } else {
                vec![2; 40]
            };
            wb.put(row_key(2, 0, i), v);
        }
        store.commit(wb).unwrap();
        store.create_branch("old", "main").unwrap();
        store.checkpoint().unwrap();
        drop(store);
        m
    };

    // Cut power at every single disk operation until the full sequence completes without tripping.
    let mut rng = StdRng::seed_from_u64(99);
    let mut cuts = 0u64;
    for cut_at in 0..5_000u64 {
        let m = init_machine();
        m.power.arm(cut_at, Trouble::PowerCut);
        let res = run_sequence(&m);
        let fired = m.power.off.load(SeqCst);
        m.crash(None, &mut rng);

        let reopened = m
            .open()
            .unwrap_or_else(|e| panic!("cut_at={cut_at}: reopen failed: {e}"));
        reopened
            .audit()
            .unwrap_or_else(|e| panic!("cut_at={cut_at}: audit failed: {e}"));
        let got = Contents::read(&reopened);
        assert!(
            got == state_before || got == state_rekeyed || got == state_dropped,
            "cut_at={cut_at}: unexpected state {}",
            got.summary()
        );
        // A power cut between vacuum's two checkpoints leaves pruned pages for the next vacuum;
        // once a follow-up vacuum runs, zero pages may remain leaked.
        reopened.vacuum().unwrap();
        let after_vac = reopened
            .audit()
            .unwrap_or_else(|e| panic!("cut_at={cut_at}: post-vacuum audit failed: {e}"));
        assert_eq!(
            after_vac.leaked,
            [],
            "cut_at={cut_at}: leaked after vacuum {after_vac:?}"
        );
        if !fired {
            assert!(
                res.is_ok(),
                "cut_at={cut_at}: failed without power cut: {res:?}"
            );
            assert!(
                got == state_dropped,
                "cut_at={cut_at}: final state mismatch"
            );
            cuts = cut_at;
            break;
        }
    }
    println!(
        "bulk_replace_survives_a_crash_at_every_write: verified {cuts} write/sync/truncate crash points"
    );
    assert!(
        cuts > 20,
        "expected dozens of write/sync points, got {cuts}"
    );
}

/// Cut power (with torn unsynced writes) at EVERY single disk write/sync/truncate during
/// `KvOp::DeleteRange` + post-delete `Put` + `checkpoint()` + branch deletion + `vacuum()`.
#[test]
fn delete_range_survives_a_crash_at_every_write() {
    let row_key = |table: u32, id: u32| -> Vec<u8> {
        let mut k = Vec::with_capacity(9);
        k.push(0x02);
        k.extend_from_slice(&table.to_be_bytes());
        k.extend_from_slice(&id.to_be_bytes());
        k
    };
    let table_prefix = |table: u32| -> Vec<u8> {
        let mut k = Vec::with_capacity(5);
        k.push(0x02);
        k.extend_from_slice(&table.to_be_bytes());
        k
    };

    let prepare = || -> Machine {
        let m = Machine::new(StoreConfig {
            history_retention: Some(Duration::ZERO),
            background_checkpoints: false,
            ..StoreConfig::default()
        });
        let store = m.open().unwrap();
        let mut wb = WriteBatch::new("main");
        for i in 0..10u32 {
            wb.put(row_key(1, i), vec![1u8; 32]);
        }
        for i in 0..400u32 {
            let v = if i % 25 == 0 {
                vec![(i & 0xFF) as u8; 4_500]
            } else {
                vec![(i & 0xFF) as u8; 40]
            };
            wb.put(row_key(2, i), v);
        }
        for i in 0..10u32 {
            wb.put(row_key(3, i), vec![3u8; 32]);
        }
        store.commit(wb).unwrap();
        store.create_branch("old", "main").unwrap();
        store.checkpoint().unwrap();
        drop(store);
        m
    };

    let run_sequence = |m: &Machine| -> kvist_store::Result<()> {
        let store = m.open()?;
        let p2 = table_prefix(2);
        let p2_end = kvist_store::next_prefix(&p2).unwrap();
        let mut wb = WriteBatch::new("main");
        wb.delete_range(p2, p2_end);
        // Post-truncate inserts (including an overflow value) in the same commit.
        for i in 0..15u32 {
            let v = if i == 7 {
                vec![0xAA; 5_000]
            } else {
                vec![0xBB; 32]
            };
            wb.put(row_key(2, 10_000 + i), v);
        }
        store.commit(wb)?;
        store.checkpoint()?;
        store.delete_branch("old")?;
        m.clock.advance(10);
        store.vacuum()?;
        Ok(())
    };

    let ref_m = prepare();
    let state_before = Contents::read(&ref_m.open().unwrap());
    let store = ref_m.open().unwrap();
    let p2 = table_prefix(2);
    let p2_end = kvist_store::next_prefix(&p2).unwrap();
    let mut wb = WriteBatch::new("main");
    wb.delete_range(p2, p2_end);
    for i in 0..15u32 {
        let v = if i == 7 {
            vec![0xAA; 5_000]
        } else {
            vec![0xBB; 32]
        };
        wb.put(row_key(2, 10_000 + i), v);
    }
    store.commit(wb).unwrap();
    let state_truncated = Contents::read(&store);
    store.delete_branch("old").unwrap();
    let state_dropped = Contents::read(&store);
    drop(store);

    let mut cuts = 0u64;
    for cut_at in 0..400u64 {
        let m = prepare();
        let mut rng = StdRng::seed_from_u64(0xD31E_7E00 + cut_at);
        m.power.arm(cut_at, Trouble::PowerCut);
        let res = run_sequence(&m);
        let fired = m.power.off.load(SeqCst);
        m.crash(None, &mut rng);

        let reopened = m
            .open()
            .unwrap_or_else(|e| panic!("cut_at={cut_at}: reopen failed: {e}"));
        reopened
            .audit()
            .unwrap_or_else(|e| panic!("cut_at={cut_at}: audit failed: {e}"));
        let got = Contents::read(&reopened);
        assert!(
            got == state_before || got == state_truncated || got == state_dropped,
            "cut_at={cut_at}: unexpected state {}",
            got.summary()
        );
        reopened.vacuum().unwrap();
        let after_vac = reopened
            .audit()
            .unwrap_or_else(|e| panic!("cut_at={cut_at}: post-vacuum audit failed: {e}"));
        assert_eq!(
            after_vac.leaked,
            [],
            "cut_at={cut_at}: leaked after vacuum {after_vac:?}"
        );
        if !fired {
            assert!(res.is_ok(), "cut_at={cut_at}: failed without cut: {res:?}");
            assert!(got == state_dropped);
            cuts = cut_at;
            break;
        }
    }
    assert!(cuts > 15, "expected >15 crash points, got {cuts}");
}
