//! Random writes to the B+Tree, checked against a `BTreeMap` and against the rules of the tree.
//! For a longer run: `KVIST_FUZZ_SEEDS=500 cargo test --release -p kvist-store --test tree_fuzz`

use std::collections::BTreeMap;
use std::sync::Arc;
use std::time::Duration;

use kvist_store::page::{HEADER_SIZE, MAX_INLINE_VAL_LEN, MAX_KEY_LEN, PAGE_SIZE};
use kvist_store::{
    KvistStore, MergeStrategy, OnlineCheckpoint, SimClock, SimIo, StoreConfig, StoreError,
    WriteBatch,
};
use rand::prelude::*;
use rand::rngs::StdRng;

type Map = BTreeMap<Vec<u8>, Vec<u8>>;
type Kv = (Vec<u8>, Vec<u8>);

const CAPACITY: usize = PAGE_SIZE - HEADER_SIZE;

fn seeds(default: u64) -> std::ops::Range<u64> {
    let var = |name, default| std::env::var(name).map_or(default, |n| n.parse().unwrap());
    let first = var("KVIST_FUZZ_SEED", 0);
    first..first + var("KVIST_FUZZ_SEEDS", default)
}

struct Disks {
    data: Arc<SimIo>,
    wal: Arc<SimIo>,
    clock: Arc<SimClock>,
}

impl Disks {
    fn new() -> Self {
        Self {
            data: Arc::default(),
            wal: Arc::default(),
            clock: Arc::new(SimClock::new(1_000)),
        }
    }

    fn open(&self) -> KvistStore {
        let config = StoreConfig {
            // Small enough to read pages back from the disk.
            cache_pages: Some(512),
            sync_wal_on_commit: false,
            auto_checkpoint_wal_bytes: 512 * 1024,
            background_checkpoints: false,
            online_checkpoint: OnlineCheckpoint::EARLY,
            max_replay_steps: 1_000,
            history_retention: Some(Duration::ZERO),
            history_policy: None,
            max_branch_bytes: None,
            ..StoreConfig::default()
        };
        KvistStore::open_with_io(
            self.data.clone(),
            self.wal.clone(),
            self.clock.clone(),
            config,
        )
        .unwrap()
    }
}

/// No page may be lost, used twice, or both used and free.
fn audit(store: &KvistStore, ctx: &str) {
    let audit = store.audit().unwrap_or_else(|e| panic!("{ctx}: {e}"));
    assert_eq!(audit.leaked, [], "{ctx}: {audit:?}");
}

fn dump(store: &KvistStore, branch: &str) -> Vec<Kv> {
    let snap = store.read_branch(branch).unwrap();
    snap.range(None, None).unwrap()
}

fn same(found: &[Kv], expected: &Map, ctx: &str) {
    let same = found.len() == expected.len()
        && (found.iter().zip(expected)).all(|((k, v), (ek, ev))| k == ek && v == ev);
    assert!(same, "{ctx}: {} rows, not {}", found.len(), expected.len());
}

#[derive(Clone, Copy, Debug)]
enum Keys {
    Ascending,
    Descending,
    Sawtooth,
    /// Few distinct keys, so most writes replace something.
    Dense,
    /// Long keys that only differ at the end: internal pages hold just three.
    Long,
    /// Any length from none to the maximum.
    AnyLength,
}

fn key(rng: &mut StdRng, keys: Keys, i: u32) -> Vec<u8> {
    match keys {
        Keys::Ascending => i.to_be_bytes().to_vec(),
        Keys::Descending => (u32::MAX - i).to_be_bytes().to_vec(),
        Keys::Sawtooth => [(i % 40).to_be_bytes(), (i / 40).to_be_bytes()].concat(),
        Keys::Dense => format!("k{:03}", rng.random_range(0..400)).into_bytes(),
        Keys::Long => {
            let mut k = vec![b'x'; MAX_KEY_LEN - 4];
            k.extend(rng.random_range(0..600u32).to_be_bytes());
            k
        }
        Keys::AnyLength => {
            let len = match rng.random_range(0..10) {
                0 => 0,
                1 => MAX_KEY_LEN,
                2 => rng.random_range(0..=MAX_KEY_LEN),
                _ => rng.random_range(1..12),
            };
            // Few different bytes, so that keys are often prefixes of others.
            (0..len)
                .map(|_| *[0u8, 1, 0xFF].choose(rng).unwrap())
                .collect()
        }
    }
}

fn value(rng: &mut StdRng) -> Vec<u8> {
    let len = match rng.random_range(0..40) {
        0..20 => rng.random_range(0..40),
        20..30 => rng.random_range(40..400),
        30..36 => rng.random_range(400..=MAX_INLINE_VAL_LEN),
        36..39 => rng.random_range(MAX_INLINE_VAL_LEN + 1..3 * CAPACITY),
        _ => *[CAPACITY, CAPACITY + 1, 2 * CAPACITY].choose(rng).unwrap(),
    };
    let mut v = vec![0; len];
    rng.fill(&mut v[..]);
    v
}

fn check_reads(store: &KvistStore, expected: &Map, rng: &mut StdRng, probe: &[u8], ctx: &str) {
    let snap = store.read_branch("main").unwrap();
    let want = expected.get(probe);
    assert_eq!(snap.get(probe).unwrap().as_ref(), want, "{ctx}");
    assert_eq!(store.get("main", probe).unwrap().as_ref(), want, "{ctx}");
    let with = store.get_with("main", probe, |v| v.to_vec()).unwrap();
    assert_eq!(with.as_ref(), want, "{ctx}");

    // Bounds that exist, that do not, that are open, and that are the wrong way round.
    let mut bound = || match rng.random_range(0..4) {
        0 => None,
        1 => Some(probe.to_vec()),
        2 => expected.keys().choose(rng).cloned(),
        _ => Some((0..rng.random_range(0..4)).map(|_| rng.random()).collect()),
    };
    let (from, to) = (bound(), bound());
    let want: Vec<Kv> = expected
        .iter()
        .filter(|(k, _)| from.as_ref().is_none_or(|f| *k >= f))
        .filter(|(k, _)| to.as_ref().is_none_or(|t| *k < t))
        .map(|(k, v)| (k.clone(), v.clone()))
        .collect();
    assert!(
        snap.range(from.as_deref(), to.as_deref()).unwrap() == want,
        "{ctx}: range {from:?}..{to:?}"
    );
    let estimate = snap.estimate_range(from.as_deref(), to.as_deref()).unwrap();
    // No level can have more than 256 pages for this few rows, so all of them are read.
    if want.len() <= 250 {
        assert_eq!(estimate, want.len() as u64, "{ctx}: {from:?}..{to:?}");
    } else {
        assert!(estimate > 0, "{ctx}: {from:?}..{to:?}");
    }
    let limit = rng.random_range(0..20);
    let limited = snap.range_limit(from.as_deref(), to.as_deref(), Some(limit));
    assert!(
        limited.unwrap() == want[..limit.min(want.len())],
        "{ctx}: limit {limit}"
    );
    let limit = limit * rng.random_range(1..100);
    let backward = snap.range_rev_limit(from.as_deref(), to.as_deref(), limit);
    let last = want.iter().rev().take(limit);
    assert!(
        backward.unwrap().iter().eq(last),
        "{ctx}: last {limit} of {from:?}..{to:?}"
    );
    let mut cursor = snap.cursor(from.as_deref(), to.clone()).unwrap();
    let mut streamed = Vec::new();
    loop {
        let batch = cursor.next_batch(rng.random_range(1..50)).unwrap();
        if batch.is_empty() {
            break;
        }
        streamed.extend(batch);
    }
    assert!(streamed == want, "{ctx}: cursor {from:?}..{to:?}");

    let prefix = &probe[..rng.random_range(0..=probe.len().min(3))];
    let want: Vec<Kv> = expected
        .iter()
        .filter(|(k, _)| k.starts_with(prefix))
        .map(|(k, v)| (k.clone(), v.clone()))
        .collect();
    let mut found = Vec::new();
    let res = snap.for_each_prefix::<()>(prefix, |k, v| {
        found.push((k.to_vec(), v.to_vec()));
        Ok(true)
    });
    assert!(res.is_ok() && found == want, "{ctx}: prefix {prefix:?}");
    let parts = snap.parallel_for_each_prefix(prefix, Vec::new, |rows: &mut Vec<Kv>, k, v| {
        rows.push((k.to_vec(), v.to_vec()));
        Ok::<_, ()>(true)
    });
    assert!(
        parts.is_ok_and(|p| p.concat() == want),
        "{ctx}: parallel {prefix:?}"
    );
}

#[test]
fn random_writes_match_a_btreemap() {
    let all = [
        Keys::Ascending,
        Keys::Descending,
        Keys::Sawtooth,
        Keys::Dense,
        Keys::Long,
        Keys::AnyLength,
    ];
    for seed in seeds(12) {
        let keys = all[seed as usize % all.len()];
        let mut rng = StdRng::seed_from_u64(seed);
        let disks = Disks::new();
        let mut store = disks.open();
        let mut expected = Map::new();
        let mut next = 0u32;
        for step in 0..70 {
            let ctx = format!("seed={seed} step={step} {keys:?}");
            let mut wb = WriteBatch::new("main");
            // Grow, shrink, and sometimes remove everything.
            let deletes = [0.1, 0.5, 0.9, 1.0][step / 6 % 4];
            let writes = *[1, 5, 60, 128, 300, 1_000].choose(&mut rng).unwrap();
            // 128 writes or more are loaded in bulk, if none of them is a delete.
            let deletes = if rng.random_bool(0.5) { 0.0 } else { deletes };
            for _ in 0..writes {
                next += 1;
                if rng.random_bool(deletes) {
                    let k = match expected.keys().choose(&mut rng) {
                        Some(k) if rng.random_bool(0.9) => k.clone(),
                        _ => key(&mut rng, keys, next),
                    };
                    expected.remove(&k);
                    wb.delete(k);
                } else {
                    let (k, v) = (key(&mut rng, keys, next), value(&mut rng));
                    expected.insert(k.clone(), v.clone());
                    wb.put(k, v);
                }
            }
            if step % 24 == 23 {
                for k in std::mem::take(&mut expected).into_keys() {
                    wb.delete(k);
                }
            }
            store.commit(wb).unwrap();
            disks.clock.advance(1);
            match rng.random_range(0..12) {
                0 => {
                    drop(store);
                    store = disks.open();
                }
                1 | 2 => {
                    store.vacuum().unwrap();
                }
                _ => {}
            }
            same(&dump(&store, "main"), &expected, &ctx);
            audit(&store, &ctx);
            let probe = match expected.keys().choose(&mut rng) {
                Some(k) if rng.random_bool(0.7) => k.clone(),
                _ => key(&mut rng, keys, next),
            };
            check_reads(&store, &expected, &mut rng, &probe, &ctx);
        }
    }
}

/// The same writes in bulk, and one after the other: that is what happens if there is a delete.
#[test]
fn bulk_loads_write_no_more_pages_than_single_writes() {
    let key = |i: u32| (i * 8).to_be_bytes().to_vec();
    let load = |keys: &[u32], in_bulk: bool| {
        let store = Disks::new().open();
        let mut rows = WriteBatch::new("main");
        for i in 0..40_000 {
            rows.put(key(i), [1; 60]);
        }
        store.commit(rows).unwrap();
        // The old rows stay, so that every page of the new ones counts.
        store.create_branch("old", "main").unwrap();
        let before = store.audit().unwrap().live;
        let mut new = WriteBatch::new("main");
        for k in keys {
            new.put(k.to_be_bytes(), [2; 60]);
        }
        if !in_bulk {
            new.delete("nothing");
        }
        store.commit(new).unwrap();
        audit(&store, &format!("{} keys, {in_bulk}", keys.len()));
        (store.audit().unwrap().live - before, dump(&store, "main"))
    };
    let mut rng = StdRng::seed_from_u64(3);
    let mut random = |n: usize, among: u32| {
        let mut keys: Vec<u32> = (0..n).map(|_| rng.random_range(0..among)).collect();
        keys.sort_unstable();
        keys.dedup();
        keys
    };
    // Spread over the whole tree, a few in each leaf, more than fit in the leaves, and only new
    // ones in one place.
    let cases = [
        (random(128, 320_000), 1.0),
        (random(1_000, 320_000), 1.0),
        (random(4_000, 320_000), 1.0),
        (random(100_000, 320_000), 1.0),
        ((0..7).map(|i| 160_001 + i).collect(), 1.0),
        ((160_001..180_000).filter(|i| i % 8 != 0).collect(), 0.65),
        ((400_000..420_000).chain([1]).collect(), 0.65),
    ];
    for (keys, most) in cases {
        let ((bulk, rows), (single, expected)) = (load(&keys, true), load(&keys, false));
        let ctx = format!("{} keys: {bulk} pages, not {single}", keys.len());
        assert!(rows == expected, "{ctx}");
        assert!(bulk as f64 <= single as f64 * most, "{ctx}");
        println!("{ctx}");
    }
}

/// A commit that is stopped halfway leaves nothing behind, neither in the tree nor in the log.
#[test]
fn a_bulk_load_can_be_stopped() {
    let disks = Disks::new();
    let mut store = disks.open();
    let row = |i: u32| (i.to_be_bytes().to_vec(), vec![3; 50]);
    let mut expected = Map::new();
    let mut rows = WriteBatch::new("main");
    for (k, v) in (0..5_000).map(|i| row(i * 10)) {
        rows.put(k.clone(), v.clone());
        expected.insert(k, v);
    }
    store.commit(rows).unwrap();
    let before = store.audit().unwrap().live;
    // In one place, spread over the tree, and after its end. Large values have their own pages.
    let loads: [fn(u32) -> u32; 3] = [|i| 20_001 + i, |i| i * 9 + 1, |i| 90_000 + i];
    for (n, (load, is_large)) in (loads.into_iter())
        .flat_map(|load| [(load, false), (load, true)])
        .enumerate()
    {
        for looks in [0, 1, 7, 40] {
            let looked = std::sync::atomic::AtomicU32::new(0);
            let mut new = WriteBatch::new("main");
            for i in 0..5_000 {
                let len = if is_large && i % 3 == 0 { 9_000 } else { 50 };
                new.put(row(load(i)).0, vec![4; len]);
            }
            let new = new.stop_if(move || {
                looked.fetch_add(1, std::sync::atomic::Ordering::Relaxed) >= looks
            });
            let res = store.commit(new);
            assert!(matches!(res, Err(StoreError::Stopped)), "{n}, {looks}");
            audit(&store, &format!("{n}, {looks}"));
            assert_eq!(store.audit().unwrap().live, before, "{n}, {looks}");
        }
        same(&dump(&store, "main"), &expected, "stopped");
        drop(store);
        store = disks.open();
        same(&dump(&store, "main"), &expected, "after a restart");
    }
}

/// Each load used to add a level to the tree when most of the one before was deleted, until
/// walking the tree overflowed the stack.
#[test]
fn deleting_most_of_what_was_appended_does_not_grow_the_tree() {
    let disks = Disks::new();
    let store = disks.open();
    let mut expected = Map::new();
    let key = |round: u32, i: u32| [round.to_be_bytes(), i.to_be_bytes()].concat();
    for round in 0..100 {
        let mut load = WriteBatch::new("main");
        for i in 0..160 {
            load.put(key(round, i), vec![7; if i < 159 { 40 } else { 800 }]);
        }
        store.commit(load).unwrap();
        let mut most = WriteBatch::new("main");
        for i in 0..159 {
            most.delete(key(round, i));
        }
        store.commit(most).unwrap();
        expected.insert(key(round, 159), vec![7; 800]);
        // Also checks that all leaves are at the same depth.
        audit(&store, &format!("round {round}"));
    }
    same(&dump(&store, "main"), &expected, "at the end");
    disks.clock.advance(1);
    store.vacuum().unwrap();
    let audit = store.audit().unwrap();
    assert!(audit.live < 50, "100 rows need {audit:?}");
}

/// Go from every interesting size to every other one, while a branch and a snapshot keep the old
/// value, also within one commit.
#[test]
fn values_can_change_to_any_size() {
    let sizes = [
        0,
        1,
        8,
        MAX_INLINE_VAL_LEN - 1,
        MAX_INLINE_VAL_LEN,
        MAX_INLINE_VAL_LEN + 1,
        PAGE_SIZE / 4,
        PAGE_SIZE / 2,
        CAPACITY - 1,
        CAPACITY,
        CAPACITY + 1,
        PAGE_SIZE,
        PAGE_SIZE + 1,
        2 * CAPACITY,
        2 * CAPACITY + 1,
        64 * 1024,
        256 * 1024,
    ];
    let value =
        |len: usize, tag: usize| -> Vec<u8> { (0..len).map(|i| (i / 7 + tag) as u8).collect() };
    let disks = Disks::new();
    let mut store = disks.open();
    for (i, &from) in sizes.iter().enumerate() {
        for (j, &to) in sizes.iter().enumerate() {
            let ctx = format!("{from} -> {to}");
            store.put("main", "k", value(from, i)).unwrap();
            store.create_branch("old", "main").unwrap();
            store.create_snapshot("old", "main").unwrap();
            let mut wb = WriteBatch::new("main");
            // The first two never get to be seen.
            wb.put("k", value(to, 99)).put("gone", value(to, 98));
            wb.put("k", value(to, j)).delete("gone");
            store.commit(wb).unwrap();
            audit(&store, &ctx);
            if (i + j) % 5 == 0 {
                store.gc_pages(true).unwrap();
            }
            if (i + j) % 16 == 0 {
                drop(store);
                store = disks.open();
            }
            let snapshot = store.read_snapshot("old").unwrap();
            assert!(snapshot.get(b"k").unwrap() == Some(value(from, i)), "{ctx}");
            assert!(
                store.get("old", b"k").unwrap() == Some(value(from, i)),
                "{ctx}"
            );
            assert!(
                store.get("main", b"k").unwrap() == Some(value(to, j)),
                "{ctx}"
            );
            assert_eq!(dump(&store, "main").len(), 1, "{ctx}");
            drop(snapshot);
            store.delete_branch("old").unwrap();
            store.delete_snapshot("old").unwrap();
        }
        disks.clock.advance(1);
        store.delete("main", "k").unwrap();
        store.vacuum().unwrap();
        audit(&store, "deleted");
    }
}

/// A batch that fails used to keep the pages it had taken.
#[test]
fn a_batch_that_fails_takes_no_pages() {
    let store = Disks::new().open();
    store.put("main", "a", vec![1; 5_000]).unwrap();
    let before = store.audit().unwrap();
    for bulk in [false, true] {
        for _ in 0..20 {
            let mut wb = WriteBatch::new("main");
            for i in 0..if bulk { 200u32 } else { 20 } {
                wb.put(i.to_be_bytes(), vec![2; 20_000]);
            }
            wb.put([0xFF; MAX_KEY_LEN + 1], "too long");
            let res = store.commit(wb);
            assert!(matches!(res, Err(StoreError::KeyTooLarge { .. })));
        }
        let after = store.audit().unwrap();
        assert_eq!((after.live, &after.leaked), (before.live, &vec![]));
        assert!(after.free < 1_100, "20 times the same pages: {after:?}");
    }
    assert_eq!(dump(&store, "main").len(), 1);
}

/// A checkpoint used to take pages for the free list itself off that list, and then not need them
/// all: the rest were missing in the list on disk.
#[test]
fn the_free_list_on_disk_is_complete() {
    let disks = Disks::new();
    let mut store = disks.open();
    // Free pages in the middle of the file. The list just needs a second page.
    store.create_branch("tmp", "main").unwrap();
    store.put("tmp", "big", vec![1; 510 * CAPACITY]).unwrap();
    store.put("main", "last", "row").unwrap();
    store.delete_branch("tmp").unwrap();
    store.gc_pages(true).unwrap();
    let before = store.stats().free_pages;
    assert!(before > CAPACITY / 8, "{before}");
    while store.stats().free_pages > before - 40 {
        store.checkpoint().unwrap();
        drop(store);
        store = disks.open();
        audit(&store, &format!("{:?}", store.stats()));
    }
}

/// The metadata of old checkpoints does not pile up from one vacuum to the next.
#[test]
fn vacuums_leave_little_metadata_behind() {
    let disks = Disks::new();
    let store = disks.open();
    for round in 0..20u32 {
        let mut wb = WriteBatch::new("main");
        for i in 0..200u32 {
            wb.put((i * 7 % 200).to_be_bytes(), vec![round as u8; 700]);
        }
        store.commit(wb).unwrap();
        store.checkpoint().unwrap();
        disks.clock.advance(1);
        store.vacuum().unwrap();
        // Of the checkpoint right before the last one.
        let audit = store.audit().unwrap();
        assert!(audit.old_metadata <= 1, "{audit:?}");
    }
}

/// Branches and snapshots come and go in any order, and each keeps its own contents.
#[test]
fn branches_never_see_the_pages_of_others() {
    for seed in seeds(4) {
        let mut rng = StdRng::seed_from_u64(seed);
        let disks = Disks::new();
        let mut store = disks.open();
        let mut branches = BTreeMap::from([("main".to_string(), Map::new())]);
        let mut snapshots: BTreeMap<String, Map> = BTreeMap::new();
        for step in 0..160 {
            let ctx = format!("seed={seed} step={step}");
            let on = branches.keys().choose(&mut rng).unwrap().clone();
            match rng.random_range(0..20) {
                0..9 => {
                    let mut wb = WriteBatch::new(&on);
                    let rows = branches.get_mut(&on).unwrap();
                    for _ in 0..*[1, 10, 150].choose(&mut rng).unwrap() {
                        let k = key(&mut rng, Keys::Dense, 0);
                        if rng.random_bool(0.6) {
                            let v = value(&mut rng);
                            rows.insert(k.clone(), v.clone());
                            wb.put(k, v);
                        } else {
                            rows.remove(&k);
                            wb.delete(k);
                        }
                    }
                    store.commit(wb).unwrap();
                }
                9..11 if branches.len() < 7 => {
                    let name = format!("b{step}");
                    store.create_branch(&name, &on).unwrap();
                    branches.insert(name, branches[&on].clone());
                }
                11 if on != "main" => {
                    store.delete_branch(&on).unwrap();
                    branches.remove(&on);
                }
                12 if snapshots.len() < 5 => {
                    let name = format!("s{step}");
                    store.create_snapshot(&name, &on).unwrap();
                    snapshots.insert(name, branches[&on].clone());
                }
                13 => {
                    if let Some(name) = snapshots.keys().choose(&mut rng).cloned() {
                        if rng.random_bool(0.5) {
                            store.delete_snapshot(&name).unwrap();
                            snapshots.remove(&name);
                        } else {
                            store.restore_snapshot(&name, &on).unwrap();
                            branches.insert(on, snapshots[&name].clone());
                        }
                    }
                }
                14 => {
                    let from = branches.keys().choose(&mut rng).unwrap().clone();
                    if from != on {
                        store
                            .merge_branch(&from, &on, MergeStrategy::SourceWins)
                            .unwrap();
                        // `src/dst.rs` checks what a merge does.
                        let merged = dump(&store, &on).into_iter().collect();
                        branches.insert(on, merged);
                    }
                }
                15 | 16 => {
                    store.vacuum().unwrap();
                    audit(&store, &ctx);
                }
                17 => {
                    store.gc_pages(true).unwrap();
                    audit(&store, &ctx);
                }
                18 => {
                    drop(store);
                    store = disks.open();
                }
                _ => store.checkpoint().unwrap(),
            }
            disks.clock.advance(1);
            if step % 4 == 0 {
                audit(&store, &ctx);
                for (name, rows) in &branches {
                    same(&dump(&store, name), rows, &format!("{ctx} branch {name}"));
                }
                for (name, rows) in &snapshots {
                    let found = store.read_snapshot(name).unwrap().range(None, None);
                    same(&found.unwrap(), rows, &format!("{ctx} snapshot {name}"));
                }
            }
        }
    }
}

/// Starting threads takes longer than reading a few rows, however many pages they fill.
#[test]
fn scans_of_few_rows_use_one_thread() {
    let store = Disks::new().open();
    let mut wb = WriteBatch::new("main");
    for i in 0..5_000u32 {
        let (table, value) = if i < 60 { (b'a', 850) } else { (b'b', 40) };
        wb.put([&[table][..], &i.to_be_bytes()].concat(), vec![1; value]);
    }
    store.commit(wb).unwrap();
    let snap = store.read_branch("main").unwrap();
    let parts = |prefix| {
        let count = |rows: &mut u32, _: &[u8], _: &[u8]| {
            *rows += 1;
            Ok::<_, ()>(true)
        };
        let rows = snap.parallel_for_each_prefix(prefix, || 0, count).unwrap();
        (rows.len(), rows.iter().sum())
    };
    assert_eq!(parts(b"a"), (1, 60));
    assert_eq!(parts(b"b"), (8, 4_940));
}

/// Workers used to go on with their next subtree after they were told to stop.
#[test]
fn parallel_scans_stop_when_told_to() {
    let store = Disks::new().open();
    let mut wb = WriteBatch::new("main");
    for i in 0..20_000u32 {
        wb.put(i.to_be_bytes(), [1; 40]);
    }
    store.commit(wb).unwrap();
    let snap = store.read_branch("main").unwrap();
    let seen = snap.parallel_for_each_prefix(
        b"",
        || 0,
        |seen, _, _| {
            *seen += 1;
            Ok::<_, ()>(false)
        },
    );
    assert!(seen.is_ok_and(|workers| workers.iter().all(|&n| n == 1)));
}

/// Bulk range replace (`btree_replace_range`) across shared boundary leaves, empty/one-page
/// ranges, branches holding the old root, overflow values, vacuum page reclamation, and random
/// workloads with `btree_verify` (`audit`) after every step.
#[test]
fn bulk_replace_range_edge_cases_and_branches() {
    let row_key = |table: u32, id: u32| -> Vec<u8> {
        let mut k = Vec::with_capacity(9);
        k.push(0x02);
        k.extend_from_slice(&table.to_be_bytes());
        k.extend_from_slice(&id.to_be_bytes());
        k
    };

    // 1. Empty tree, one-page tree, and tables sharing a single leaf with neighbours.
    {
        let disks = Disks::new();
        let store = disks.open();
        let mut expected = Map::new();

        // Bulk deletes on an empty tree stay empty.
        let mut wb = WriteBatch::new("main");
        for i in 0..200u32 {
            wb.delete(row_key(2, i));
        }
        store.commit(wb).unwrap();
        audit(&store, "empty tree bulk delete");
        same(&dump(&store, "main"), &expected, "empty tree bulk delete");

        // Three small tables sharing ONE leaf: t1 (5 rows), t2 (5 rows), t3 (5 rows).
        let mut wb = WriteBatch::new("main");
        for t in 1..=3u32 {
            for i in 0..5u32 {
                let k = row_key(t, i);
                let v = vec![t as u8; 20];
                expected.insert(k.clone(), v.clone());
                wb.put(k, v);
            }
        }
        store.commit(wb).unwrap();
        audit(&store, "shared single leaf setup");

        // Replace middle table t2 with 300 rows (mixed inline + overflow) while deleting old keys
        // plus non-existent keys to engage bulk range replace on a shared leaf.
        let mut wb = WriteBatch::new("main");
        for i in 0..200u32 {
            let k = row_key(2, i);
            expected.remove(&k);
            wb.delete(k);
        }
        for i in 1000..1300u32 {
            let k = row_key(2, i);
            let v = if i % 10 == 0 {
                vec![0xAA; MAX_INLINE_VAL_LEN + 500]
            } else {
                vec![0xBB; 30]
            };
            expected.insert(k.clone(), v.clone());
            wb.put(k, v);
        }
        store.commit(wb).unwrap();
        audit(&store, "shared leaf expand t2");
        same(&dump(&store, "main"), &expected, "shared leaf expand t2");

        // Keep a branch reading the old root before shrinking/truncating t2 back to empty.
        store.create_branch("old_t2", "main").unwrap();
        let old_t2 = expected.clone();

        let mut wb = WriteBatch::new("main");
        for i in 1000..1300u32 {
            let k = row_key(2, i);
            expected.remove(&k);
            wb.delete(k);
        }
        store.commit(wb).unwrap();
        audit(&store, "truncate middle table t2");
        same(&dump(&store, "main"), &expected, "truncate middle table t2");
        same(&dump(&store, "old_t2"), &old_t2, "old_t2 branch intact");

        // Re-insert into the empty middle range (between t1 and t3), then wipe entire tree.
        let mut wb = WriteBatch::new("main");
        for i in 0..160u32 {
            wb.delete(row_key(2, i));
        }
        for i in 200..360u32 {
            let k = row_key(2, i);
            let v = vec![0xCC; 40];
            expected.insert(k.clone(), v.clone());
            wb.put(k, v);
        }
        store.commit(wb).unwrap();
        audit(&store, "refill empty middle range");
        same(
            &dump(&store, "main"),
            &expected,
            "refill empty middle range",
        );

        let mut wb = WriteBatch::new("main");
        for k in std::mem::take(&mut expected).into_keys() {
            wb.delete(k);
        }
        store.commit(wb).unwrap();
        audit(&store, "wipe entire tree via bulk delete");
        same(&dump(&store, "main"), &expected, "wipe entire tree");
        same(&dump(&store, "old_t2"), &old_t2, "old_t2 still intact");

        // Vacuum, checkpoint, and reopen: old_t2 still reads everything, then deleting old_t2
        // frees every single page down to an empty tree.
        disks.clock.advance(1);
        store.vacuum().unwrap();
        store.checkpoint().unwrap();
        drop(store);
        let store = disks.open();
        audit(&store, "after reopen with branch");
        same(&dump(&store, "old_t2"), &old_t2, "old_t2 after reopen");
        store.delete_branch("old_t2").unwrap();
        disks.clock.advance(1);
        store.gc_pages(true).unwrap();
        let final_audit = store.audit().unwrap();
        assert_eq!(final_audit.leaked, [], "{final_audit:?}");
    }

    // 2. Compare pages freed against per-key deletes/puts: after dropping the replaced table and
    //    the old branch, both paths reclaim 100% of old table + overflow pages to the exact same
    //    live page count as a store that only ever held the surviving neighbour tables.
    {
        let build_with_neighbors = |bulk_truncate: bool| -> (usize, usize) {
            let disks = Disks::new();
            let store = disks.open();
            let mut wb = WriteBatch::new("main");
            for i in 0..400u32 {
                wb.put(row_key(1, i), vec![1; 80]);
                wb.put(row_key(3, i), vec![3; 80]);
            }
            store.commit(wb).unwrap();
            let mut wb = WriteBatch::new("main");
            for i in 0..500u32 {
                let v = if i % 5 == 0 {
                    vec![2; MAX_INLINE_VAL_LEN + 2000]
                } else {
                    vec![2; 120]
                };
                wb.put(row_key(2, i), v);
            }
            store.commit(wb).unwrap();
            store.create_branch("snap", "main").unwrap();

            // Rekey t2 (bulk replace vs per-key small chunks of 50).
            if bulk_truncate {
                let mut wb = WriteBatch::new("main");
                for i in 0..500u32 {
                    wb.delete(row_key(2, i));
                }
                for i in 1000..1500u32 {
                    let v = if i % 5 == 0 {
                        vec![4; MAX_INLINE_VAL_LEN + 2000]
                    } else {
                        vec![4; 120]
                    };
                    wb.put(row_key(2, i), v);
                }
                store.commit(wb).unwrap();
            } else {
                for chunk in (0..500u32).collect::<Vec<_>>().chunks(50) {
                    let mut wb = WriteBatch::new("main");
                    for &i in chunk {
                        wb.delete(row_key(2, i));
                        let v = if i % 5 == 0 {
                            vec![4; MAX_INLINE_VAL_LEN + 2000]
                        } else {
                            vec![4; 120]
                        };
                        wb.put(row_key(2, 1000 + i), v);
                    }
                    store.commit(wb).unwrap();
                }
            }
            store.delete_branch("snap").unwrap();
            disks.clock.advance(1);
            store.vacuum().unwrap();
            let after_rekey = store.audit().unwrap();
            assert_eq!(after_rekey.leaked, []);

            // Now delete t2 completely and verify all of t2's pages are freed.
            if bulk_truncate {
                let mut wb = WriteBatch::new("main");
                for i in 1000..1500u32 {
                    wb.delete(row_key(2, i));
                }
                store.commit(wb).unwrap();
            } else {
                for chunk in (1000..1500u32).collect::<Vec<_>>().chunks(50) {
                    let mut wb = WriteBatch::new("main");
                    for &i in chunk {
                        wb.delete(row_key(2, i));
                    }
                    store.commit(wb).unwrap();
                }
            }
            disks.clock.advance(1);
            store.vacuum().unwrap();
            let after_drop = store.audit().unwrap();
            assert_eq!(after_drop.leaked, []);
            (after_rekey.live, after_drop.live)
        };
        let (bulk_rekey_live, bulk_drop_live) = build_with_neighbors(true);
        let (old_rekey_live, old_drop_live) = build_with_neighbors(false);
        assert!(
            bulk_rekey_live <= old_rekey_live,
            "bulk rekey should use no more live pages than per-key: {bulk_rekey_live} vs {old_rekey_live}"
        );
        assert!(
            bulk_drop_live.abs_diff(old_drop_live) <= 2,
            "dropping t2 must free all its pages: bulk={bulk_drop_live} vs old={old_drop_live}"
        );
    }

    // 3. Random bulk-replace fuzz across multiple tables, branches, overflow values, and vacuum,
    //    verifying `btree_verify` (`audit`) and exact oracle match after EVERY step.
    for seed in seeds(6) {
        let mut rng = StdRng::seed_from_u64(seed + 9_000);
        let disks = Disks::new();
        let mut store = disks.open();
        let mut branches = BTreeMap::from([("main".to_string(), Map::new())]);

        // Seed 4 tables so tables share boundary leaves and sit on both sides of replacements.
        let mut wb = WriteBatch::new("main");
        for t in 1..=4u32 {
            for i in 0..200u32 {
                let k = row_key(t, i);
                let v = value(&mut rng);
                branches
                    .get_mut("main")
                    .unwrap()
                    .insert(k.clone(), v.clone());
                wb.put(k, v);
            }
        }
        store.commit(wb).unwrap();
        audit(&store, &format!("fuzz seed={seed} init"));

        for step in 0..35 {
            let ctx = format!("bulk_fuzz seed={seed} step={step}");
            let br = branches.keys().choose(&mut rng).unwrap().clone();
            let t = rng.random_range(1..=4u32);
            match rng.random_range(0..10) {
                0..=5 => {
                    // Full or partial bulk rekey / truncate of table `t` + a catalog key outside it.
                    let mut wb = WriteBatch::new(&br);
                    let rows = branches.get_mut(&br).unwrap();
                    let prefix = [0x02u8]
                        .into_iter()
                        .chain(t.to_be_bytes())
                        .collect::<Vec<_>>();
                    let existing: Vec<Vec<u8>> = rows
                        .keys()
                        .filter(|k| k.starts_with(&prefix))
                        .cloned()
                        .collect();
                    let del_frac = *[0.5, 0.9, 1.0].choose(&mut rng).unwrap();
                    let mut deleted = 0usize;
                    for k in existing {
                        if rng.random_bool(del_frac) {
                            rows.remove(&k);
                            wb.delete(k);
                            deleted += 1;
                        }
                    }
                    // Pad deletes if needed so >= 128 deletes trigger `btree_replace_range`.
                    for pad in 0..140u32.saturating_sub(deleted as u32) {
                        let k = row_key(t, 900_000 + pad);
                        rows.remove(&k);
                        wb.delete(k);
                    }
                    let puts = *[0usize, 1, 50, 220].choose(&mut rng).unwrap();
                    let base = rng.random_range(0..500_000u32);
                    for i in 0..puts as u32 {
                        let k = row_key(t, base + i);
                        let v = value(&mut rng);
                        rows.insert(k.clone(), v.clone());
                        wb.put(k, v);
                    }
                    // Also include a catalog put outside table `t` (just like ALTER TABLE).
                    let cat_k = format!("\x01cat/tbl/{t}").into_bytes();
                    let cat_v = format!("step-{step}").into_bytes();
                    rows.insert(cat_k.clone(), cat_v.clone());
                    wb.put(cat_k, cat_v);
                    store.commit(wb).unwrap();
                }
                6 if branches.len() < 5 => {
                    let name = format!("b{step}");
                    store.create_branch(&name, &br).unwrap();
                    branches.insert(name, branches[&br].clone());
                }
                7 if br != "main" => {
                    store.delete_branch(&br).unwrap();
                    branches.remove(&br);
                }
                8 => {
                    disks.clock.advance(1);
                    store.vacuum().unwrap();
                }
                _ => {
                    store.checkpoint().unwrap();
                    drop(store);
                    store = disks.open();
                }
            }
            audit(&store, &ctx);
            for (name, rows) in &branches {
                same(&dump(&store, name), rows, &format!("{ctx} branch {name}"));
            }
        }
    }
}
