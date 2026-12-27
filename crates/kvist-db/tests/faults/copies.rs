//! Copies of a database with a long history, taken while commits and checkpoints go on.

use std::os::unix::fs::MetadataExt;
use std::path::Path;
use std::sync::Barrier;
use std::sync::atomic::{AtomicBool, Ordering};

use kvist_db::pack::{restore_pack, write_pack};
use kvist_db::{
    ReplicationReplica, StoreConfig, cold_recover_from_object_store, push_to_object_store,
};
use kvist_store::{KvistStore, PAGE_SIZE, WriteBatch};
use tempfile::TempDir;

use crate::replication::serve;
use crate::tiering::Bucket;

const WRITERS: usize = 3;
/// More than the number of commits from which on checkpoints write the history without locking out
/// writers.
const HISTORY: u32 = 1_600;

fn commit(store: &KvistStore, w: usize, n: u32) {
    let mut batch = WriteBatch::new("main");
    // Few rows, so that most of the database is history.
    batch.put(format!("{w}/{}", n % 200), n.to_le_bytes());
    batch.put(format!("{w}/last"), n.to_le_bytes());
    store.commit(batch).unwrap();
}

/// The copy must be the state after some commit, with everything that was acknowledged before.
fn verify(copy: &KvistStore, acked: &[u32], audit: bool, ctx: &str) {
    let snap = copy.read_branch("main").unwrap();
    let number = |key: String| {
        let v = snap.get(key.as_bytes()).unwrap().unwrap();
        u32::from_le_bytes(v[..].try_into().unwrap())
    };
    let mut commits = 1;
    for (w, &acked) in acked.iter().enumerate() {
        let last = number(format!("{w}/last"));
        assert!(last >= acked, "{ctx}: writer {w} lost {last}..{acked}");
        for n in last - 199..=last {
            assert_eq!(number(format!("{w}/{}", n % 200)), n, "{ctx}: writer {w}");
        }
        commits += last as usize;
    }
    assert_eq!(copy.stats().commits, commits, "{ctx}");
    let history = copy.commit_history("main", usize::MAX).unwrap();
    assert_eq!(history.len(), commits, "{ctx}");
    // Reads the tree of every commit, which takes seconds without optimizations.
    if audit {
        let audit = copy.audit().unwrap_or_else(|e| panic!("{ctx}: {e}"));
        assert!(audit.leaked.is_empty(), "{ctx}: {audit:?}");
    }
}

/// Every checkpoint writes the whole history again, and only a vacuum frees the old one. So a test
/// that commits for as long as something else takes can fill the disk.
fn check_size(dir: &Path) {
    fn size(dir: &Path) -> u64 {
        let entries = std::fs::read_dir(dir).unwrap().map(|e| e.unwrap().path());
        let sizes = entries.map(|path| match path.is_dir() {
            true => size(&path),
            false => std::fs::metadata(&path).unwrap().blocks() * 512,
        });
        sizes.sum()
    }
    let mb = size(dir) >> 20;
    assert!(mb < 1_000, "the test uses {mb} MB");
}

/// Make a copy while all writers commit, but not more than `MOST` times each.
fn during_commits(store: &KvistStore, acked: &mut [u32; WRITERS], copy: impl FnOnce()) {
    const MOST: u32 = 200;
    // Without anything new, the copy would not need a checkpoint.
    acked[0] += 1;
    commit(store, 0, acked[0]);
    let (started, done) = (Barrier::new(WRITERS + 1), AtomicBool::new(false));
    std::thread::scope(|s| {
        for (w, acked) in acked.iter_mut().enumerate() {
            let (started, done) = (&started, &done);
            s.spawn(move || {
                started.wait();
                for _ in 0..MOST {
                    if done.load(Ordering::SeqCst) {
                        break;
                    }
                    assert!(store.stats().next_page_id * (PAGE_SIZE as u64) < 300 << 20);
                    *acked += 1;
                    commit(store, w, *acked);
                }
            });
        }
        started.wait();
        let before = store.stats().commits;
        copy();
        assert!(store.stats().commits > before, "no commit during the copy");
        done.store(true, Ordering::SeqCst);
    });
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn copies_of_a_long_history_are_complete_while_commits_go_on() {
    let dir = TempDir::new().unwrap();
    let source = dir.path().join("source");
    let fast = StoreConfig {
        sync_wal_on_commit: false,
        ..StoreConfig::default()
    };
    let store = KvistStore::open(&source, fast).unwrap();
    for n in 1..=HISTORY {
        (0..WRITERS).for_each(|w| commit(&store, w, n));
    }
    drop(store);
    let store = KvistStore::open(&source, StoreConfig::default()).unwrap();
    let primary = serve(store.clone()).await;
    let mut replica = ReplicationReplica::new(primary.addr, dir.path().join("replica"));
    let bucket = Bucket::default();
    let runtime = tokio::runtime::Handle::current();
    let mut acked = [HISTORY; WRITERS];

    // Fault test bridging sync writer threads and async calls on a multi_thread test runtime.
    #[allow(clippy::disallowed_methods)]
    tokio::task::block_in_place(|| {
        for audit in [false, true] {
            let to = |kind: &str| dir.path().join(kind);
            let known = acked;
            during_commits(&store, &mut acked, || {
                write_pack(&store, "b", &to("pack"), &|_| Ok(())).unwrap();
            });
            let copy = restore_pack(&to("pack"), "b", &to("restored"), &|_| Ok(())).unwrap();
            verify(&copy, &known, audit, "backup");
            drop(copy);

            let known = acked;
            during_commits(&store, &mut acked, || {
                runtime.block_on(replica.sync_once()).unwrap();
            });
            verify(replica.store().unwrap(), &known, audit, "replica");

            let known = acked;
            during_commits(&store, &mut acked, || {
                push_to_object_store(&store, "db", &bucket).unwrap();
            });
            let copy = cold_recover_from_object_store("db", &bucket, &to("cold")).unwrap();
            verify(&copy, &known, audit, "object storage");
            drop(copy);

            check_size(dir.path());
            for kind in ["pack", "restored", "cold"] {
                std::fs::remove_dir_all(to(kind)).unwrap();
            }
        }
    });
    assert!(store.stats().online_checkpoints >= 6);
    verify(&store, &acked, false, "source");
}
