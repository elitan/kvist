//! Scans share the cores of the machine. They give them back whatever happens, and find the same
//! with one thread as with several.

mod common;

use std::collections::HashSet;
use std::panic::{AssertUnwindSafe, catch_unwind};
use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering::SeqCst};
use std::sync::{Arc, Mutex, MutexGuard};
use std::thread::{self, ThreadId};
use std::time::{Duration, Instant};

use common::*;
use kvist_store::{
    KvistStore, ReadSnapshot, SimIo, StorageIo, StoreConfig, StoreError, SystemClock, WriteBatch,
    busy_cores,
};

/// The count is one for the whole process.
fn alone() -> MutexGuard<'static, ()> {
    static ALONE: Mutex<()> = Mutex::new(());
    let guard = ALONE.lock().unwrap_or_else(|e| e.into_inner());
    assert_eq!(busy_cores(), 0);
    guard
}

fn wait_for(what: &str, is_done: impl Fn() -> bool) {
    let start = Instant::now();
    while !is_done() {
        assert!(start.elapsed() < Duration::from_secs(60), "{what}");
        thread::sleep(Duration::from_millis(1));
    }
}

/// More than tests may have on any machine.
const SCANS: usize = 400;

/// Run `f` while so many other scans are under way that no core is free.
fn without_free_cores<T>(f: impl FnOnce() -> T) -> T {
    until_cores_are_free(|_| f())
}

/// Like [`without_free_cores`], but `f` can end the other scans with the function it gets.
fn until_cores_are_free<T>(f: impl FnOnce(&(dyn Fn() + Sync)) -> T) -> T {
    let st = store();
    st.put("main", "k", "v").unwrap();
    let done = AtomicBool::new(false);
    let scan = || {
        let wait = |_: &mut (), _: &[u8], _: &[u8]| {
            wait_for("the end of the test", || done.load(SeqCst));
            Ok::<_, ()>(true)
        };
        let snapshot = st.read_branch("main").unwrap();
        snapshot.parallel_for_each_prefix(b"", || (), wait).unwrap();
    };
    thread::scope(|s| {
        for _ in 0..SCANS {
            s.spawn(scan);
        }
        wait_for("all scans", || busy_cores() == SCANS);
        let end = || {
            done.store(true, SeqCst);
            wait_for("the end of the other scans", || busy_cores() < SCANS / 2);
        };
        let res = catch_unwind(AssertUnwindSafe(|| f(&end)));
        done.store(true, SeqCst);
        res.unwrap()
    })
}

const ROWS: usize = 5_000;

fn some_numbers() -> WriteBatch {
    let mut wb = WriteBatch::new("main");
    for i in 0..ROWS {
        wb.put(format!("{i:05}"), (0.1 * i as f64).to_le_bytes().to_vec());
    }
    wb
}

fn numbers() -> (KvistStore, ReadSnapshot) {
    let st = store();
    st.commit(some_numbers()).unwrap();
    let snapshot = st.read_branch("main").unwrap();
    (st, snapshot)
}

#[test]
fn a_scan_uses_free_cores_only_and_finds_the_same() {
    let _alone = alone();
    let (_st, snapshot) = numbers();
    let scan = || {
        let threads = Mutex::new(HashSet::<ThreadId>::new());
        let init = || {
            threads.lock().unwrap().insert(thread::current().id());
            // So that each thread gets a part.
            thread::sleep(Duration::from_millis(20));
            0.0
        };
        let sums = snapshot.parallel_for_each_prefix(b"", init, |sum: &mut f64, _, v| {
            assert!(busy_cores() > 0);
            *sum += f64::from_le_bytes(v.try_into().unwrap());
            Ok::<_, ()>(true)
        });
        (sums.unwrap(), threads.into_inner().unwrap())
    };
    let (sums, threads) = scan();
    assert_eq!(sums.len(), 8);
    assert!(threads.len() > 1);
    assert_eq!(busy_cores(), 0);

    let (same, one) = without_free_cores(scan);
    assert_eq!(same, sums);
    assert_eq!(one, HashSet::from([thread::current().id()]));
    assert_eq!(busy_cores(), 0);
}

/// Too few rows for a second thread, but a condition can take long. The same if cores get free later.
#[test]
fn a_slow_scan_gets_more_threads_later() {
    let _alone = alone();
    let st = store();
    let mut wb = WriteBatch::new("main");
    for i in 0..250 {
        wb.put(format!("{i:03}"), vec![7; 300]);
    }
    st.commit(wb).unwrap();
    let snapshot = st.read_branch("main").unwrap();
    let scan = |per_row: Duration, after_20: &(dyn Fn() + Sync)| {
        let threads = Mutex::new(HashSet::<ThreadId>::new());
        let rows = AtomicUsize::new(0);
        let init = || {
            threads.lock().unwrap().insert(thread::current().id());
            Vec::new()
        };
        let keep = |keys: &mut Vec<Vec<u8>>, k: &[u8], _: &[u8]| {
            if !per_row.is_zero() {
                thread::sleep(per_row);
            }
            if rows.fetch_add(1, SeqCst) == 20 {
                after_20();
            }
            keys.push(k.to_vec());
            Ok::<_, ()>(true)
        };
        let keys = snapshot.parallel_for_each_prefix(b"", init, keep).unwrap();
        assert_eq!(keys.iter().flatten().count(), 250);
        (keys, threads.into_inner().unwrap().len())
    };
    let slow = Duration::from_millis(1);
    let (keys, threads) = scan(slow, &|| ());
    assert!(threads > 1);
    // One for each of four cores, however few rows there are.
    assert_eq!(keys.len(), 4);
    assert!(keys.concat().is_sorted());
    assert_eq!(without_free_cores(|| scan(slow, &|| ())), (keys.clone(), 1));
    let (same, threads) = until_cores_are_free(|end| scan(slow, end));
    assert!(same == keys && threads > 1);
    assert_eq!(busy_cores(), 0);
}

/// Tells how many cores are busy while the thread of a test reads a page, and can fail.
struct WatchedDisk {
    disk: SimIo,
    reader: ThreadId,
    reads: AtomicUsize,
    most_busy: AtomicUsize,
    fails: AtomicBool,
}

impl StorageIo for WatchedDisk {
    fn read_at(&self, offset: u64, buf: &mut [u8]) -> Result<usize, StoreError> {
        if thread::current().id() == self.reader {
            self.reads.fetch_add(1, SeqCst);
            self.most_busy.fetch_max(busy_cores(), SeqCst);
            if self.fails.load(SeqCst) {
                return Err(StoreError::Io(std::io::Error::other("of this test")));
            }
        }
        self.disk.read_at(offset, buf)
    }
    fn write_at(&self, offset: u64, buf: &[u8]) -> Result<(), StoreError> {
        self.disk.write_at(offset, buf)
    }
    fn sync(&self) -> Result<(), StoreError> {
        self.disk.sync()
    }
    fn len(&self) -> Result<u64, StoreError> {
        self.disk.len()
    }
    fn truncate(&self, len: u64) -> Result<(), StoreError> {
        self.disk.truncate(len)
    }
}

#[test]
fn a_core_is_free_while_its_thread_waits_for_the_disk() {
    let _alone = alone();
    let data = Arc::new(WatchedDisk {
        disk: SimIo::new(),
        reader: thread::current().id(),
        reads: AtomicUsize::new(0),
        most_busy: AtomicUsize::new(0),
        fails: AtomicBool::new(false),
    });
    let wal = Arc::new(SimIo::new());
    let open = || {
        let config = StoreConfig::default();
        KvistStore::open_with_io(data.clone(), wal.clone(), Arc::new(SystemClock), config).unwrap()
    };
    let st = open();
    st.commit(some_numbers()).unwrap();
    st.checkpoint().unwrap();
    drop(st);
    for fails in [false, true] {
        let st = open();
        let snapshot = st.read_branch("main").unwrap();
        data.reads.store(0, SeqCst);
        data.fails.store(fails, SeqCst);
        let count = |_: &mut (), _: &[u8], _: &[u8]| Ok::<_, ()>(true);
        // The second scan is long enough for more threads.
        for prefix in ["01", ""] {
            let res = snapshot.parallel_for_each_prefix(prefix.as_bytes(), || (), count);
            assert_eq!(res.is_err(), fails);
        }
        data.fails.store(false, SeqCst);
        assert!(data.reads.load(SeqCst) > 0);
        assert_eq!(data.most_busy.load(SeqCst), 0);
        assert_eq!(busy_cores(), 0);
    }
}

/// Waiting for the disk takes no core. As soon as the table is in the cache, the count matters again.
#[test]
#[allow(clippy::disallowed_methods)]
fn a_cold_scan_uses_threads_without_free_cores() {
    let _alone = alone();
    let (data, wal) = (Arc::new(SimIo::new()), Arc::new(SimIo::new()));
    let open = || {
        let config = StoreConfig::default();
        KvistStore::open_with_io(data.clone(), wal.clone(), Arc::new(SystemClock), config).unwrap()
    };
    let st = open();
    st.commit(some_numbers()).unwrap();
    st.checkpoint().unwrap();
    drop(st);

    let st = open();
    let snapshot = st.read_branch("main").unwrap();
    let scan = || {
        let threads = Mutex::new(HashSet::<ThreadId>::new());
        let busy = AtomicUsize::new(0);
        let init = || {
            threads.lock().unwrap().insert(thread::current().id());
            busy.fetch_max(busy_cores(), SeqCst);
            thread::sleep(Duration::from_millis(20));
            0
        };
        let count = |n: &mut usize, _: &[u8], _: &[u8]| {
            *n += 1;
            Ok::<_, ()>(true)
        };
        let counts = snapshot.parallel_for_each_prefix(b"", init, count).unwrap();
        assert_eq!(counts.iter().sum::<usize>(), ROWS);
        (threads.into_inner().unwrap().len(), busy.into_inner())
    };
    let [(cold, busy), (warm, _)] = without_free_cores(|| [scan(), scan()]);
    assert_eq!(cold, thread::available_parallelism().unwrap().get().min(8));
    // A helper can see a core that `if_free` takes and gives back at once.
    assert!((SCANS + 1..=SCANS + 2).contains(&busy), "{busy}");
    assert_eq!(warm, 1);
    assert_eq!(busy_cores(), 0);
}

#[test]
fn the_first_error_counts_and_cores_are_given_back() {
    let _alone = alone();
    let (_st, snapshot) = numbers();
    let scan = || {
        let fold = |_: &mut (), k: &[u8], _: &[u8]| match k {
            // The last part fails long before this one.
            b"01234" => {
                thread::sleep(Duration::from_millis(20));
                Err(1234)
            }
            _ if k > b"01234".as_slice() => Err(0),
            _ => Ok(true),
        };
        snapshot.parallel_for_each_prefix(b"", || (), fold)
    };
    for _ in 0..20 {
        assert!(matches!(scan(), Err(Err(1234))));
        assert_eq!(busy_cores(), 0);
    }
    assert!(matches!(without_free_cores(scan), Err(Err(1234))));
    assert_eq!(busy_cores(), 0);
}

#[test]
fn cores_are_given_back_after_a_panic() {
    let _alone = alone();
    let (_st, snapshot) = numbers();
    let caller = thread::current().id();
    for on_caller in [true, false] {
        let panics = AtomicUsize::new(0);
        let scan = || {
            let fold = |_: &mut (), _: &[u8], _: &[u8]| {
                if (thread::current().id() == caller) == on_caller {
                    panics.fetch_add(1, SeqCst);
                    panic!("of this test");
                }
                Ok::<_, StoreError>(true)
            };
            let init = || thread::sleep(Duration::from_millis(20));
            snapshot.parallel_for_each_prefix(b"", init, fold).is_ok()
        };
        let scan = || catch_unwind(AssertUnwindSafe(scan)).is_err();
        // This thread only waits if it has help.
        assert!(if on_caller {
            without_free_cores(scan)
        } else {
            scan()
        });
        assert!(panics.load(SeqCst) > 0);
        assert_eq!(busy_cores(), 0);
    }
}

#[test]
fn queries_find_the_same_with_one_thread_and_give_cores_back() {
    let _alone = alone();
    let st = store();
    let setup = format!(
        "CREATE TABLE t (id INT PRIMARY KEY, k INT, f FLOAT8, name TEXT);
         INSERT INTO t SELECT i, i * 7919 % 101, 0.1 * i, 'name ' || i FROM generate_series(1, {ROWS}) i"
    );
    run(&mut sess(&st), &setup);
    let queries = [
        "SELECT sum(f), avg(f), sum(f * 1.1) FROM t",
        "SELECT k, sum(f), string_agg(name, ',') FROM t GROUP BY k",
        "SELECT * FROM t WHERE name LIKE '%7%'",
        "SELECT avg(f), min(name), max(f) FROM t WHERE k < 50",
    ];
    let all = || queries.map(|sql| q(&mut sess(&st), sql));
    let found = all();
    assert_eq!(busy_cores(), 0);
    assert_eq!(without_free_cores(all), found);

    // Fails in the middle of the table.
    let sql = "SELECT sum(1 / (id - 2500)) FROM t";
    assert_eq!(code(&mut sess(&st), sql), "22012");
    assert_eq!(busy_cores(), 0);

    // Takes seconds, if nobody stops it.
    let sql = "SELECT count(*) FROM t WHERE length(repeat(name, 100000)) = id";
    let mut s = sess(&st);
    let interrupt = s.interrupt();
    let res = thread::scope(|scope| {
        let query = scope.spawn(|| s.execute_sql(sql).map(drop));
        wait_for("the scan", || busy_cores() > 0);
        wait_for("the cancel", || interrupt.cancel());
        query.join().unwrap()
    });
    assert!(res.unwrap_err().to_string().contains("cancel"));
    assert_eq!(busy_cores(), 0);
    assert_eq!(q(&mut s, "SELECT count(*) FROM t"), ROWS.to_string());
}
