//! Lookups of many rows ask the disk for the next pages while they read the ones before, but only if
//! reads really wait for a disk.

mod common;

use std::collections::HashSet;
use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering::SeqCst};
use std::sync::{Arc, Mutex};
use std::time::Duration;

use common::{q, run, sess};
use kvist_sql::Session;
use kvist_store::{KvistStore, PAGE_SIZE, Result, SimIo, StorageIo, StoreConfig, SystemClock};

/// A disk on which a page takes time, unless it was asked for before.
#[derive(Default)]
struct SlowDisk {
    disk: SimIo,
    is_slow: AtomicBool,
    takes_hints: AtomicBool,
    asked: Mutex<HashSet<u64>>,
    waits: AtomicUsize,
    reads: AtomicUsize,
    hints: AtomicUsize,
}

impl StorageIo for SlowDisk {
    fn read_at(&self, offset: u64, buf: &mut [u8]) -> Result<usize> {
        self.reads.fetch_add(1, SeqCst);
        let page = offset / PAGE_SIZE as u64;
        if self.is_slow.load(SeqCst) && !self.asked.lock().unwrap().contains(&page) {
            self.waits.fetch_add(1, SeqCst);
            std::thread::sleep(Duration::from_micros(100));
        }
        self.disk.read_at(offset, buf)
    }
    fn write_at(&self, offset: u64, buf: &[u8]) -> Result<()> {
        self.disk.write_at(offset, buf)
    }
    fn sync(&self) -> Result<()> {
        self.disk.sync()
    }
    fn len(&self) -> Result<u64> {
        self.disk.len()
    }
    fn truncate(&self, len: u64) -> Result<()> {
        self.disk.truncate(len)
    }
    fn reads_ahead(&self) -> bool {
        self.takes_hints.load(SeqCst)
    }
    fn will_read(&self, offset: u64, len: u64) {
        assert_eq!((offset % PAGE_SIZE as u64, len % PAGE_SIZE as u64), (0, 0));
        self.hints.fetch_add(1, SeqCst);
        let page = offset / PAGE_SIZE as u64;
        (self.asked.lock().unwrap()).extend(page..page + len / PAGE_SIZE as u64);
    }
}

fn open(disk: &Arc<SlowDisk>, wal: &Arc<SimIo>) -> KvistStore {
    let config = StoreConfig {
        cache_pages: Some(16_384),
        ..StoreConfig::default()
    };
    KvistStore::open_with_io(disk.clone(), wal.clone(), Arc::new(SystemClock), config).unwrap()
}

/// What `sql` finds after a restart, how often it waited for the disk, and how many hints it gave.
fn after_restart(disk: &Arc<SlowDisk>, wal: &Arc<SimIo>, sql: &str) -> (String, usize, usize) {
    let st = open(disk, wal);
    let mut s = sess(&st);
    // The catalog.
    run(
        &mut s,
        "SELECT * FROM t WHERE id = 1; SELECT * FROM picks WHERE n = 1",
    );
    disk.asked.lock().unwrap().clear();
    disk.waits.store(0, SeqCst);
    disk.hints.store(0, SeqCst);
    let found = q(&mut s, sql);
    (found, disk.waits.load(SeqCst), disk.hints.load(SeqCst))
}

const ROWS: u64 = 40_000;

fn fill(disk: &Arc<SlowDisk>, wal: &Arc<SimIo>) {
    let st = open(disk, wal);
    let mut s: Session = sess(&st);
    run(
        &mut s,
        &format!(
            "CREATE TABLE t (id INT PRIMARY KEY, a INT, note TEXT);
             INSERT INTO t SELECT i, CASE WHEN i * 7919 % 100 = 1 THEN 1 ELSE i + 9 END, repeat('x', 200) || i
                 FROM generate_series(1, {ROWS}) i;
             CREATE INDEX t_a ON t (a);
             CREATE TABLE picks (n INT PRIMARY KEY, id INT NOT NULL);
             INSERT INTO picks SELECT i, i * 7919 % {ROWS} + 1 FROM generate_series(1, 200) i"
        ),
    );
    st.checkpoint().unwrap();
}

#[test]
fn lookups_wait_less_for_a_slow_disk() {
    let (disk, wal) = (Arc::<SlowDisk>::default(), Arc::<SimIo>::default());
    fill(&disk, &wal);
    let many = [
        "SELECT count(*), sum(id), min(note) FROM (SELECT * FROM t WHERE a = 1 OFFSET 0) x",
        "SELECT count(*), sum(id), min(note) FROM (SELECT * FROM t WHERE a BETWEEN 0 AND 5 OFFSET 0) x",
        "SELECT count(*), sum(t.id), min(t.note) FROM picks p JOIN t ON t.id = p.id",
        "SELECT count(*), sum(id) FROM (SELECT * FROM t WHERE id IN (SELECT id FROM picks)) x",
    ];
    let few = [
        "SELECT id FROM t WHERE id = 20000",
        "SELECT id FROM t WHERE a BETWEEN 2010 AND 2019",
        "SELECT id FROM t WHERE id IN (5, 5000, 10000, 15000, 20000, 25000, 30000)",
    ];
    disk.is_slow.store(true, SeqCst);
    for (sql, is_many) in many
        .map(|q| (q, true))
        .into_iter()
        .chain(few.map(|q| (q, false)))
    {
        disk.takes_hints.store(false, SeqCst);
        let (want, before, none) = after_restart(&disk, &wal, sql);
        assert_eq!(none, 0, "{sql}");
        disk.takes_hints.store(true, SeqCst);
        let (found, waits, hints) = after_restart(&disk, &wal, sql);
        assert_eq!(found, want, "{sql}");
        if is_many {
            assert!(
                waits * 4 < before,
                "{sql}: waited {waits} times, not {before}"
            );
        } else {
            assert_eq!((waits, hints), (before, 0), "{sql}");
        }
    }
}

/// The system has all pages, or Kvist itself: hints would only cost time.
#[test]
fn nothing_is_asked_for_if_reads_are_fast() {
    let (disk, wal) = (Arc::<SlowDisk>::default(), Arc::<SimIo>::default());
    fill(&disk, &wal);
    disk.takes_hints.store(true, SeqCst);
    let sql = "SELECT count(*), sum(id) FROM (SELECT * FROM t WHERE a = 1 OFFSET 0) x";
    // Reads can be slow by chance on a busy machine, but not every time.
    let is_quiet = (0..20).any(|_| {
        disk.reads.store(0, SeqCst);
        let (_, _, hints) = after_restart(&disk, &wal, sql);
        assert!(disk.reads.load(SeqCst) > 300);
        hints == 0
    });
    assert!(is_quiet);

    let st = open(&disk, &wal);
    let mut s = sess(&st);
    q(&mut s, sql);
    disk.hints.store(0, SeqCst);
    disk.is_slow.store(true, SeqCst);
    disk.reads.store(0, SeqCst);
    q(&mut s, sql);
    assert_eq!([&disk.reads, &disk.hints].map(|n| n.load(SeqCst)), [0, 0]);
}
