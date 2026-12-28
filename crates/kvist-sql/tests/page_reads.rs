//! A query that runs again finds its pages in the cache, also those that only the planner reads.

use std::sync::Arc;
use std::sync::atomic::{AtomicU64, Ordering::SeqCst};

use kvist_sql::Session;
use kvist_store::{KvistStore, SimIo, StorageIo, StoreConfig, SystemClock, WriteBatch};

/// Counts how often the data file is read.
#[derive(Default)]
struct CountingIo {
    disk: SimIo,
    reads: AtomicU64,
}

impl StorageIo for CountingIo {
    fn read_at(&self, o: u64, b: &mut [u8]) -> kvist_store::Result<usize> {
        self.reads.fetch_add(1, SeqCst);
        self.disk.read_at(o, b)
    }
    fn write_at(&self, o: u64, b: &[u8]) -> kvist_store::Result<()> {
        self.disk.write_at(o, b)
    }
    fn sync(&self) -> kvist_store::Result<()> {
        self.disk.sync()
    }
    fn len(&self) -> kvist_store::Result<u64> {
        self.disk.len()
    }
    fn truncate(&self, len: u64) -> kvist_store::Result<()> {
        self.disk.truncate(len)
    }
}

#[derive(Default)]
struct Disks {
    data: Arc<CountingIo>,
    wal: Arc<SimIo>,
}

impl Disks {
    /// With an empty cache.
    fn open(&self) -> KvistStore {
        let (data, wal) = (self.data.clone(), self.wal.clone());
        let config = StoreConfig::default();
        KvistStore::open_with_io(data, wal, Arc::new(SystemClock), config).unwrap()
    }

    fn reads(&self, f: impl FnOnce()) -> u64 {
        let before = self.data.reads.load(SeqCst);
        f();
        self.data.reads.load(SeqCst) - before
    }
}

#[test]
fn a_query_that_runs_again_reads_nothing_from_disk() {
    let disks = Disks::default();
    let store = disks.open();
    let setup = "CREATE TABLE teams (id INT PRIMARY KEY, name TEXT);
        CREATE TABLE orders (id INT PRIMARY KEY, team_id INT, user_id INT, note TEXT);
        CREATE INDEX ON orders (team_id);
        CREATE INDEX ON orders (user_id);
        INSERT INTO teams SELECT i, 'team ' || i FROM generate_series(1, 20) i;
        INSERT INTO orders SELECT i, i % 20 + 1, i % 100, repeat('x', 80)
            FROM generate_series(1, 5000) i;";
    Session::new(store.clone(), "main")
        .execute_sql(setup)
        .unwrap();
    store.checkpoint().unwrap();
    drop(store);

    for sql in [
        "SELECT * FROM teams",
        "SELECT count(*) FROM orders WHERE note <> 'y'",
        // Finds the rows with one index, and estimates how many the other one has.
        "SELECT * FROM orders WHERE user_id = 3 AND team_id = 4",
        // Estimates the size of `orders`, but reads only a few rows of it.
        "SELECT o.id, t.name FROM orders o JOIN teams t ON t.id = o.team_id ORDER BY o.id LIMIT 20",
        "SELECT * FROM teams t WHERE EXISTS (SELECT 1 FROM orders o WHERE o.team_id = t.id)",
    ] {
        let mut session = Session::new(disks.open(), "main");
        let mut reads = || disks.reads(|| drop(session.execute_sql(sql).unwrap()));
        assert!(reads() > 0, "{sql}");
        assert_eq!(reads(), 0, "{sql}");
    }
}

#[test]
fn scans_and_estimates_read_each_page_once() {
    // One thread reads the small table, several read the large one.
    for rows in [90, 20_000] {
        let disks = Disks::default();
        let store = disks.open();
        let mut wb = WriteBatch::new("main");
        for i in 0..rows {
            wb.put(format!("{i:06}"), vec![b'x'; 400]);
        }
        store.commit(wb).unwrap();
        store.checkpoint().unwrap();
        drop(store);

        let snapshot = disks.open().read_branch("main").unwrap();
        let estimate = || {
            snapshot.rough_range_size(Some(b"000010"), None).unwrap();
        };
        assert!(disks.reads(estimate) > 0);
        assert_eq!(disks.reads(estimate), 0, "estimate, {rows} rows");

        let store = disks.open();
        let pages = store.stats().next_page_id;
        let snapshot = store.read_branch("main").unwrap();
        let scan = || {
            let count = |n: &mut u64, _: &[u8], _: &[u8]| {
                *n += 1;
                Ok::<_, ()>(true)
            };
            let parts = snapshot.parallel_for_each_prefix(b"", || 0, count);
            assert_eq!(parts.unwrap().iter().sum::<u64>(), rows);
        };
        let first = disks.reads(scan);
        assert!(first <= pages, "{first} reads of {pages} pages");
        assert_eq!(disks.reads(scan), 0, "scan, {rows} rows");
    }
}

/// The large column of these rows has its own pages.
#[test]
fn a_new_index_reads_only_its_columns() {
    let disks = Disks::default();
    let setup = "CREATE TABLE docs (id INT PRIMARY KEY, body TEXT, a INT);
        INSERT INTO docs SELECT i, repeat('x', 100000), i % 7 FROM generate_series(1, 100) i;";
    let store = disks.open();
    (Session::new(store.clone(), "main").execute_sql(setup)).unwrap();
    store.checkpoint().unwrap();
    drop(store);

    let mut session = Session::new(disks.open(), "main");
    let reads = disks.reads(|| {
        let made = session.execute_sql("CREATE INDEX docs_id ON docs (id)");
        drop(made.unwrap());
    });
    assert!(reads < 200, "{reads}");
}

#[test]
fn add_unique_constraint_and_column_read_only_their_columns() {
    for sql in [
        "ALTER TABLE docs ADD CONSTRAINT docs_id_u UNIQUE (id)",
        "ALTER TABLE docs ADD COLUMN tag INT UNIQUE",
        "ALTER TABLE docs2 ADD PRIMARY KEY (id) DEFERRABLE",
    ] {
        let disks = Disks::default();
        let setup = "CREATE TABLE docs (id INT PRIMARY KEY, body TEXT, a INT);
            INSERT INTO docs SELECT i, repeat('x', 100000), i % 7 FROM generate_series(1, 100) i;
            CREATE TABLE docs2 (id INT, body TEXT, a INT);
            INSERT INTO docs2 SELECT i, repeat('x', 100000), i % 7 FROM generate_series(1, 100) i;";
        let store = disks.open();
        (Session::new(store.clone(), "main").execute_sql(setup)).unwrap();
        store.checkpoint().unwrap();
        drop(store);

        let mut session = Session::new(disks.open(), "main");
        let reads = disks.reads(|| {
            let made = session.execute_sql(sql);
            drop(made.unwrap());
        });
        assert!(reads < 200, "{sql}: {reads}");
    }
}
