//! Rows that an index finds are read from the disk many at a time, if they are not in the cache.

use std::collections::BTreeSet;
use std::sync::atomic::{AtomicU64, Ordering::SeqCst};
use std::sync::{Arc, Mutex};
use std::time::Duration;

use kvist_sql::{PART_BYTES, Session, parse_one};
use kvist_store::{KvistStore, PAGE_SIZE, SimIo, StorageIo, StoreConfig, StoreError, SystemClock};

type WhenTold = Box<dyn Fn() + Send>;

/// Remembers which pages it had to read, and which it knew of before.
#[derive(Default)]
struct Disk {
    file: SimIo,
    read: Mutex<BTreeSet<u64>>,
    told: Mutex<BTreeSet<u64>>,
    /// Pages that it did not know of, and that are not right after the one before either: those the
    /// system reads by itself.
    not_told: AtomicU64,
    last: AtomicU64,
    when_told: Mutex<Option<WhenTold>>,
    /// Pages that can be read until it breaks, 0 = all.
    breaks_after: AtomicU64,
}

impl StorageIo for Disk {
    fn read_at(&self, o: u64, b: &mut [u8]) -> kvist_store::Result<usize> {
        if self.breaks_after.load(SeqCst) > 0 && self.breaks_after.fetch_sub(1, SeqCst) == 1 {
            self.breaks_after.store(1, SeqCst);
            return Err(StoreError::Io(std::io::Error::other("broken disk")));
        }
        let page = o / PAGE_SIZE as u64;
        let is_near = (1..=2).contains(&page.wrapping_sub(self.last.swap(page, SeqCst)));
        let is_told = self.told.lock().unwrap().contains(&page);
        if self.read.lock().unwrap().insert(page) && !is_told && !is_near {
            self.not_told.fetch_add(1, SeqCst);
        }
        // Like a disk, and unlike the memory of the system.
        std::thread::sleep(Duration::from_micros(50));
        self.file.read_at(o, b)
    }
    fn write_at(&self, o: u64, b: &[u8]) -> kvist_store::Result<()> {
        self.file.write_at(o, b)
    }
    fn sync(&self) -> kvist_store::Result<()> {
        self.file.sync()
    }
    fn len(&self) -> kvist_store::Result<u64> {
        self.file.len()
    }
    fn truncate(&self, len: u64) -> kvist_store::Result<()> {
        self.file.truncate(len)
    }
    fn can_read_ahead(&self) -> bool {
        true
    }
    fn will_read(&self, o: u64, len: u64) {
        let page = PAGE_SIZE as u64;
        assert!(len > 0 && o.is_multiple_of(page) && len.is_multiple_of(page));
        let pages = o / page..(o + len) / page;
        self.told.lock().unwrap().extend(pages);
        if let Some(f) = &*self.when_told.lock().unwrap() {
            f();
        }
    }
}

/// Pages in the cache. Without a size of their own, stores would count their pages together.
const LARGE: usize = 20_000;

struct Db {
    data: Arc<Disk>,
    wal: Arc<SimIo>,
}

impl Db {
    /// 8,000 rows on about 1300 pages. Those with `few = 0` are 200 rows, all over the table.
    fn new() -> Self {
        let db = Db {
            data: Arc::default(),
            wal: Arc::default(),
        };
        let store = db.open(LARGE);
        let setup = "CREATE EXTENSION IF NOT EXISTS pg_trgm;
            CREATE TABLE t (id INT PRIMARY KEY, few INT, many INT, empty INT, part INT, name TEXT, pad TEXT, doc JSONB, words TSVECTOR);
            INSERT INTO t SELECT i, CASE WHEN r < 200 THEN 0 ELSE i END, CASE WHEN r < 1200 THEN 0 ELSE i END, CASE WHEN r >= 200 THEN i END, r,
                CASE WHEN r < 200 THEN 'needle ' ELSE 'other ' END || i, repeat('x', 500),
                CASE WHEN r < 200 THEN '{\"a\": 1}' ELSE '{\"a\": 2}' END::jsonb,
                to_tsvector('simple', CASE WHEN r < 200 THEN 'needle' ELSE 'other' END)
            FROM (SELECT i, i * 5077 % 8000 AS r FROM generate_series(1, 8000) i) x;
            CREATE INDEX t_few ON t (few);
            CREATE INDEX t_many ON t (many);
            CREATE INDEX t_empty ON t (empty);
            CREATE INDEX t_part ON t (id) WHERE part < 200;
            CREATE INDEX t_name ON t USING gin (name gin_trgm_ops);
            CREATE INDEX t_doc ON t USING gin (doc);
            CREATE INDEX t_words ON t USING gin (words);
            CREATE INDEX t_best ON t USING bm25 (name);";
        Session::new(store.clone(), "main")
            .execute_sql(setup)
            .unwrap();
        store.checkpoint().unwrap();
        db
    }

    /// With an empty cache.
    fn open(&self, cache_pages: usize) -> KvistStore {
        let config = StoreConfig {
            cache_pages: Some(cache_pages),
            ..StoreConfig::default()
        };
        let clock = Arc::new(SystemClock);
        let store = KvistStore::open_with_io(self.data.clone(), self.wal.clone(), clock, config);
        self.data.forget();
        store.unwrap()
    }
}

impl Disk {
    fn forget(&self) {
        self.read.lock().unwrap().clear();
        self.told.lock().unwrap().clear();
        self.not_told.store(0, SeqCst);
    }

    fn told(&self) -> usize {
        self.told.lock().unwrap().len()
    }
}

/// Pages that are on their way, and the statements that they are for.
fn pages_ahead(store: &KvistStore) -> (usize, usize) {
    store.read_branch("main").unwrap().pages_ahead()
}

const BY_INDEX: &str = "SELECT id, name FROM t WHERE few = 0";

fn queries() -> Vec<(String, &'static str)> {
    let ids: Vec<_> = (0..200).map(|i| (i * 97 % 8000 + 1).to_string()).collect();
    let few = ids.join(", ");
    vec![
        (BY_INDEX.into(), "t_few"),
        ("SELECT id, name FROM t WHERE few <= 0".into(), "t_few"),
        (
            "SELECT id, name FROM t WHERE empty IS NULL".into(),
            "t_empty",
        ),
        (
            "SELECT id, name FROM t WHERE few = 0 OR empty IS NULL".into(),
            "AnyOf",
        ),
        ("SELECT id, name FROM t WHERE part < 200".into(), "t_part"),
        (
            format!("SELECT id, name FROM t WHERE id IN ({few})"),
            "PRIMARY KEY",
        ),
        (
            format!("SELECT id, name FROM t WHERE few IN ({few})"),
            "t_few",
        ),
        (
            "SELECT id, name FROM t WHERE name LIKE '%needle%'".into(),
            "t_name",
        ),
        (
            "SELECT id, name FROM t WHERE doc @> '{\"a\": 1}'".into(),
            "t_doc",
        ),
        (
            "SELECT id, name FROM t WHERE words @@ 'needle'::tsquery".into(),
            "t_words",
        ),
        (
            "SELECT id, name FROM t ORDER BY bm25_score(name, 'needle') DESC LIMIT 150".into(),
            "t_best",
        ),
    ]
}

#[test]
fn the_disk_knows_of_the_next_rows() {
    let db = Db::new();
    for (sql, index) in queries() {
        let store = db.open(LARGE);
        let mut session = Session::new(store.clone(), "main");
        let plan = session.execute_sql(&format!("EXPLAIN {sql}")).unwrap();
        let plan = format!("{:?}", plan[0].rows);
        assert!(plan.contains(index), "{sql}: {plan}");

        let store = db.open(LARGE);
        let mut session = Session::new(store.clone(), "main");
        let cold = session.execute_sql(&sql).unwrap().remove(0).rows;
        assert!(cold.len() > 100, "{sql}: {} rows", cold.len());
        let (read, told) = (&db.data.read, db.data.told());
        let (all, alone) = (read.lock().unwrap().len(), db.data.not_told.load(SeqCst));
        assert!(told > 100, "{sql}: only {told} of {all} pages");
        // This index looks up the length of each text first, one after another.
        let by_index = if index == "t_best" { 130 } else { 0 };
        assert!(
            alone < 60 + by_index,
            "{sql}: waits for {alone} of {all} pages alone"
        );
        {
            let (read, told) = (read.lock().unwrap(), db.data.told.lock().unwrap());
            for page in told.difference(&read) {
                let block = page / 16 * 16;
                let needed = read.range(block..block + 16).count();
                assert!(needed > 1, "{sql}: page {page} is not needed");
            }
        }
        assert_eq!(pages_ahead(&store), (0, 0), "{sql}");

        db.data.forget();
        let warm = session.execute_sql(&sql).unwrap().remove(0).rows;
        assert_eq!(format!("{cold:?}"), format!("{warm:?}"), "{sql}");
        assert_eq!(
            (read.lock().unwrap().len(), db.data.told()),
            (0, 0),
            "{sql}"
        );
    }
}

#[test]
fn a_cache_that_is_too_small_for_the_rows_changes_nothing() {
    let db = Db::new();
    for (sql, _) in queries() {
        let rows = |cache| {
            let mut session = Session::new(db.open(cache), "main");
            format!("{:?}", session.execute_sql(&sql).unwrap()[0].rows)
        };
        assert_eq!(rows(1), rows(LARGE), "{sql}");
    }
}

#[test]
fn no_pages_stay_on_their_way_after_a_statement_that_is_cancelled_or_fails() {
    let db = Db::new();
    let store = db.open(LARGE);
    let mut session = Session::new(store.clone(), "main");
    let (handle, most) = (session.interrupt(), Arc::new(AtomicU64::new(0)));
    *db.data.when_told.lock().unwrap() = Some(Box::new({
        let (store, most) = (store.clone(), most.clone());
        move || {
            most.fetch_max(pages_ahead(&store).0 as u64, SeqCst);
            handle.cancel();
        }
    }));
    // A statement looks only now and then whether it was cancelled.
    let ids: Vec<_> = (0..1500).map(|i| (i * 5 + 1).to_string()).collect();
    let by_id = format!("SELECT name FROM t WHERE id IN ({})", ids.join(", "));
    let err = session.execute_sql(&by_id).unwrap_err().to_string();
    assert!(err.contains("cancel"), "{err}");
    assert!(most.load(SeqCst) > 0);
    assert_eq!(pages_ahead(&store), (0, 0));
    *db.data.when_told.lock().unwrap() = None;

    // From the first page to one of the last.
    for reads in [1, 5, 10, 20, 40, 80, 160] {
        let store = db.open(LARGE);
        let mut session = Session::new(store.clone(), "main");
        session.execute_sql("SELECT 1 FROM t LIMIT 0").unwrap();
        db.data.breaks_after.store(reads, SeqCst);
        let err = session.execute_sql(BY_INDEX).unwrap_err().to_string();
        assert!(err.contains("broken disk"), "{reads}: {err}");
        assert_eq!(pages_ahead(&store), (0, 0), "{reads}");
        db.data.breaks_after.store(0, SeqCst);
        assert_eq!(session.execute_sql(BY_INDEX).unwrap()[0].rows.len(), 200);
    }
}

#[test]
fn a_statement_reads_page_after_page_if_others_read_ahead() {
    let db = Db::new();
    let store = db.open(LARGE);
    let snapshot = store.read_branch("main").unwrap();
    let all = snapshot.range(None, None).unwrap();
    drop(snapshot);
    drop(store);
    let keys: Vec<_> = all.iter().map(|(key, _)| key.as_slice()).collect();
    let store = db.open(LARGE);
    let snapshot = store.read_branch("main").unwrap();

    let ahead = |n: usize| {
        let some = keys.iter().skip(n).step_by(1000).copied();
        snapshot.read_ahead(some.collect())
    };
    let others: Vec<_> = (0..4).map(|n| ahead(250 * n)).collect();
    let (pages, statements) = pages_ahead(&store);
    assert!(
        (100..4096).contains(&pages) && statements == 4,
        "{pages}, {statements}"
    );
    db.data.forget();
    let mut session = Session::new(store.clone(), "main");
    assert_eq!(session.execute_sql(BY_INDEX).unwrap()[0].rows.len(), 200);
    assert_eq!((db.data.told(), pages_ahead(&store)), (0, (pages, 4)));
    drop(others);
    assert_eq!(pages_ahead(&store), (0, 0));
    drop(session);
    let mut session = Session::new(db.open(LARGE), "main");
    session.execute_sql(BY_INDEX).unwrap();
    assert!(db.data.told() > 100);
}

#[test]
fn whole_blocks_are_read_only_while_more_than_one_statement_reads_ahead() {
    let db = Db::new();
    let all = (db.open(LARGE).read_branch("main").unwrap()).range(None, None);
    let keys: Vec<_> = all.unwrap().into_iter().map(|(key, _)| key).collect();
    let not_needed = |other: bool| {
        let store = db.open(LARGE);
        let snapshot = store.read_branch("main").unwrap();
        let some = keys.iter().step_by(5000).map(Vec::as_slice);
        let ahead = other.then(|| snapshot.read_ahead(some.collect()));
        assert_eq!(pages_ahead(&store).1, other as usize);
        db.data.forget();
        let mut session = Session::new(store.clone(), "main");
        session.execute_sql(BY_INDEX).unwrap();
        drop(ahead);
        let (read, told) = (db.data.read.lock().unwrap(), db.data.told.lock().unwrap());
        told.difference(&read).count()
    };
    assert_eq!(not_needed(false), 0);
    assert!(not_needed(true) > 100);
}

#[test]
fn rows_that_lie_next_to_each_other_are_left_to_the_system() {
    let db = Db::new();
    let ids: Vec<_> = (3000..4000).map(|i| i.to_string()).collect();
    let sql = format!("SELECT id, name FROM t WHERE id IN ({})", ids.join(", "));
    let mut session = Session::new(db.open(LARGE), "main");
    assert_eq!(session.execute_sql(&sql).unwrap()[0].rows.len(), 1000);
    let (read, told) = (db.data.read.lock().unwrap().len(), db.data.told());
    assert!(read > 150 && told < 10, "{told} of {read} pages");
}

#[test]
fn a_large_result_is_read_ahead_while_the_client_gets_it() {
    PART_BYTES.store(20_000, SeqCst);
    let db = Db::new();
    for sql in [
        "SELECT id, name FROM t WHERE many = 0",
        "SELECT id, name FROM t WHERE many = 0 ORDER BY id",
        "SELECT id, name FROM t WHERE many = 0 ORDER BY id DESC",
    ] {
        let store = db.open(LARGE);
        let mut session = Session::new(store.clone(), "main");
        let statement = parse_one(sql).unwrap();
        let first = session.execute_in_parts(&statement, &[], Vec::new(), |_| Ok(()));
        let (first, rest) = first.unwrap();
        let (mut rest, _running) = rest.unwrap_or_else(|| panic!("not sent in parts: {sql}"));
        let mut rows = first.rows.len();
        let mut parts = 1;
        loop {
            // The client can take as long as it wants for this part.
            assert_eq!(pages_ahead(&store), (0, 0), "{sql}: part {parts}");
            if rest.is_done() {
                break;
            }
            rows += session.next_rows(&mut rest).unwrap().len();
            parts += 1;
        }
        assert_eq!(rows, 1200, "{sql}");
        assert!(parts > 1, "{sql}");
        let (all, told) = (db.data.read.lock().unwrap().len(), db.data.told());
        let alone = db.data.not_told.load(SeqCst);
        assert!(told > 500, "{sql}: only {told} of {all} pages");
        assert!(alone < 80, "{sql}: waits for {alone} of {all} pages alone");
    }
}

#[test]
fn rows_for_a_short_result_are_read_ahead() {
    let db = Db::new();
    // Aggregates only look rows up if they are few.
    let ids: Vec<_> = (0..100).map(|i| (i * 79 + 1).to_string()).collect();
    let some = format!("FROM t WHERE id IN ({})", ids.join(", "));
    for (sql, rows, least) in [
        (
            "SELECT id, name FROM t WHERE few = 0 ORDER BY pad, name DESC LIMIT 5".into(),
            5,
            100,
        ),
        (format!("SELECT count(*) {some} AND name <> ''"), 1, 80),
        (format!("SELECT count(name) {some}"), 1, 80),
        (format!("SELECT id % 2, max(name) {some} GROUP BY 1"), 2, 80),
    ] {
        let mut session = Session::new(db.open(LARGE), "main");
        assert_eq!(session.execute_sql(&sql).unwrap()[0].rows.len(), rows);
        let (told, alone) = (db.data.told(), db.data.not_told.load(SeqCst));
        assert!(
            told > least && alone < 60,
            "{sql}: {told} pages, waits for {alone} alone"
        );
    }
}
