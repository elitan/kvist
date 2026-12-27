//! Short reads run on the threads that serve all connections. Longer ones must not hold them up.

use std::sync::Arc;
use std::sync::atomic::Ordering::Relaxed;
use std::time::{Duration, Instant};

use kvist_store::{KvistStore, SimIo, StorageIo, StoreConfig, SystemClock};
use kvist_wire::{PgWireServer, SHORT_READS};
use tokio::net::TcpListener;
use tokio::sync::{Mutex, MutexGuard, watch};
use tokio_postgres::{Client, NoTls, SimpleQueryMessage};

/// Two threads for all connections, as `worker_threads` below.
const THREADS: usize = 2;

struct Server {
    store: KvistStore,
    url: String,
    _stop: watch::Sender<bool>,
}

/// The counters are for the whole process.
async fn alone() -> MutexGuard<'static, ()> {
    static ONE: Mutex<()> = Mutex::const_new(());
    ONE.lock().await
}

async fn serve(store: KvistStore) -> Server {
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = listener.local_addr().unwrap();
    let (stop, mut stopped) = watch::channel(false);
    let server = PgWireServer::new(store.clone());
    tokio::spawn(async move { server.serve_listener(listener, &mut stopped).await });
    let url = format!("postgresql://postgres@{addr}/postgres");
    Server {
        store,
        url,
        _stop: stop,
    }
}

async fn start() -> Server {
    let (data, wal) = (Arc::new(SimIo::new()), Arc::new(SimIo::new()));
    let clock = Arc::new(SystemClock);
    let store = KvistStore::open_with_io(data, wal, clock, StoreConfig::default()).unwrap();
    let mut s = kvist_sql::Session::new(store.clone(), "main");
    s.execute_sql(
        "CREATE TABLE t (id INT PRIMARY KEY, grp INT, note TEXT);
         INSERT INTO t SELECT i, i % 1000, 'note ' || i FROM generate_series(1, 20000) i;
         CREATE INDEX t_grp ON t (grp)",
    )
    .unwrap();
    serve(store).await
}

impl Server {
    async fn connect(&self) -> Client {
        let (client, connection) = tokio_postgres::connect(&self.url, NoTls).await.unwrap();
        tokio::spawn(connection);
        client
    }
}

/// How many reads ended on the thread of their connection, and how many had to leave it, meanwhile.
async fn count<T>(f: impl Future<Output = T>) -> (T, [u64; 2]) {
    let now = || [SHORT_READS[0].load(Relaxed), SHORT_READS[1].load(Relaxed)];
    let before = now();
    let res = f.await;
    let after = now();
    (res, [after[0] - before[0], after[1] - before[1]])
}

async fn ids(client: &Client, sql: &str) -> Vec<String> {
    let messages = client.simple_query(sql).await.unwrap();
    let id = |m: &SimpleQueryMessage| match m {
        SimpleQueryMessage::Row(row) => Some(row.get(0).unwrap().to_string()),
        _ => None,
    };
    messages.iter().filter_map(id).collect()
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_statement_that_was_too_long_is_not_tried_for_a_while() {
    let _alone = alone().await;
    let server = start().await;
    let client = server.connect().await;
    let page = "SELECT id FROM t WHERE id > $1 ORDER BY id LIMIT $2";
    let (short, long) = (client.prepare(page).await, client.prepare(page).await);
    let (short, long) = (short.unwrap(), long.unwrap());
    let run = async |stmt, limit: i64, times| {
        for _ in 0..times {
            let rows = client.query(stmt, &[&5, &limit]).await.unwrap();
            assert_eq!(rows.len() as i64, limit);
            assert_eq!(rows[0].get::<_, i32>(0), 6);
        }
    };
    assert_eq!(count(run(&short, 20, 10)).await.1, [10, 0]);
    assert_eq!(count(run(&long, 5_000, 101)).await.1, [0, 1]);
    assert_eq!(count(run(&long, 5_000, 1)).await.1, [0, 1]);
    // Each statement has its own memory.
    assert_eq!(count(run(&short, 20, 10)).await.1, [10, 0]);
    // Those that are not prepared share one.
    let simple = async |sql, times| {
        for _ in 0..times {
            ids(&client, sql).await;
        }
    };
    let small = "SELECT id FROM t WHERE grp = 5";
    assert_eq!(count(simple(small, 10)).await.1, [10, 0]);
    assert_eq!(count(simple("SELECT id FROM t", 1)).await.1, [0, 1]);
    assert_eq!(count(simple(small, 110)).await.1, [10, 0]);
    // What pools ask, and drivers with parameters.
    assert_eq!(count(simple("SELECT 1", 3)).await.1, [3, 0]);
    let one = client.prepare("SELECT 1").await.unwrap();
    assert_eq!(count(client.query(&one, &[])).await.1, [1, 0]);
}

/// Parts of a result by `Execute` with a number of rows, and many statements at once.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn portals_and_pipelines_get_the_same_rows() {
    let _alone = alone().await;
    let server = start().await;
    let mut client = server.connect().await;
    let page = "SELECT id FROM t WHERE id > $1 ORDER BY id LIMIT $2";
    let stmt = client.prepare(page).await.unwrap();
    let tx = client.transaction().await.unwrap();
    for limit in [7_i64, 20, 3_000] {
        let portal = tx.bind(&stmt, &[&10, &limit]).await.unwrap();
        let mut got = Vec::new();
        loop {
            let part = tx.query_portal(&portal, 6).await.unwrap();
            if part.is_empty() {
                break;
            }
            got.extend(part.iter().map(|r| r.get::<_, i32>(0)));
        }
        assert_eq!(got, (11..11 + limit as i32).collect::<Vec<_>>());
    }
    tx.commit().await.unwrap();

    let stmt = client.prepare(page).await.unwrap();
    let wanted = |i: i32| if i % 50 == 7 { 2_000_i64 } else { 3 };
    let all = (0..500).map(|i| {
        let (client, stmt) = (&client, &stmt);
        async move {
            let rows = client.query(stmt, &[&i, &wanted(i)]).await.unwrap();
            assert_eq!(rows.len() as i64, wanted(i));
            assert_eq!(rows[0].get::<_, i32>(0), i + 1);
        }
    });
    let mut running: Vec<_> = all.map(Box::pin).collect();
    // All are sent before the first one is answered.
    std::future::poll_fn(|cx| {
        running.retain_mut(|f| f.as_mut().poll(cx).is_pending());
        match running.is_empty() {
            true => std::task::Poll::Ready(()),
            false => std::task::Poll::Pending,
        }
    })
    .await;
}

/// More of them than threads. Others still get answers, and each can be stopped.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn long_reads_leave_the_threads_to_others() {
    let _alone = alone().await;
    let server = start().await;
    let mut s = kvist_sql::Session::new(server.store.clone(), "main");
    // Every row takes long enough for the scan to go on for the whole test.
    s.execute_sql(
        "CREATE TABLE slow (id INT PRIMARY KEY, note TEXT);
         INSERT INTO slow SELECT i, repeat('ab', 1000) FROM generate_series(1, 20000) i",
    )
    .unwrap();
    let pattern = "%a%a%a%a%a%a%a%a%a%a%c%";
    let sql = format!("SELECT id FROM slow WHERE note LIKE '{pattern}'");
    let mut long = Vec::new();
    for i in 0..THREADS * 4 {
        let client = server.connect().await;
        if i % 2 == 0 {
            client
                .batch_execute("SET statement_timeout = 1000")
                .await
                .unwrap();
        }
        let (token, sql) = (client.cancel_token(), sql.clone());
        let running = tokio::spawn(async move {
            loop {
                if let Err(e) = client.query(&sql, &[]).await {
                    return e;
                }
            }
        });
        long.push((i, token, running));
    }
    let client = server.connect().await;
    let short = client
        .prepare("SELECT id FROM t WHERE grp = $1 AND id > 0")
        .await
        .unwrap();
    let mut slowest = Duration::ZERO;
    for i in 0..200 {
        let started = Instant::now();
        let rows = client.query(&short, &[&i]).await.unwrap();
        assert_eq!(rows.len(), 20);
        slowest = slowest.max(started.elapsed());
    }
    assert!(slowest < Duration::from_secs(5), "{slowest:?}");
    for (i, token, running) in long {
        if i % 2 == 1 {
            token.cancel_query(NoTls).await.unwrap();
        }
        let limit = Duration::from_secs(30);
        let error = tokio::time::timeout(limit, running).await.unwrap().unwrap();
        let message = error.as_db_error().unwrap().message();
        let why = ["statement timeout", "user request"][i % 2];
        assert_eq!(message, format!("canceling statement due to {why}"));
    }
}

/// Reads of it can be held up.
struct SlowDisk {
    file: Arc<SimIo>,
    held: watch::Sender<bool>,
}

impl StorageIo for SlowDisk {
    fn read_at(&self, offset: u64, buf: &mut [u8]) -> kvist_store::Result<usize> {
        while *self.held.borrow() {
            std::thread::sleep(Duration::from_millis(1));
        }
        self.file.read_at(offset, buf)
    }

    fn write_at(&self, offset: u64, buf: &[u8]) -> kvist_store::Result<()> {
        self.file.write_at(offset, buf)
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
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn reads_that_wait_for_the_disk_leave_the_threads_to_others() {
    let _alone = alone().await;
    let (data, wal) = (Arc::new(SimIo::new()), Arc::new(SimIo::new()));
    let held = watch::Sender::new(false);
    let open = || {
        let disk = SlowDisk {
            file: data.clone(),
            held: held.clone(),
        };
        let clock = Arc::new(SystemClock);
        let config = StoreConfig::default();
        KvistStore::open_with_io(Arc::new(disk), wal.clone(), clock, config).unwrap()
    };
    {
        let store = open();
        let mut s = kvist_sql::Session::new(store.clone(), "main");
        s.execute_sql(
            "CREATE TABLE t (id INT PRIMARY KEY, note TEXT);
             INSERT INTO t SELECT i, 'note ' || i FROM generate_series(1, 20000) i",
        )
        .unwrap();
        store.checkpoint().unwrap();
    }
    let server = serve(open()).await;
    let client = server.connect().await;
    let sql = "SELECT id FROM t WHERE id = 5 AND note = 'note 5'";
    assert_eq!(ids(&client, sql).await, ["5"]);
    let mut waiting = Vec::new();
    for i in 0..THREADS as i32 * 4 {
        let client = server.connect().await;
        // Knows the table already, but not the page.
        ids(&client, sql).await;
        let id = 2_000 * (i + 1);
        waiting.push(async move {
            let sql = format!("SELECT id FROM t WHERE id = {id} AND note = 'note {id}'");
            assert_eq!(ids(&client, &sql).await, [id.to_string()]);
        });
    }
    // If they do not, not even a timeout would end the test.
    let (at_last, started) = (held.clone(), Instant::now());
    std::thread::spawn(move || {
        std::thread::sleep(Duration::from_secs(20));
        at_last.send_replace(false);
    });
    held.send_replace(true);
    let waiting: Vec<_> = waiting.into_iter().map(tokio::spawn).collect();
    tokio::time::sleep(Duration::from_millis(100)).await;
    for _ in 0..50 {
        assert_eq!(ids(&client, sql).await, ["5"]);
    }
    assert!(
        started.elapsed() < Duration::from_secs(10),
        "nobody answers"
    );
    assert!(waiting.iter().all(|w| !w.is_finished()));
    held.send_replace(false);
    for reader in waiting {
        reader.await.unwrap();
    }
}
