//! What sessions notice when the server stops: nothing until they are idle, and then why.

use std::sync::Arc;
use std::time::{Duration, Instant};

use kvist_store::{KvistStore, SimIo, StorageIo, StoreConfig, SystemClock};
use kvist_wire::{Drain, NEW_CLIENT_GRACE, PgWireServer};
use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::net::{TcpListener, TcpStream};
use tokio::sync::watch;
use tokio::task::JoinHandle;
use tokio_postgres::error::SqlState;
use tokio_postgres::{Client, Error, NoTls};

const LONG: Duration = Duration::from_secs(60);

struct Server {
    store: KvistStore,
    addr: String,
    drain: Drain,
    serving: JoinHandle<std::io::Result<()>>,
    _stop: watch::Sender<bool>,
}

async fn start() -> Server {
    start_with_wal(Arc::new(SimIo::new())).await
}

async fn start_with_wal(wal: Arc<dyn StorageIo>) -> Server {
    let data = Arc::new(SimIo::new());
    let clock = Arc::new(SystemClock);
    let store = KvistStore::open_with_io(data, wal, clock, StoreConfig::default()).unwrap();
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = listener.local_addr().unwrap().to_string();
    let (stop, mut stopped) = watch::channel(false);
    let server = PgWireServer::new(store.clone());
    Server {
        store,
        addr,
        drain: server.drain(),
        serving: tokio::spawn(async move { server.serve_listener(listener, &mut stopped).await }),
        _stop: stop,
    }
}

struct Session {
    client: Client,
    connection: JoinHandle<Result<(), Error>>,
}

impl Session {
    /// Wait until the server ends it, and check that it says why.
    async fn expect_goodbye(self) {
        let ended = tokio::time::timeout(LONG, self.connection).await;
        let error = ended.expect("still connected").unwrap().unwrap_err();
        assert_eq!(error.code(), Some(&SqlState::ADMIN_SHUTDOWN), "{error}");
        let message = "terminating connection due to administrator command";
        assert_eq!(error.as_db_error().unwrap().message(), message);
    }
}

impl Server {
    async fn connect(&self) -> Session {
        let url = format!("postgresql://postgres@{}/postgres", self.addr);
        let (client, connection) = tokio_postgres::connect(&url, NoTls).await.unwrap();
        let connection = tokio::spawn(connection);
        Session { client, connection }
    }

    /// Long enough ago that it is no longer new.
    async fn connect_settled(&self) -> Session {
        let session = self.connect().await;
        tokio::time::sleep(NEW_CLIENT_GRACE).await;
        session
    }

    fn finish(&self, limit: Duration) -> JoinHandle<Duration> {
        let (drain, started) = (self.drain.clone(), Instant::now());
        tokio::spawn(async move {
            drain.finish(limit).await;
            started.elapsed()
        })
    }
}

#[tokio::test(flavor = "multi_thread")]
async fn a_drain_waits_for_transactions_but_not_for_idle_sessions() {
    let server = start().await;
    let (busy, idle) = (server.connect().await, server.connect_settled().await);
    let sql = "CREATE TABLE t (id INT); BEGIN; INSERT INTO t VALUES (1)";
    busy.client.batch_execute(sql).await.unwrap();
    let finished = server.finish(LONG);
    idle.expect_goodbye().await;
    server.serving.await.unwrap().unwrap();
    assert!(
        TcpStream::connect(&server.addr).await.is_err(),
        "it still listens"
    );

    // Several statements later, also in the extended protocol.
    let insert = "INSERT INTO t VALUES ($1)";
    busy.client.execute(insert, &[&2]).await.unwrap();
    let rows = busy.client.query("SELECT id FROM t", &[]).await.unwrap();
    assert_eq!(rows.len(), 2);
    assert!(!finished.is_finished());
    busy.client.batch_execute("COMMIT").await.unwrap();
    busy.expect_goodbye().await;
    assert!(finished.await.unwrap() < LONG);
}

#[tokio::test(flavor = "multi_thread")]
async fn a_failed_transaction_ends_with_its_rollback() {
    let server = start().await;
    let session = server.connect_settled().await;
    session.client.batch_execute("BEGIN").await.unwrap();
    session
        .client
        .batch_execute("SELECT 1/0")
        .await
        .unwrap_err();
    let finished = server.finish(LONG);
    session.client.batch_execute("ROLLBACK").await.unwrap();
    session.expect_goodbye().await;
    assert!(finished.await.unwrap() < LONG);
}

#[tokio::test(flavor = "multi_thread")]
async fn whoever_takes_too_long_is_told_as_well() {
    let server = start().await;
    let (waiting, idle) = (server.connect().await, server.connect().await);
    idle.client.batch_execute("BEGIN").await.unwrap();
    let lock = "BEGIN; SELECT pg_advisory_xact_lock(1)";
    // Not by a client, whose end would let the other one go on.
    let mut owner = kvist_sql::Session::new(server.store.clone(), "main");
    owner.execute_sql(lock).unwrap();
    let statement = waiting.client.batch_execute(lock);
    let limit = Duration::from_millis(300);
    let check = async {
        // It has to run already, or it would not be a statement that is cancelled.
        tokio::time::sleep(Duration::from_millis(200)).await;
        server.finish(limit).await.unwrap()
    };
    let (failed, took) = tokio::join!(statement, check);
    assert_eq!(failed.unwrap_err().code(), Some(&SqlState::ADMIN_SHUTDOWN));
    idle.expect_goodbye().await;
    assert!(took >= limit && took < Duration::from_secs(10), "{took:?}");
}

#[tokio::test(flavor = "multi_thread")]
async fn without_a_limit_everybody_is_told_at_once() {
    let server = start().await;
    let (new, busy) = (server.connect().await, server.connect().await);
    busy.client.batch_execute("BEGIN").await.unwrap();
    assert!(server.finish(Duration::ZERO).await.unwrap() < Duration::from_secs(10));
    new.expect_goodbye().await;
    busy.expect_goodbye().await;
}

#[tokio::test(flavor = "multi_thread")]
async fn new_clients_get_time_for_their_queries_but_not_forever() {
    let server = start().await;
    let new = server.connect().await;
    let mut silent = TcpStream::connect(&server.addr).await.unwrap();
    // The second one was accepted for sure once a third one is served.
    server.connect().await;
    let finished = server.finish(LONG);
    server.drain.started().await;
    for _ in 0..3 {
        new.client.query_one("SELECT 1", &[]).await.unwrap();
    }
    new.expect_goodbye().await;
    assert_eq!(silent.read(&mut [0; 16]).await.unwrap(), 0);
    assert!(finished.await.unwrap() >= NEW_CLIENT_GRACE);
}

/// A statement that crosses the goodbye on its way must not turn it into a connection reset.
#[tokio::test(flavor = "multi_thread")]
async fn the_goodbye_arrives_even_if_the_client_sends_something() {
    let server = start().await;
    let mut raw = TcpStream::connect(&server.addr).await.unwrap();
    let startup = b"\0\0\0\x17\0\x03\0\0user\0postgres\0\0";
    assert_eq!(startup.len(), 0x17);
    raw.write_all(startup).await.unwrap();
    let mut answer = [0; 4096];
    let len = raw.read(&mut answer).await.unwrap();
    assert!(len > 0);
    tokio::time::sleep(NEW_CLIENT_GRACE).await;
    // A valid Query larger than one read, so 57P01 arrives whether the server drains or reads first.
    let mut query = Vec::with_capacity(100_032);
    let sql = format!("SELECT 1 -- {}\0", "a".repeat(100_000));
    query.push(b'Q');
    query.extend_from_slice(&((sql.len() + 4) as u32).to_be_bytes());
    query.extend_from_slice(sql.as_bytes());
    server.drain.start();
    let _ = raw.write_all(&query).await;
    let mut rest = Vec::new();
    raw.read_to_end(&mut rest).await.unwrap();
    let rest = String::from_utf8_lossy(&rest);
    assert!(rest.contains("57P01"), "{rest}");
}

/// Its commits can be held up, as if the disk was slow.
struct SlowDisk {
    file: SimIo,
    held: watch::Sender<bool>,
    waiting: watch::Sender<bool>,
}

impl StorageIo for SlowDisk {
    fn read_at(&self, offset: u64, buf: &mut [u8]) -> kvist_store::Result<usize> {
        self.file.read_at(offset, buf)
    }

    fn write_at(&self, offset: u64, buf: &[u8]) -> kvist_store::Result<()> {
        self.file.write_at(offset, buf)
    }

    fn sync(&self) -> kvist_store::Result<()> {
        while *self.held.borrow() {
            self.waiting.send_replace(true);
            std::thread::sleep(Duration::from_millis(1));
        }
        self.file.sync()
    }

    fn len(&self) -> kvist_store::Result<u64> {
        self.file.len()
    }

    fn truncate(&self, len: u64) -> kvist_store::Result<()> {
        self.file.truncate(len)
    }
}

/// Otherwise it would do the same again after it connects to the next server.
#[tokio::test(flavor = "multi_thread")]
async fn a_client_hears_of_a_commit_that_was_under_way_when_time_was_up() {
    for (sql, prepared) in [
        ("INSERT INTO t VALUES (1)", false),
        ("INSERT INTO t VALUES (1)", true),
        ("COMMIT", false),
        ("COMMIT", true),
    ] {
        let (held, waiting) = (watch::Sender::new(false), watch::Sender::new(false));
        let wal = Arc::new(SlowDisk {
            file: SimIo::new(),
            held: held.clone(),
            waiting: waiting.clone(),
        });
        let server = start_with_wal(wal).await;
        let session = server.connect().await;
        let mut before = "CREATE TABLE t (id INT)".to_string();
        if sql == "COMMIT" {
            before += "; BEGIN; INSERT INTO t VALUES (1)";
        }
        session.client.batch_execute(&before).await.unwrap();
        let statement = session.client.prepare(sql).await.unwrap();

        held.send_replace(true);
        let run = async {
            match prepared {
                true => session.client.execute(&statement, &[]).await.map(drop),
                false => session.client.batch_execute(sql).await,
            }
        };
        let time_up = async {
            let mut waiting = waiting.subscribe();
            waiting.wait_for(|w| *w).await.unwrap();
            server.drain.start();
            server.drain.end_sessions();
            // Give the session a chance to notice.
            tokio::time::sleep(Duration::from_millis(50)).await;
            held.send_replace(false);
        };
        let (done, ()) = tokio::join!(run, time_up);
        done.unwrap_or_else(|e| panic!("{sql}, prepared: {prepared}: {e:?}"));
        session.expect_goodbye().await;
        let mut check = kvist_sql::Session::new(server.store.clone(), "main");
        let found = check.execute_sql("SELECT id FROM t").unwrap();
        assert_eq!(found[0].rows.len(), 1);
    }
}
