//! Replacing the `app` process while clients use Postgres and HTTP.

use std::fs::File;
use std::os::unix::process::CommandExt;
use std::process::{Child, Command};
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};
use std::time::{Duration, Instant};

use tokio_postgres::NoTls;
use tokio_postgres::error::SqlState;

const LONG: Duration = Duration::from_secs(60);

struct Server {
    dir: tempfile::TempDir,
    child: Child,
    http: String,
    pg: String,
}

impl Server {
    async fn start() -> Self {
        let dir = tempfile::tempdir().unwrap();
        // Both are free, as nobody else gets a port of the system twice in a row.
        let ports = [(); 2].map(|()| std::net::TcpListener::bind("127.0.0.1:0").unwrap());
        let [http, pg] = ports.map(|l| l.local_addr().unwrap().port());
        let log = File::create(dir.path().join("log")).unwrap();
        let child = Command::new(env!("CARGO_BIN_EXE_app"))
            .current_dir(dir.path())
            .env_clear()
            .envs([
                ("HOST", "127.0.0.1"),
                ("PORT", &http.to_string()),
                ("KVIST_PROXY_PORT", &pg.to_string()),
                ("DATABASE_URL", "sqlite:app.db"),
                ("KVIST_DATA_DIR", "kvist"),
                ("KVIST_AUTH_DISABLED", "1"),
                ("KVIST_DB_AUTH_DISABLED", "1"),
                ("BACKUP_SCHEDULE", "off"),
            ])
            .process_group(0)
            .stdout(log.try_clone().unwrap())
            .stderr(log)
            .spawn()
            .unwrap();
        let this = Self {
            dir,
            child,
            http: format!("http://127.0.0.1:{http}/readyz"),
            pg: format!("postgresql://postgres@127.0.0.1:{pg}/postgres"),
        };
        this.wait_for_log("http listening", 1).await;
        this
    }

    fn log(&self) -> String {
        std::fs::read_to_string(self.dir.path().join("log")).unwrap()
    }

    async fn wait_for_log(&self, text: &str, times: usize) {
        let deadline = Instant::now() + LONG;
        while self.log().matches(text).count() < times {
            assert!(Instant::now() < deadline, "no {text:?} in: {}", self.log());
            tokio::time::sleep(Duration::from_millis(5)).await;
        }
    }

    fn send(&self, signal: &str) {
        let kill = Command::new("kill")
            .args([signal, &self.child.id().to_string()])
            .status();
        assert!(kill.unwrap().success());
    }

    async fn exits_cleanly(&mut self) -> Duration {
        let started = Instant::now();
        while self.child.try_wait().unwrap().is_none() {
            assert!(started.elapsed() < LONG, "it does not stop: {}", self.log());
            tokio::time::sleep(Duration::from_millis(2)).await;
        }
        assert!(self.child.wait().unwrap().success(), "{}", self.log());
        started.elapsed()
    }
}

impl Drop for Server {
    fn drop(&mut self) {
        // The process that replaced it is in the same group.
        let group = format!("-{}", self.child.id());
        let _ = Command::new("kill").args(["-KILL", "--", &group]).status();
        let _ = self.child.wait();
    }
}

type Connection = tokio::task::JoinHandle<Result<(), tokio_postgres::Error>>;

async fn connect(url: &str) -> Result<(tokio_postgres::Client, Connection), tokio_postgres::Error> {
    let (client, connection) = tokio_postgres::connect(url, NoTls).await?;
    Ok((client, tokio::spawn(connection)))
}

async fn expect_goodbye(connection: Connection) {
    let ended = tokio::time::timeout(LONG, connection).await;
    let error = ended.expect("still connected").unwrap().unwrap_err();
    assert_eq!(error.code(), Some(&SqlState::ADMIN_SHUTDOWN), "{error}");
}

/// Memory that a large query used would stay with an idle server otherwise.
#[cfg(all(feature = "jemalloc", target_os = "linux", not(target_env = "musl")))]
#[tokio::test]
async fn a_server_has_a_thread_that_returns_memory() {
    let server = Server::start().await;
    let names: Vec<String> = std::fs::read_dir(format!("/proc/{}/task", server.child.id()))
        .unwrap()
        .filter_map(|thread| std::fs::read_to_string(thread.ok()?.path().join("comm")).ok())
        .collect();
    let returns = |name: &String| name.starts_with("jemalloc_bg");
    assert!(names.iter().any(returns), "{names:?}");
}

#[tokio::test(flavor = "multi_thread")]
async fn sigusr2_replaces_the_server_without_refusing_anyone() {
    let mut server = Server::start().await;
    let (busy, busy_connection) = connect(&server.pg).await.unwrap();
    busy.batch_execute("CREATE TABLE t (id INT)").await.unwrap();

    // What each client got so far. Their tasks panic if they are refused.
    let stop = Arc::new(AtomicBool::new(false));
    let (rows, pages) = (Arc::new(AtomicUsize::new(0)), Arc::new(AtomicUsize::new(0)));
    let (url, stopped, done) = (server.pg.clone(), stop.clone(), rows.clone());
    let sql = tokio::spawn(async move {
        while !stopped.load(Ordering::Relaxed) {
            let inserted = async {
                let (client, _) = connect(&url).await?;
                client.batch_execute("INSERT INTO t VALUES (0)").await
            };
            match inserted.await {
                Ok(()) => drop(done.fetch_add(1, Ordering::Relaxed)),
                // It was too slow for the old server.
                Err(e) => {
                    let told = e.is_closed() || e.code() == Some(&SqlState::ADMIN_SHUTDOWN);
                    assert!(told, "{e:?}");
                }
            }
        }
    });
    let (url, stopped, done) = (server.http.clone(), stop.clone(), pages.clone());
    let http = tokio::spawn(async move {
        while !stopped.load(Ordering::Relaxed) {
            // A connection of its own for each request.
            let client = reqwest::Client::builder().no_proxy().build().unwrap();
            let answer = client.get(&url).send().await.unwrap();
            assert!(answer.status().is_success());
            done.fetch_add(1, Ordering::Relaxed);
        }
    });
    let go_on = async |sql: &tokio::task::JoinHandle<()>, http: &tokio::task::JoinHandle<()>| {
        let deadline = Instant::now() + LONG;
        let goals = [&rows, &pages].map(|n| n.load(Ordering::Relaxed) + 10);
        while rows.load(Ordering::Relaxed) < goals[0] || pages.load(Ordering::Relaxed) < goals[1] {
            assert!(!sql.is_finished() && !http.is_finished(), "a client failed");
            assert!(Instant::now() < deadline, "no answer");
            tokio::time::sleep(Duration::from_millis(5)).await;
        }
    };
    go_on(&sql, &http).await;

    busy.batch_execute("BEGIN; INSERT INTO t VALUES (1)")
        .await
        .unwrap();
    server.send("-USR2");
    server.wait_for_log("draining active connections", 1).await;
    busy.batch_execute("INSERT INTO t VALUES (2); COMMIT")
        .await
        .unwrap();
    expect_goodbye(busy_connection).await;
    go_on(&sql, &http).await;
    server.exits_cleanly().await;
    go_on(&sql, &http).await;
    stop.store(true, Ordering::Relaxed);
    sql.await.unwrap();
    http.await.unwrap();

    let (client, _connection) = connect(&server.pg).await.unwrap();
    let count = "SELECT count(*) FILTER (WHERE id > 0), count(*) FILTER (WHERE id = 0) FROM t";
    let found = client.query_one(count, &[]).await.unwrap();
    assert_eq!(found.get::<_, i64>(0), 2);
    // One of a client that was not told about it is possible.
    assert!(found.get::<_, i64>(1) >= rows.load(Ordering::Relaxed) as i64);
}

#[tokio::test(flavor = "multi_thread")]
async fn sigterm_ends_idle_clients_at_once() {
    let mut server = Server::start().await;
    let (_idle, connection) = connect(&server.pg).await.unwrap();
    server.send("-TERM");
    expect_goodbye(connection).await;
    let took = server.exits_cleanly().await;
    assert!(took < Duration::from_secs(10), "{took:?}");
}

#[tokio::test(flavor = "multi_thread")]
async fn a_server_without_clients_stops_at_once() {
    let mut took = Vec::new();
    // Other processes can slow down some of them.
    for _ in 0..5 {
        let mut server = Server::start().await;
        server.send("-TERM");
        took.push(server.exits_cleanly().await);
        if took[took.len() - 1] < Duration::from_millis(100) {
            return;
        }
    }
    panic!("{took:?}");
}
