//! Stopping and replacing a `kvistdb` process while clients use it.

mod common;

use std::collections::BTreeSet;
use std::fs::File;
use std::io;
use std::os::fd::AsRawFd;
use std::os::unix::process::CommandExt;
use std::path::{Path, PathBuf};
use std::process::{Child, Command, ExitStatus};
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};
use std::time::{Duration, Instant};

use tokio::task::JoinHandle;
use tokio_postgres::error::SqlState;
use tokio_postgres::{Client, Error, NoTls};

const LONG: Duration = Duration::from_secs(60);

/// Processes that share a data directory, all in one process group.
struct Servers {
    dir: tempfile::TempDir,
    program: PathBuf,
    groups: Vec<i32>,
}

impl Servers {
    fn new() -> Self {
        Self {
            dir: tempfile::tempdir().unwrap(),
            program: common::BIN.into(),
            groups: Vec::new(),
        }
    }

    fn data(&self) -> PathBuf {
        self.dir.path().join("data")
    }

    fn log(&self) -> String {
        std::fs::read_to_string(self.dir.path().join("log")).unwrap_or_default()
    }

    fn command(&self, args: &[&str]) -> Command {
        let mut command = Command::new(&self.program);
        command
            .args(["--listen", "127.0.0.1:0", "--no-password", "--data-dir"])
            .arg(self.data())
            .args(args);
        command
    }

    fn spawn(&mut self, command: &mut Command) -> Child {
        let log = self.dir.path().join("log");
        let log = File::options().create(true).append(true).open(log).unwrap();
        let child = command
            .process_group(0)
            .stdout(log.try_clone().unwrap())
            .stderr(log)
            .spawn()
            .unwrap();
        self.groups.push(child.id() as i32);
        child
    }

    async fn wait_for_log(&self, text: &str, times: usize) {
        let deadline = Instant::now() + LONG;
        while self.log().matches(text).count() < times {
            assert!(Instant::now() < deadline, "no {text:?} in: {}", self.log());
            tokio::time::sleep(Duration::from_millis(5)).await;
        }
    }

    /// Start a server, and return it with its connection string once it answers.
    async fn start(&mut self, args: &[&str]) -> (Child, String) {
        let before = self.log().matches("Kvist is listening on").count();
        let mut command = self.command(args);
        let child = self.spawn(&mut command);
        self.wait_for_log("Keeping", before + 1).await;
        let log = self.log();
        let (_, last) = log.rsplit_once("Kvist is listening on ").unwrap();
        let addr = last.split_whitespace().next().unwrap();
        (child, format!("postgresql://postgres@{addr}/postgres"))
    }
}

impl Drop for Servers {
    fn drop(&mut self) {
        for group in &self.groups {
            // SAFETY: always sound. A replacement is in the same group as the first process.
            unsafe { libc::kill(-group, libc::SIGKILL) };
        }
    }
}

fn send(child: &Child, signal: i32) {
    // SAFETY: always sound, and nobody has waited for the child yet.
    assert_eq!(unsafe { libc::kill(child.id() as i32, signal) }, 0);
}

async fn exit(mut child: Child) -> ExitStatus {
    let deadline = Instant::now() + LONG;
    loop {
        if let Some(status) = child.try_wait().unwrap() {
            return status;
        }
        assert!(Instant::now() < deadline, "it does not stop");
        tokio::time::sleep(Duration::from_millis(2)).await;
    }
}

struct Session {
    client: Client,
    connection: JoinHandle<Result<(), Error>>,
}

async fn connect(url: &str) -> Result<Session, Error> {
    let (client, connection) = tokio_postgres::connect(url, NoTls).await?;
    let connection = tokio::spawn(connection);
    Ok(Session { client, connection })
}

impl Session {
    async fn run(&self, sql: &str) {
        self.client.batch_execute(sql).await.unwrap();
    }

    async fn expect_goodbye(self) {
        let ended = tokio::time::timeout(LONG, self.connection).await;
        let error = ended.expect("still connected").unwrap().unwrap_err();
        assert_eq!(error.code(), Some(&SqlState::ADMIN_SHUTDOWN), "{error}");
    }
}

async fn ids(url: &str) -> BTreeSet<i32> {
    let session = connect(url).await.unwrap();
    let rows = session.client.query("SELECT id FROM t", &[]).await;
    rows.unwrap().iter().map(|row| row.get(0)).collect()
}

/// Clients that connect, insert one row, and hang up, again and again.
struct Clients {
    stop: Arc<AtomicBool>,
    done: Arc<AtomicUsize>,
    tasks: Vec<JoinHandle<Vec<i32>>>,
}

impl Clients {
    fn start(url: &str) -> Self {
        let (stop, done) = (
            Arc::new(AtomicBool::new(false)),
            Arc::new(AtomicUsize::new(0)),
        );
        let tasks = (1..=3).map(|client| {
            let (url, stop, done) = (url.to_string(), stop.clone(), done.clone());
            tokio::spawn(async move {
                let mut committed = Vec::new();
                for id in client * 1_000_000.. {
                    if stop.load(Ordering::Relaxed) {
                        break;
                    }
                    match insert(&url, id).await {
                        Ok(()) => {
                            committed.push(id);
                            done.fetch_add(1, Ordering::Relaxed);
                        }
                        Err(e) => check_harmless(&e),
                    }
                }
                committed
            })
        });
        let tasks = tasks.collect();
        Self { stop, done, tasks }
    }

    /// Wait until they have inserted some more rows.
    async fn go_on(&self) {
        let (goal, deadline) = (
            self.done.load(Ordering::Relaxed) + 20,
            Instant::now() + LONG,
        );
        while self.done.load(Ordering::Relaxed) < goal {
            assert!(Instant::now() < deadline, "no client gets an answer");
            assert!(
                !self.tasks.iter().any(JoinHandle::is_finished),
                "a client failed"
            );
            tokio::time::sleep(Duration::from_millis(5)).await;
        }
    }

    /// The rows that must be there.
    async fn stop(self) -> BTreeSet<i32> {
        self.stop.store(true, Ordering::Relaxed);
        let mut committed = BTreeSet::new();
        for task in self.tasks {
            committed.extend(task.await.unwrap());
        }
        committed
    }
}

async fn insert(url: &str, id: i32) -> Result<(), Error> {
    let session = connect(url).await?;
    let sql = "INSERT INTO t VALUES ($1)";
    session.client.execute(sql, &[&id]).await.map(drop)
}

/// On a busy machine a client can take so long that the old server no longer waits for it. That has
/// to look like the end of a session. It is never refused, and never cut off by a reset.
fn check_harmless(e: &Error) {
    let cause = std::error::Error::source(e).and_then(|e| e.downcast_ref::<io::Error>());
    let harmless = match cause {
        Some(io) => io.kind() == io::ErrorKind::UnexpectedEof,
        None => e.is_closed() || e.code() == Some(&SqlState::ADMIN_SHUTDOWN),
    };
    assert!(harmless, "{e:?}");
}

#[tokio::test(flavor = "multi_thread")]
async fn a_transaction_survives_sigterm_and_idle_clients_are_told() {
    let mut servers = Servers::new();
    let (server, url) = servers.start(&[]).await;
    let (busy, idle) = (connect(&url).await.unwrap(), connect(&url).await.unwrap());
    busy.run("CREATE TABLE t (id INT); BEGIN; INSERT INTO t VALUES (1)")
        .await;
    send(&server, libc::SIGTERM);
    idle.expect_goodbye().await;
    let refused = connect(&url).await.err().expect("it still listens");
    let cause = std::error::Error::source(&refused).unwrap();
    let kind = cause.downcast_ref::<io::Error>().unwrap().kind();
    assert_eq!(kind, io::ErrorKind::ConnectionRefused);

    busy.run("INSERT INTO t VALUES (2)").await;
    busy.run("COMMIT").await;
    busy.expect_goodbye().await;
    assert!(exit(server).await.success());
    let (_server, url) = servers.start(&[]).await;
    assert_eq!(ids(&url).await, BTreeSet::from([1, 2]));
}

#[tokio::test(flavor = "multi_thread")]
async fn a_stuck_transaction_ends_with_the_drain_timeout() {
    let mut servers = Servers::new();
    let (server, url) = servers.start(&["--drain-timeout-secs", "0.5"]).await;
    let stuck = connect(&url).await.unwrap();
    stuck
        .run("CREATE TABLE t (id INT); INSERT INTO t VALUES (1)")
        .await;
    stuck.run("BEGIN; INSERT INTO t VALUES (2)").await;
    let started = Instant::now();
    send(&server, libc::SIGTERM);
    stuck.expect_goodbye().await;
    assert!(exit(server).await.success());
    let took = started.elapsed();
    assert!(took >= Duration::from_millis(500), "{took:?}");
    assert!(took < Duration::from_secs(10), "{took:?}");
    let (_server, url) = servers.start(&[]).await;
    assert_eq!(ids(&url).await, BTreeSet::from([1]));
}

#[tokio::test(flavor = "multi_thread")]
async fn a_second_signal_does_not_wait() {
    let mut servers = Servers::new();
    let (server, url) = servers.start(&["--drain-timeout-secs", "600"]).await;
    let (stuck, idle) = (connect(&url).await.unwrap(), connect(&url).await.unwrap());
    stuck
        .run("CREATE TABLE t (id INT); INSERT INTO t VALUES (1)")
        .await;
    stuck.run("BEGIN; INSERT INTO t VALUES (2)").await;
    send(&server, libc::SIGINT);
    // Now it drains.
    idle.expect_goodbye().await;
    send(&server, libc::SIGTERM);
    assert_eq!(exit(server).await.code(), Some(1));
    let (_server, url) = servers.start(&[]).await;
    assert_eq!(ids(&url).await, BTreeSet::from([1]));
}

#[tokio::test(flavor = "multi_thread")]
async fn a_server_without_clients_stops_at_once() {
    let mut servers = Servers::new();
    let mut took = Vec::new();
    // Other processes can slow down some of them.
    for signal in [libc::SIGTERM, libc::SIGINT].repeat(5) {
        let (server, _) = servers.start(&[]).await;
        let started = Instant::now();
        send(&server, signal);
        assert!(exit(server).await.success());
        took.push(started.elapsed());
        if took.len() > 1 && took[took.len() - 1] < Duration::from_millis(100) {
            return;
        }
    }
    panic!("{took:?}");
}

#[tokio::test(flavor = "multi_thread")]
async fn sigusr2_replaces_the_process_without_losing_a_client_or_a_commit() {
    let mut servers = Servers::new();
    let (mut server, url) = servers.start(&[]).await;
    let busy = connect(&url).await.unwrap();
    busy.run("CREATE TABLE t (id INT)").await;
    let clients = Clients::start(&url);
    clients.go_on().await;

    busy.run("BEGIN; INSERT INTO t VALUES (1)").await;
    send(&server, libc::SIGUSR2);
    servers
        .wait_for_log("Waiting for the server before", 1)
        .await;
    servers.wait_for_log("Shutting down", 1).await;
    // Others can only wait now.
    tokio::time::sleep(Duration::from_millis(100)).await;
    assert!(
        server.try_wait().unwrap().is_none(),
        "it left a transaction behind"
    );
    // Some scripts also tell the old one to stop, which it does already.
    send(&server, libc::SIGTERM);
    busy.run("INSERT INTO t VALUES (2); COMMIT").await;
    busy.expect_goodbye().await;
    assert!(exit(server).await.success());

    clients.go_on().await;
    let mut committed = clients.stop().await;
    committed.extend([1, 2]);
    let missing: Vec<_> = committed.difference(&ids(&url).await).copied().collect();
    assert!(missing.is_empty(), "lost {missing:?}");
    // Branch commands reach the new process.
    assert!(common::branch(&servers.data(), &["list"]).status.success());
}

#[tokio::test(flavor = "multi_thread")]
async fn a_server_stays_if_its_replacement_cannot_start() {
    let mut servers = Servers::new();
    let program = servers.dir.path().join("kvistdb");
    let install = |from: &Path| {
        let new = program.with_extension("new");
        std::fs::copy(from, &new).unwrap();
        std::fs::rename(new, &program).unwrap();
    };
    install(common::BIN.as_ref());
    servers.program = program.clone();
    let (server, url) = servers.start(&[]).await;
    let session = connect(&url).await.unwrap();
    session
        .run("CREATE TABLE t (id INT); INSERT INTO t VALUES (1)")
        .await;

    install("/bin/ls".as_ref());
    send(&server, libc::SIGUSR2);
    servers
        .wait_for_log("cannot start the new process", 1)
        .await;
    session.run("INSERT INTO t VALUES (2)").await;
    assert_eq!(ids(&url).await.len(), 2);

    // It is not too late for one that works.
    install(common::BIN.as_ref());
    send(&server, libc::SIGUSR2);
    session.expect_goodbye().await;
    assert!(exit(server).await.success());
    assert_eq!(ids(&url).await.len(), 2);
}

/// With systemd, or anything else that opens the socket itself.
#[tokio::test(flavor = "multi_thread")]
async fn a_supervisor_can_start_the_new_process_before_it_stops_the_old_one() {
    let mut servers = Servers::new();
    let socket = std::net::TcpListener::bind("127.0.0.1:0").unwrap();
    let url = format!(
        "postgresql://postgres@{}/postgres",
        socket.local_addr().unwrap()
    );
    let start = |servers: &mut Servers| {
        let args = servers.command(&[]);
        let mut command = Command::new("/bin/sh");
        // The variable needs the process id, which stays the same.
        command
            .args(["-c", "LISTEN_PID=$$ exec \"$0\" \"$@\""])
            .arg(args.get_program())
            .args(args.get_args())
            .env("LISTEN_FDS", "1")
            .env("LISTEN_FDNAMES", "kvistdb.socket");
        let fd = socket.as_raw_fd();
        assert_ne!(fd, 3);
        // SAFETY: `dup2` may be called between `fork` and `exec`.
        unsafe {
            command.pre_exec(move || match libc::dup2(fd, 3) {
                -1 => Err(io::Error::last_os_error()),
                _ => Ok(()),
            });
        }
        servers.spawn(&mut command)
    };
    let old = start(&mut servers);
    let busy = connect(&url).await.unwrap();
    busy.run("CREATE TABLE t (id INT)").await;
    let clients = Clients::start(&url);
    clients.go_on().await;
    busy.run("BEGIN; INSERT INTO t VALUES (1)").await;

    let new = start(&mut servers);
    servers
        .wait_for_log("Waiting for the server before", 1)
        .await;
    // The old one still serves alone.
    clients.go_on().await;
    send(&old, libc::SIGTERM);
    servers.wait_for_log("Shutting down", 1).await;
    busy.run("COMMIT").await;
    assert!(exit(old).await.success());
    clients.go_on().await;
    let mut committed = clients.stop().await;
    committed.insert(1);
    let missing: Vec<_> = committed.difference(&ids(&url).await).copied().collect();
    assert!(missing.is_empty(), "lost {missing:?}");
    send(&new, libc::SIGTERM);
    assert!(exit(new).await.success());
}

/// Without any shared socket, a replacement has the address as soon as the old one drains.
#[tokio::test(flavor = "multi_thread")]
async fn a_replacement_waits_for_a_server_that_drains_but_not_for_another_one() {
    let mut servers = Servers::new();
    let (old, url) = servers.start(&[]).await;
    let second = servers.command(&[]).output().unwrap();
    let error = String::from_utf8_lossy(&second.stderr).into_owned();
    assert!(
        !second.status.success() && error.contains("already running"),
        "{error}"
    );

    let busy = connect(&url).await.unwrap();
    busy.run("CREATE TABLE t (id INT); BEGIN; INSERT INTO t VALUES (1)")
        .await;
    send(&old, libc::SIGTERM);
    servers.wait_for_log("Shutting down", 1).await;
    let addr = url.split(['@', '/']).nth(3).unwrap().to_string();
    let mut command = servers.command(&["--listen", &addr]);
    let new = servers.spawn(&mut command);
    servers
        .wait_for_log("Waiting for the server before", 1)
        .await;
    let (rows, ()) = tokio::join!(ids(&url), async {
        busy.run("COMMIT").await;
        assert!(exit(old).await.success());
    });
    assert_eq!(rows, BTreeSet::from([1]));
    send(&new, libc::SIGTERM);
    assert!(exit(new).await.success());
}
