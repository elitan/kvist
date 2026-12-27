//! Stopping a server, and replacing it by another process without refusing a client.
//!
//! Only one process may have a data directory open, so the new one can't serve before the old one
//! has finished. But both can have the listening sockets. While neither accepts connections, the
//! system completes them anyway and keeps them in the queue of the socket, where they wait for the
//! new process.
//!
//! The new process gets the sockets from the old one (`SIGUSR2`, see [`Upgrades`]), or from
//! systemd or anything else that follows the `LISTEN_FDS` convention.

use std::fmt::Write as _;
use std::fs::{File, OpenOptions, TryLockError};
use std::io::{self, Read, Seek, Write};
use std::net::SocketAddr;
use std::os::fd::{AsFd, AsRawFd, FromRawFd, OwnedFd, RawFd};
use std::os::unix::fs::OpenOptionsExt;
use std::path::{Path, PathBuf};
use std::time::Duration;

use kvist_store::{OsFileIo, superblock::Superblock};
use tokio::io::AsyncReadExt;
use tokio::net::{TcpListener, TcpSocket};
use tokio::signal::unix::{Signal, SignalKind, signal};
use tokio::time::Instant;

/// The open files for a process that replaces this one: `pg=11,http=12,ready=13`.
const HANDOFF_VAR: &str = "KVIST_HANDOFF";
/// It writes a byte to this pipe once it is sure that it can start.
const READY: &str = "ready";
/// How long it may take until then.
const START_TIMEOUT: Duration = Duration::from_secs(60);
/// How many connections may wait in the queue of a socket. The system has a limit of its own.
const BACKLOG: u32 = 4096;
/// Said by the owner of a data directory in its lock file.
const DRAINING: &[u8] = b"draining";
/// How long the owner may take to say so after it was told to stop.
const MARK_GRACE: Duration = Duration::from_millis(500);
/// The same if whoever started this process also takes care of the owner.
const PATIENCE: Duration = Duration::from_secs(60);
const LOCK_POLL: Duration = Duration::from_millis(10);

fn invalid(message: String) -> io::Error {
    io::Error::new(io::ErrorKind::InvalidInput, message)
}

/// The sockets that this process was started with.
#[derive(Default)]
pub struct Inherited {
    sockets: Vec<(String, OwnedFd)>,
    ready: Option<File>,
    any: bool,
}

impl Inherited {
    /// Take them over, and remove the variables that describe them.
    ///
    /// # Safety
    /// Call this once, before the process has other threads.
    pub unsafe fn take() -> io::Result<Self> {
        const FDS: &str = "LISTEN_FDS";
        const PID: &str = "LISTEN_PID";
        const NAMES: &str = "LISTEN_FDNAMES";
        let [handoff, fds, pid, names] = [HANDOFF_VAR, FDS, PID, NAMES].map(|name| {
            let value = std::env::var(name).ok();
            // SAFETY: there are no other threads, as the caller promises.
            unsafe { std::env::remove_var(name) };
            value
        });
        let mut this = Self::default();
        if let Some(handoff) = handoff {
            for (name, fd) in parse_handoff(&handoff)? {
                // SAFETY: the process before this one left it open for us.
                let fd = unsafe { adopt(fd) }?;
                match name {
                    READY => this.ready = Some(fd.into()),
                    name => this.sockets.push((name.to_string(), fd)),
                }
            }
        } else if let Some(fds) = fds
            && pid.is_some_and(|pid| pid == std::process::id().to_string())
        {
            for (name, fd) in parse_listen_fds(&fds, names.as_deref())? {
                // SAFETY: whoever started this process left it open for us.
                this.sockets.push((name, unsafe { adopt(fd) }?));
            }
        }
        this.any = !this.sockets.is_empty() || this.ready.is_some();
        Ok(this)
    }

    /// Whether another process may still serve these sockets, so that this one has to wait.
    pub fn any(&self) -> bool {
        self.any
    }

    /// Whether the process before this one stays if this one can't start, see [`Self::ready`].
    pub fn can_refuse(&self) -> bool {
        self.ready.is_some()
    }

    /// For a server with a single socket: it is `name`, whatever it is called.
    pub fn name_the_only_one(&mut self, name: &str) {
        if let [(only, _)] = &mut self.sockets[..] {
            *only = name.to_string();
        }
    }

    /// The listening socket with this name.
    pub fn listener(&mut self, name: &str) -> io::Result<Option<TcpListener>> {
        let Some(at) = self.sockets.iter().position(|(n, _)| n == name) else {
            return Ok(None);
        };
        let listener = std::net::TcpListener::from(self.sockets.remove(at).1);
        let checked = (|| {
            listener.local_addr()?;
            listener.set_nonblocking(true)?;
            // Fails if this is something else, like a connection.
            // SAFETY: the descriptor is open.
            match unsafe { libc::listen(listener.as_raw_fd(), BACKLOG as libc::c_int) } {
                0 => TcpListener::from_std(listener),
                _ => Err(io::Error::last_os_error()),
            }
        })();
        checked
            .map(Some)
            .map_err(|e| invalid(format!("the inherited socket `{name}` does not work: {e}")))
    }

    /// Fails if there are sockets that nobody asked for.
    pub fn check_all_used(&self) -> io::Result<()> {
        match self.sockets.first() {
            None => Ok(()),
            Some((name, _)) => Err(invalid(format!(
                "cannot use the inherited socket `{name}`: unknown name, or not the only one"
            ))),
        }
    }

    /// Tell the process before this one that it can stop: nothing we know of keeps us from serving
    /// once it is gone.
    pub fn ready(&mut self) {
        if let Some(mut pipe) = self.ready.take() {
            let _ = pipe.write_all(b"1");
        }
    }
}

fn parse_handoff(value: &str) -> io::Result<Vec<(&str, RawFd)>> {
    (value.split(','))
        .map(|part| {
            let (name, fd) = part.split_once('=')?;
            Some((name, fd.parse().ok()?))
        })
        .collect::<Option<_>>()
        .ok_or_else(|| invalid(format!("invalid {HANDOFF_VAR}: {value}")))
}

/// Descriptors from 3 on, see `sd_listen_fds(3)`.
fn parse_listen_fds(count: &str, names: Option<&str>) -> io::Result<Vec<(String, RawFd)>> {
    let count: u8 = (count.parse()).map_err(|_| invalid(format!("invalid LISTEN_FDS: {count}")))?;
    let mut names = names.unwrap_or_default().split(':');
    Ok((3..3 + RawFd::from(count))
        .map(|fd| (names.next().unwrap_or_default().to_string(), fd))
        .collect())
}

/// # Safety
/// Nothing else in this process may own `fd`.
unsafe fn adopt(fd: RawFd) -> io::Result<OwnedFd> {
    // Programs that this one starts must not get it.
    // SAFETY: this fails if the descriptor is not open.
    if fd < 3 || unsafe { libc::fcntl(fd, libc::F_SETFD, libc::FD_CLOEXEC) } == -1 {
        return Err(invalid(format!("inherited file {fd} is not open")));
    }
    // SAFETY: it is open, and the caller promises that it is ours.
    Ok(unsafe { OwnedFd::from_raw_fd(fd) })
}

/// Fails if this version can't open the store in `dir`, which another process may have open.
pub fn check_store(dir: &Path) -> kvist_store::Result<()> {
    let path = dir.join("kvist.data");
    if path.exists() {
        Superblock::load_latest(&OsFileIo::open_read_only(path)?)?;
    }
    Ok(())
}

/// The address of a server, before and after clients can connect.
pub enum Socket {
    Bound(TcpSocket),
    Listening(TcpListener),
}

impl Socket {
    pub fn bind(addr: SocketAddr) -> io::Result<Self> {
        let socket = match addr {
            SocketAddr::V4(_) => TcpSocket::new_v4()?,
            SocketAddr::V6(_) => TcpSocket::new_v6()?,
        };
        socket.set_reuseaddr(true)?;
        socket.bind(addr)?;
        Ok(Self::Bound(socket))
    }

    pub fn local_addr(&self) -> io::Result<SocketAddr> {
        match self {
            Self::Bound(socket) => socket.local_addr(),
            Self::Listening(listener) => listener.local_addr(),
        }
    }

    /// From now on clients can connect, but wait until somebody accepts them.
    pub fn listen(self) -> io::Result<TcpListener> {
        match self {
            Self::Bound(socket) => socket.listen(BACKLOG),
            Self::Listening(listener) => Ok(listener),
        }
    }
}

/// Claims a data directory for this process.
pub struct DataDirLock(File);

impl DataDirLock {
    /// Lock the file at `path`. If the server that has it is about to end, call `waiting` and wait
    /// for that. It says so itself, or `patient` tells that somebody takes care of it soon.
    /// Otherwise this fails.
    ///
    /// The owner may close its sockets a moment later, so `waiting` is called again if an address
    /// is in use.
    pub async fn take(
        path: &Path,
        patient: bool,
        mut waiting: impl FnMut() -> io::Result<()>,
    ) -> io::Result<Self> {
        let mut file = OpenOptions::new()
            .read(true)
            .write(true)
            .create(true)
            .truncate(false)
            .mode(0o600)
            .open(path)?;
        let give_up = Instant::now() + if patient { PATIENCE } else { MARK_GRACE };
        let mut is_waiting = false;
        loop {
            match file.try_lock() {
                Ok(()) => break,
                Err(TryLockError::WouldBlock) => {}
                Err(TryLockError::Error(e)) => return Err(e),
            }
            let is_draining = is_draining(&mut file)?;
            if !is_waiting && (patient || is_draining) {
                match waiting() {
                    Ok(()) => is_waiting = true,
                    Err(e) if e.kind() == io::ErrorKind::AddrInUse => {}
                    Err(e) => return Err(e),
                }
            }
            if !is_draining && Instant::now() >= give_up {
                let dir = path.parent().unwrap_or(path).display();
                return Err(io::Error::new(
                    io::ErrorKind::AddrInUse,
                    format!("a Kvist server is already running on {dir}"),
                ));
            }
            tokio::time::sleep(LOCK_POLL).await;
        }
        file.set_len(0)?;
        Ok(Self(file))
    }

    /// Tell others that it is worth to wait.
    pub fn mark_draining(&mut self) {
        let _ = self.0.rewind().and_then(|()| self.0.write_all(DRAINING));
    }

    /// Hold it until the process is gone. Tasks and threads can use the data until then.
    pub fn keep_until_exit(self) {
        std::mem::forget(self);
    }
}

fn is_draining(file: &mut File) -> io::Result<bool> {
    file.rewind()?;
    let mut text = Vec::new();
    file.take(64).read_to_end(&mut text)?;
    Ok(text == DRAINING)
}

/// `SIGTERM` and `SIGINT`.
pub struct StopSignals {
    term: Signal,
    int: Signal,
}

impl StopSignals {
    pub fn new() -> io::Result<Self> {
        Ok(Self {
            term: signal(SignalKind::terminate())?,
            int: signal(SignalKind::interrupt())?,
        })
    }

    pub async fn recv(&mut self) {
        tokio::select! {
            _ = self.term.recv() => {}
            _ = self.int.recv() => {}
        }
    }

    /// Whoever asks a second time does not want to wait. The data survives that, like a crash.
    /// If this process was `replaced`, nobody has asked it to stop yet.
    pub fn exit_on_next(mut self, replaced: bool) {
        tokio::spawn(async move {
            if replaced {
                self.recv().await;
            }
            self.recv().await;
            eprintln!("Stopping without waiting for clients");
            // SAFETY: always sound. Unlike `exit` it can't wait for another thread.
            unsafe { libc::_exit(1) }
        });
    }
}

/// Starts a new process in place of this one on `SIGUSR2`.
pub struct Upgrades {
    usr2: Signal,
    program: PathBuf,
    refused: Option<&'static str>,
}

impl Upgrades {
    /// Call this early: until then the signal ends the process.
    pub fn new() -> io::Result<Self> {
        Ok(Self {
            usr2: signal(SignalKind::user_defined2())?,
            program: program()?,
            // The new process would end with it.
            refused: (std::process::id() == 1)
                .then_some("this is the main process of a container, replace the container"),
        })
    }

    /// Always stay, for this reason.
    pub fn refuse(&mut self, why: &'static str) {
        self.refused = Some(why);
    }

    /// Wait until this process has to stop: it was told to, or a new one took over its `sockets`
    /// after `SIGUSR2`, which returns `true`. If the new one can't start, tell `failed` why and go
    /// on.
    ///
    /// `prepare` runs before that, while this process still serves.
    pub async fn stop_requested<F: Future<Output = ()>>(
        mut self,
        stop: &mut StopSignals,
        sockets: Vec<(&'static str, OwnedFd)>,
        prepare: impl Fn() -> F,
        failed: impl Fn(String),
    ) -> bool {
        loop {
            tokio::select! {
                () = stop.recv() => return false,
                _ = self.usr2.recv() => {}
            }
            let started = async {
                if let Some(why) = self.refused {
                    return Err(why.to_string());
                }
                prepare().await;
                start(&self.program, &sockets).await
            };
            tokio::select! {
                // It also ends the new process, which nobody asked for any longer.
                () = stop.recv() => return false,
                started = started => match started {
                    Ok(()) => return true,
                    Err(e) => failed(format!("cannot start the new process, so this one stays: {e}")),
                },
            }
        }
    }
}

/// Another descriptor of the socket, for [`Upgrades::stop_requested`].
pub fn share(listener: &TcpListener) -> io::Result<OwnedFd> {
    listener.as_fd().try_clone_to_owned()
}

/// The path of this program. Has to be read before an upgrade replaces the file: on Linux the
/// answer of the system is of no use afterwards.
fn program() -> io::Result<PathBuf> {
    let program = std::env::current_exe()?;
    // Prefer the path it was started with. It may be a link, which then leads to the new version.
    let Some(name) = std::env::args_os().next().map(PathBuf::from) else {
        return Ok(program);
    };
    let found = match name.components().count() {
        1 => (std::env::var_os("PATH")
            .iter()
            .flat_map(std::env::split_paths))
        .map(|dir| dir.join(&name))
        .find(|path| path.is_file()),
        _ => Some(name),
    };
    let same = |path: &PathBuf| Some(path.canonicalize().ok()? == program.canonicalize().ok()?);
    match found.filter(|path| same(path) == Some(true)) {
        Some(path) => std::path::absolute(path),
        None => Ok(program),
    }
}

/// Start the program with the arguments of this process, and wait until it is ready.
async fn start(program: &Path, sockets: &[(&str, OwnedFd)]) -> Result<(), String> {
    let (ours, theirs) = io::pipe().map_err(|e| e.to_string())?;
    let theirs = OwnedFd::from(theirs);
    let mut ready =
        tokio::net::unix::pipe::Receiver::from_owned_fd(ours.into()).map_err(|e| e.to_string())?;
    let mut vars = String::new();
    let mut fds = Vec::new();
    for (name, fd) in sockets
        .iter()
        .map(|(n, fd)| (*n, fd))
        .chain([(READY, &theirs)])
    {
        let comma = if vars.is_empty() { "" } else { "," };
        let _ = write!(vars, "{comma}{name}={}", fd.as_raw_fd());
        fds.push(fd.as_raw_fd());
    }
    let mut command = tokio::process::Command::new(program);
    command
        .args(std::env::args_os().skip(1))
        .env(HANDOFF_VAR, vars)
        .kill_on_drop(true);
    // SAFETY: `fcntl` may be called between `fork` and `exec`, and nothing here allocates.
    unsafe {
        command.pre_exec(move || {
            for &fd in &fds {
                // Only in the new process, so that no other one gets the sockets by accident.
                if libc::fcntl(fd, libc::F_SETFD, 0) == -1 {
                    return Err(io::Error::last_os_error());
                }
            }
            Ok(())
        });
    }
    let child = (command.spawn()).map_err(|e| format!("{}: {e}", program.display()))?;
    // Only the new process has it now, so the pipe ends with it.
    drop(theirs);
    match tokio::time::timeout(START_TIMEOUT, ready.read_u8()).await {
        Ok(Ok(_)) => {
            // It lives on without us.
            std::mem::forget(child);
            Ok(())
        }
        Ok(Err(_)) => Err("it ended, see its output".into()),
        Err(_) => Err(format!("not ready after {} s", START_TIMEOUT.as_secs())),
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn reads_the_descriptions_of_inherited_sockets() {
        assert_eq!(
            parse_handoff("pg=11,ready=12").unwrap(),
            [("pg", 11), ("ready", 12)]
        );
        for bad in ["", "pg", "pg=", "pg=x", "pg=1,"] {
            assert!(parse_handoff(bad).is_err(), "{bad}");
        }
        let named = |name: &str, fd| (name.to_string(), fd);
        assert_eq!(
            parse_listen_fds("2", Some("http:pg")).unwrap(),
            [named("http", 3), named("pg", 4)]
        );
        assert_eq!(parse_listen_fds("1", None).unwrap(), [named("", 3)]);
        assert!(parse_listen_fds("-1", None).is_err());
    }

    #[tokio::test]
    async fn only_a_listening_socket_is_accepted() {
        let listener = std::net::TcpListener::bind("127.0.0.1:0").unwrap();
        let addr = listener.local_addr().unwrap();
        let client = std::net::TcpStream::connect(addr).unwrap();
        let mut inherited = Inherited {
            sockets: vec![("x".into(), listener.into()), ("c".into(), client.into())],
            ..Inherited::default()
        };
        assert!(inherited.listener("pg").unwrap().is_none());
        assert!(inherited.check_all_used().is_err());
        let listener = inherited.listener("x").unwrap().unwrap();
        assert_eq!(listener.local_addr().unwrap(), addr);
        assert!(inherited.listener("c").is_err());
        inherited.check_all_used().unwrap();
    }

    #[test]
    fn a_store_of_another_version_is_noticed_while_it_is_open() {
        let dir = tempfile::tempdir().unwrap();
        check_store(dir.path()).unwrap();
        let store = kvist_store::KvistStore::open(dir.path(), Default::default()).unwrap();
        store.checkpoint().unwrap();
        check_store(dir.path()).unwrap();

        let data = OsFileIo::open(dir.path().join("kvist.data")).unwrap();
        let mut newer = Superblock::load_latest(&data).unwrap().unwrap();
        newer.version += 1;
        newer.write_to(&data).unwrap();
        let refused = check_store(dir.path()).unwrap_err().to_string();
        assert!(refused.contains("unsupported version"), "{refused}");
    }

    #[tokio::test(start_paused = true)]
    async fn waits_for_an_owner_that_was_not_told_to_stop_only_for_a_while() {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("lock");
        let mut owner = DataDirLock::take(&path, false, || Ok(())).await.unwrap();
        // It still has the address for a moment.
        let mut calls = 0;
        let waiting = || {
            calls += 1;
            match calls {
                1..=5 => Err(io::ErrorKind::AddrInUse.into()),
                _ => Ok(()),
            }
        };
        let started = Instant::now();
        assert!(DataDirLock::take(&path, true, waiting).await.is_err());
        assert_eq!(calls, 6);
        assert!(started.elapsed() >= PATIENCE);

        // A drain has a limit of its own.
        owner.mark_draining();
        let next = DataDirLock::take(&path, true, || Ok(()));
        assert!(tokio::time::timeout(PATIENCE * 2, next).await.is_err());
    }

    #[tokio::test]
    async fn waits_for_a_data_directory_only_if_that_makes_sense() {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("lock");
        let never = || -> io::Result<()> { panic!("must not wait") };
        let mut owner = DataDirLock::take(&path, false, never).await.unwrap();
        let refused = DataDirLock::take(&path, false, never).await.err().unwrap();
        assert_eq!(refused.kind(), io::ErrorKind::AddrInUse);

        owner.mark_draining();
        let (waits, waiting) = tokio::sync::oneshot::channel();
        let next = tokio::spawn(async move {
            let mut waits = Some(waits);
            let waiting = || {
                waits.take().unwrap().send(()).unwrap();
                Ok(())
            };
            DataDirLock::take(&path, false, waiting)
                .await
                .map(|lock| (lock, path))
        });
        waiting.await.unwrap();
        drop(owner);
        let (_lock, path) = next.await.unwrap().unwrap();
        // The mark was of the owner before.
        assert!(DataDirLock::take(&path, false, never).await.is_err());
    }
}
