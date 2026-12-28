//! Runs the server until it is told to stop, or until a new process takes over.
//!
//! Like `App::run` of northstack, but that one binds its own listener and stops on the first
//! signal, so another process could not take its place.

use std::net::SocketAddr;
use std::os::unix::fs::DirBuilderExt;
use std::path::{Path, PathBuf};
use std::sync::{Arc, Mutex};
use std::time::Duration;

use anyhow::Context;
use axum::serve::Listener;
use clap::Parser;
use kvist_db::KvistDbManager;
use kvist_db::handoff::{DataDirLock, Inherited, Socket, StopSignals, Upgrades, share};
use kvist_proxy::{BranchRouteTable, ProxyConfig, ProxyServer};
use northstack::jobs::run_workers;
use northstack::{App, Realtime, WorkerConfig};
use sqlx::migrate::Migrator;
use sqlx::sqlite::{SqliteConnectOptions, SqlitePoolOptions};
use tokio::net::{TcpListener, TcpStream};
use tokio::task::JoinSet;
use tokio::time::{Instant, timeout_at};
use tokio_util::sync::CancellationToken;

use crate::commit_feed::{self, CommitFeed};
use crate::controller::ControlPlaneLifecycleController;
use crate::ops::reconcile_on_startup;
use crate::security::{redact_old_audit_logs, seed_admin_from_env};
use crate::{AppState, KvistRuntimeConfig, MIGRATOR, build_with_options, lifecycle};

/// How long the parts of the server may take to end after the drain timeout.
const GOODBYE: Duration = Duration::from_secs(3);

/// What this process does.
#[derive(Clone, Copy, PartialEq, Eq)]
pub enum Mode {
    All,
    /// Without workers and cron.
    Serve,
    /// Without HTTP.
    Worker,
}

impl Mode {
    /// `None` if the arguments are for another command, which `App::run` knows.
    pub fn from_args(mut args: impl Iterator<Item = String>) -> Option<Self> {
        let mode = match args.next().as_deref() {
            None | Some("all") => Self::All,
            Some("serve") => Self::Serve,
            Some("worker") => Self::Worker,
            _ => return None,
        };
        args.next().is_none().then_some(mode)
    }
}

/// The listening sockets of the server. Either was inherited, or has yet to be bound.
struct Sockets {
    http: Option<(SocketAddr, Option<Socket>)>,
    pg: (SocketAddr, Option<Socket>),
}

impl Sockets {
    /// Bind what was not inherited, and let clients connect if `listen`.
    fn bind(&mut self, listen: bool) -> std::io::Result<()> {
        for (addr, socket) in self.http.iter_mut().chain([&mut self.pg]) {
            let bound = match socket.take() {
                Some(bound) => bound,
                None => Socket::bind(*addr).map_err(|e| cannot_listen(*addr, &e))?,
            };
            *socket = Some(match listen {
                true => Socket::Listening(bound.listen().map_err(|e| cannot_listen(*addr, &e))?),
                false => bound,
            });
        }
        Ok(())
    }
}

fn cannot_listen(addr: SocketAddr, e: &std::io::Error) -> std::io::Error {
    std::io::Error::new(e.kind(), format!("cannot listen on {addr}: {e}"))
}

pub async fn run(
    cfg: KvistRuntimeConfig,
    mode: Mode,
    mut inherited: Inherited,
) -> anyhow::Result<()> {
    northstack::telemetry::init();
    let mut upgrades = Upgrades::new()?;

    // If one of these fails, the server that this one replaces stays.
    let app_cfg = northstack::Config::try_parse_from(["app"]).context("invalid configuration")?;
    let http_ip =
        (app_cfg.host.parse()).with_context(|| format!("invalid HOST {:?}", app_cfg.host))?;
    let pg_addr = cfg.proxy_bind_addr().map_err(|err| {
        anyhow::anyhow!(
            "invalid proxy bind address '{}:{}' ({err}). KVIST_PROXY_HOST must be a bind IP (e.g. 127.0.0.1 or 0.0.0.0); use KVIST_PROXY_PUBLIC_HOST for a DNS hostname",
            cfg.proxy_host,
            cfg.proxy_port
        )
    })?;
    let mut sockets = Sockets {
        http: match mode {
            Mode::Worker => None,
            _ => Some((
                SocketAddr::new(http_ip, app_cfg.port),
                inherited.listener("http")?.map(Socket::Listening),
            )),
        },
        pg: (pg_addr, inherited.listener("pg")?.map(Socket::Listening)),
    };
    inherited.check_all_used()?;
    if let Some(tls) = cfg.proxy_tls_config() {
        tls.load_acceptor()?;
    }
    let data_dir = std::env::var("KVIST_DATA_DIR").unwrap_or_else(|_| "data/kvist".into());
    let data_dir = PathBuf::from(data_dir);
    std::fs::create_dir_all(&data_dir)
        .with_context(|| format!("cannot create {}", data_dir.display()))?;
    if inherited.can_refuse() {
        KvistDbManager::check_stores(&data_dir)?;
        if app_cfg.migrate_on_start {
            rehearse_migrations(&app_cfg.database_url, &data_dir, &MIGRATOR).await?;
        }
    }
    inherited.ready();

    // Also covers the control-plane database: its migrations must not run while the server before
    // this one still uses it.
    let lock_file = data_dir.join("server.lock");
    let lock = DataDirLock::take(&lock_file, inherited.any(), || {
        // Clients don't have to know that there are two servers.
        sockets.bind(true)?;
        tracing::info!("waiting for the server before this one to finish");
        Ok(())
    });
    let mut lock = match lock.await {
        Ok(lock) => Some(lock),
        Err(e) if e.kind() == std::io::ErrorKind::Unsupported => {
            tracing::warn!(
                "{} has no file locks: run only one server",
                data_dir.display()
            );
            upgrades.refuse("the filesystem has no locks, so both could write at once");
            None
        }
        Err(e) => return Err(e.into()),
    };
    sockets.bind(false)?;

    let pool = northstack::db::connect(&app_cfg.database_url, app_cfg.db_max_connections).await?;
    if app_cfg.migrate_on_start {
        northstack::migrate(&pool, &MIGRATOR).await?;
    }
    // Optional headless initial admin bootstrap from KVIST_ADMIN_EMAIL + KVIST_ADMIN_PASSWORD
    seed_admin_from_env(&pool).await?;
    redact_old_audit_logs(&pool).await?;

    let realtime = if cfg.auth_required {
        Realtime::new()
    } else {
        Realtime::new().allow_anonymous()
    };
    let app = build_with_options(realtime.clone(), cfg.allow_signup);
    let stop = CancellationToken::new();

    tracing::info!("starting Kvist with native KvistDB Rust CoW engine");
    // One task publishes commits for as long as the server runs.
    let commits = Arc::new(CommitFeed::default());
    tokio::spawn({
        let (commits, rt, stop) = (Arc::clone(&commits), realtime.clone(), stop.clone());
        async move {
            stop.run_until_cancelled(commits.run(|batch| rt.publish(commit_feed::EVENT, &batch)))
                .await;
        }
    });
    let kdb = Arc::new(
        KvistDbManager::new(&data_dir)?
            .with_auth_enabled(!cfg.db_auth_disabled)
            .with_slow_query_threshold(cfg.slow_query_threshold())
            .with_max_branch_bytes(cfg.max_branch_bytes)
            .with_standard_branch_limits(cfg.standard_branch_limits())
            .with_memory_budget(cfg.global_memory_budget())
            .with_query_admission(Arc::new(kvist_db::QueryAdmission::new(
                cfg.query_admission_config(),
            )))
            .with_commit_hook(move |project_id, branch, cid| {
                commits.record(project_id, branch, cid.0);
            }),
    );
    let routes = Arc::new(BranchRouteTable::new());
    let state = AppState::new(
        pool.clone(),
        Arc::clone(&kdb),
        Arc::clone(&routes),
        realtime.clone(),
        cfg.clone(),
    );
    // Reconcile persisted branches and bootstrap initial project if empty.
    reconcile_on_startup(&state).await?;

    let mut signals = StopSignals::new()?;
    let mut shared = Vec::new();
    let mut listen = |name, (addr, socket): (SocketAddr, Option<Socket>)| {
        let socket = socket.context("the socket was not bound")?;
        let listener = socket.listen().map_err(|e| cannot_listen(addr, &e))?;
        shared.push((name, share(&listener)?));
        anyhow::Ok(listener)
    };
    let mut tasks = JoinSet::new();
    let pg = listen("pg", sockets.pg)?;
    if let Some(http) = sockets.http {
        let http = listen("http", http)?;
        let router = app.router_with_shutdown(
            state.clone(),
            pool.clone(),
            Duration::from_secs(app_cfg.request_timeout_secs),
            stop.clone(),
        );
        tasks.spawn(serve_http(http, router, stop.clone()));
    }
    // The embedded single-port PostgreSQL-wire proxy.
    let proxy = ProxyServer::new(
        proxy_config(&cfg, pg.local_addr()?),
        routes,
        Arc::new(ControlPlaneLifecycleController {
            db: pool.clone(),
            kvistdb: Arc::clone(&kdb),
            realtime,
        }),
    );
    let stop_proxy = stop.clone();
    tasks.spawn(async move {
        if let Err(err) = proxy.serve_listener(pg, stop_proxy).await {
            tracing::error!(error = %err, "kvist wire proxy exited with error");
        }
    });
    if mode != Mode::Serve {
        spawn_workers(
            &mut tasks,
            &app,
            &state,
            app_cfg.worker_concurrency,
            &cfg,
            &stop,
        );
    }

    let checkpoint = || async {
        let kdb = Arc::clone(&kdb);
        let _ = tokio::task::spawn_blocking(move || kdb.checkpoint_all()).await;
    };
    // A checkpoint while this server still answers makes the one at the end short.
    let failed = |message| tracing::error!("{message}");
    let replaced = (upgrades.stop_requested(&mut signals, shared, checkpoint, failed)).await;
    tracing::info!("stopping");
    signals.exit_on_next(replaced);
    if let Some(lock) = &mut lock {
        lock.mark_draining();
    }

    // Everything stops at once: no new requests, transactions finish, and a long restore or backup
    // gives up. Nothing of that is visible yet, and the next start cleans up.
    let time_up = Instant::now() + cfg.drain_timeout;
    stop.cancel();
    kdb.stop_long_work();
    let ended = async { while tasks.join_next().await.is_some() {} };
    if timeout_at(time_up + GOODBYE, ended).await.is_err() {
        tracing::warn!("stopping before all requests and jobs were done");
        tasks.shutdown().await;
    }
    lifecycle::wait_for_work(time_up.saturating_duration_since(Instant::now())).await;
    kdb.shutdown_all().await;
    // A connection that is still in use would hold it up.
    let _ = tokio::time::timeout(GOODBYE, pool.close()).await;
    tracing::info!("shut down cleanly");
    if let Some(lock) = lock {
        lock.keep_until_exit();
    }
    Ok(())
}

/// Fails if the control-plane database can't be migrated. Tries it with a copy, because the server
/// before this one still uses the real one.
async fn rehearse_migrations(
    url: &str,
    data_dir: &Path,
    migrator: &Migrator,
) -> anyhow::Result<()> {
    let dir = data_dir.join("upgrade-check");
    let clean_up = || match std::fs::remove_dir_all(&dir) {
        Err(e) if e.kind() != std::io::ErrorKind::NotFound => Err(e),
        _ => Ok(()),
    };
    // Of a check that was killed.
    clean_up()?;
    std::fs::DirBuilder::new().mode(0o700).create(&dir)?;
    let check = async {
        let copy = dir.join("app.db");
        let original = northstack::db::connect(url, 1).await?;
        sqlx::query("VACUUM INTO ?")
            .bind(copy.to_string_lossy())
            .execute(&original)
            .await?;
        original.close().await;
        let options = SqliteConnectOptions::new()
            .filename(&copy)
            .foreign_keys(true);
        let copy = SqlitePoolOptions::new()
            .max_connections(1)
            .connect_with(options)
            .await?;
        let migrated = northstack::migrate(&copy, migrator).await;
        copy.close().await;
        migrated
    };
    let checked = check.await.context("cannot migrate the database");
    clean_up()?;
    checked
}

fn proxy_config(cfg: &KvistRuntimeConfig, bind_addr: SocketAddr) -> ProxyConfig {
    ProxyConfig {
        bind_addr,
        // KvistDB branches are 64-bit DAG pointers (0 KB idle RAM), so idle auto-freeze is unnecessary.
        freeze_after: None,
        stop_after: (cfg.idle_timeout_secs > 0).then(|| Duration::from_secs(cfg.idle_timeout_secs)),
        idle_check_interval: Duration::from_secs(5),
        tls: cfg.proxy_tls_config(),
        tls_reload_interval: Duration::from_secs(cfg.proxy_tls_reload_secs),
        max_connections: cfg.proxy_max_connections,
        max_connections_per_branch: cfg.proxy_max_connections_per_branch,
        drain_timeout: cfg.drain_timeout,
        require_branch_auth: !cfg.db_auth_disabled,
    }
}

async fn serve_http(listener: TcpListener, router: axum::Router, stop: CancellationToken) {
    if let Ok(addr) = listener.local_addr() {
        tracing::info!(%addr, "http listening");
    }
    let newest = Arc::new(Mutex::new(None));
    let listener = HttpListener {
        listener: Some(listener),
        stop: stop.clone(),
        newest: Arc::clone(&newest),
    };
    let served = axum::serve(listener, router).with_graceful_shutdown(async move {
        stop.cancelled().await;
        // It hangs up on clients that have not sent their request yet, so give a new one a moment.
        let newest = *newest.lock().unwrap();
        if let Some(newest) = newest {
            tokio::time::sleep_until(newest + FIRST_REQUEST).await;
        }
    });
    if let Err(err) = served.await {
        tracing::error!(error = %err, "http server error");
    }
}

/// How long a client that has just connected may take to send its request when the server stops.
const FIRST_REQUEST: Duration = Duration::from_secs(1);

/// Closes the socket as soon as the server stops. The rest of the clients is for the next one.
struct HttpListener {
    listener: Option<TcpListener>,
    stop: CancellationToken,
    /// When the latest client connected.
    newest: Arc<Mutex<Option<Instant>>>,
}

impl Listener for HttpListener {
    type Io = TcpStream;
    type Addr = SocketAddr;

    async fn accept(&mut self) -> (TcpStream, SocketAddr) {
        if let Some(listener) = &mut self.listener {
            tokio::select! {
                biased;
                () = self.stop.cancelled() => self.listener = None,
                client = Listener::accept(listener) => {
                    *self.newest.lock().unwrap() = Some(Instant::now());
                    return client;
                }
            }
        }
        std::future::pending().await
    }

    fn local_addr(&self) -> std::io::Result<SocketAddr> {
        match &self.listener {
            Some(listener) => listener.local_addr(),
            None => Err(std::io::ErrorKind::NotConnected.into()),
        }
    }
}

fn spawn_workers(
    tasks: &mut JoinSet<()>,
    app: &App<AppState>,
    state: &AppState,
    concurrency: usize,
    cfg: &KvistRuntimeConfig,
    stop: &CancellationToken,
) {
    let config = WorkerConfig {
        concurrency,
        shutdown_grace: cfg.drain_timeout,
        ..WorkerConfig::default()
    };
    let jobs = Arc::new(app.jobs_ref().clone());
    tasks.spawn(run_workers(
        state.db.clone(),
        jobs,
        state.clone(),
        config,
        stop.clone(),
    ));
    let cron = app.cron_ref().clone();
    tasks.spawn(cron.run(state.db.clone(), stop.clone()));
}

#[cfg(test)]
mod tests {
    use sqlx::migrate::{Migration, MigrationType};

    use super::*;

    /// Unlike those of northstack, which are in the same table.
    const FIRST: i64 = 99_990_101_000_000;

    #[tokio::test]
    async fn a_migration_that_would_fail_is_noticed_without_a_trace() {
        let dir = tempfile::tempdir().unwrap();
        let url = format!("sqlite:{}", dir.path().join("app.db").display());
        let pool = northstack::db::connect(&url, 1).await.unwrap();
        let step = |version, sql: &'static str| {
            let sql = sqlx::SqlStr::from_static(sql);
            Migration::new(version, "x".into(), MigrationType::Simple, sql, false)
        };
        let first = step(
            FIRST,
            "CREATE TABLE t (a INT); INSERT INTO t VALUES (1), (1)",
        );
        let old = Migrator::with_migrations(vec![first.clone()]);
        northstack::migrate(&pool, &old).await.unwrap();

        let bad = step(FIRST + 1, "CREATE UNIQUE INDEX i ON t (a)");
        for (next, works) in [
            (step(FIRST + 1, "CREATE INDEX i ON t (a)"), true),
            (bad, false),
        ] {
            let new = Migrator::with_migrations(vec![first.clone(), next]);
            let checked = rehearse_migrations(&url, dir.path(), &new).await;
            assert_eq!(checked.is_ok(), works, "{checked:?}");
            assert!(!dir.path().join("upgrade-check").exists());
        }
        let applied = "SELECT max(version) FROM _sqlx_migrations";
        let version: i64 = sqlx::query_scalar(applied).fetch_one(&pool).await.unwrap();
        assert_eq!(version, FIRST);
    }
}
