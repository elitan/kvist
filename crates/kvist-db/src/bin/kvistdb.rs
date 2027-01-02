//! Standalone single-binary KvistDB PostgreSQL-compatible server, plus its branch commands.

use std::error::Error;
use std::ffi::OsStr;
use std::io::{BufReader, IsTerminal};
use std::net::{IpAddr, Ipv4Addr, Ipv6Addr, SocketAddr};
use std::process::ExitCode;
use std::sync::Arc;
use std::time::{Duration, Instant};

use kvist_db::admin::{
    AdminServer, BranchPasswords, HaHttpServer, MAX_POST_CLONE_SQL_BYTES,
    classify_branch_write_tiers, is_internal_mask_branch, load_mask_sql_file, prepare_data_dir,
};
use kvist_db::cli::mcp::McpServer;
use kvist_db::cli::{
    Command, HaServeOptions, ServeOptions, USAGE, parse_args, run_branch, run_ha, run_import,
    run_verify,
};
use kvist_db::handoff::{
    DataDirLock, Inherited, Socket, StopSignals, Upgrades, check_store, share,
};
use kvist_db::{
    AutoAnalyzeConfig, AutoAnalyzer, GlobalMemoryBudget, HaCoordinator, HaCoordinatorConfig,
    HaRole, KvistDb, NodeEndpoint, QueryAdmission, SessionLimits,
};
use kvist_store::{HistoryPolicy, KvistStore, StoreConfig, TieredRetention, WriteTier};
use kvist_wire::{
    AuthMode, DEFAULT_MAX_CONNECTIONS, PgWireServer, StoreResolver, load_tls_acceptor,
    server_runtime,
};
use tokio::sync::watch;

const VACUUM_INTERVAL: Duration = Duration::from_secs(300);
const VACUUM_CHECK_INTERVAL: Duration = Duration::from_secs(30);
const EARLY_VACUUM_COMMIT_DELTA: usize = 10_000;
/// How long work that nobody waits for, like a vacuum, can hold up the exit.
const EXIT_GRACE: Duration = Duration::from_secs(1);

#[global_allocator]
static ALLOCATOR: kvist_db::allocator::Allocator = kvist_db::allocator::Allocator;

fn main() -> ExitCode {
    // Scripts that asked for JSON get errors in it as well.
    let json = std::env::args_os()
        .take_while(|a| a != OsStr::new("--"))
        .any(|a| a == OsStr::new("--json"));
    let fail = |message: String| {
        if json {
            eprintln!("{}", serde_json::json!({ "error": message }));
        } else {
            eprintln!("Error: {message}");
        }
        ExitCode::FAILURE
    };
    let command = match parse_args(std::env::args_os().skip(1), |name| std::env::var_os(name)) {
        Ok(command) => command,
        Err(e) if json => {
            let _ = fail(e);
            return ExitCode::from(2);
        }
        Err(e) => {
            eprintln!("{e}\n\n{USAGE}");
            return ExitCode::from(2);
        }
    };
    let result = match command {
        Command::Help => {
            println!("{USAGE}");
            Ok(0)
        }
        Command::Version => {
            println!("kvistdb {}", env!("CARGO_PKG_VERSION"));
            Ok(0)
        }
        Command::Branch {
            target,
            json,
            action,
        } => {
            let mut out = std::io::stdout();
            run_branch(&target, json, &action, out.is_terminal(), &mut out)
        }
        Command::Import {
            target,
            json,
            options,
        } => run_import(&target, json, &options, &mut std::io::stdout()),
        Command::Mcp(target) => target.open().and_then(|backend| {
            McpServer::new(backend)
                .serve(BufReader::new(std::io::stdin()), std::io::stdout())
                .map(|()| 0)
                .map_err(|e| e.to_string())
        }),
        Command::Verify { data_dir, json } => run_verify(&data_dir, json, &mut std::io::stdout()),
        Command::Ha(cmd) => run_ha(&cmd, &mut std::io::stdout()),
        // SAFETY: nothing has started a thread yet.
        Command::Serve(opts) => unsafe { Inherited::take() }
            .and_then(|inherited| {
                kvist_db::allocator::return_memory_when_idle();
                Ok((inherited, server_runtime(DEFAULT_MAX_CONNECTIONS)?))
            })
            .map_err(Into::into)
            .and_then(|(inherited, runtime)| {
                let served = runtime.block_on(serve(opts, inherited));
                runtime.shutdown_timeout(EXIT_GRACE);
                served
            })
            .map(|()| 0)
            .map_err(|e| e.to_string()),
    };
    match result {
        Ok(code) => ExitCode::from(code),
        Err(e) => fail(e),
    }
}

async fn serve(opts: ServeOptions, mut inherited: Inherited) -> Result<(), Box<dyn Error>> {
    let standard_limits = opts.standard_branch_limits();
    let admission = opts.query_admission();
    let memory_budget = opts.global_memory_budget();
    let data_dir = opts.data_dir;
    let listen = opts.listen;
    let cannot_listen = |e: std::io::Error| format!("cannot listen on {listen}: {e}");
    let upgrades = Upgrades::new()?;

    // If one of these fails, the server that this one replaces stays.
    inherited.name_the_only_one("pg");
    let mut socket = inherited.listener("pg")?.map(Socket::Listening);
    inherited.check_all_used()?;
    let tls = match &opts.tls {
        Some((cert, key)) => Some(load_tls_acceptor(cert, key)?),
        None => None,
    };
    if opts.ha.is_some() && opts.post_clone_sql_file.is_some() {
        return Err(
            "--post-clone-sql-file (or KVIST_POST_CLONE_SQL_FILE) is not supported with HA mode"
                .into(),
        );
    }
    let post_clone_sql = match &opts.post_clone_sql_file {
        Some(path) => Some(load_mask_sql_file(path, MAX_POST_CLONE_SQL_BYTES)?),
        None => None,
    };
    let lock_file = prepare_data_dir(&data_dir)?;
    check_store(&data_dir)?;
    inherited.ready();

    let mut lock = DataDirLock::take(&lock_file, inherited.any(), || {
        // Clients don't have to know that there are two servers.
        if socket.is_none() {
            let listener = Socket::bind(listen).and_then(Socket::listen);
            socket =
                Some(Socket::Listening(listener.map_err(|e| {
                    std::io::Error::new(e.kind(), cannot_listen(e))
                })?));
        }
        println!("Waiting for the server before this one to finish");
        Ok(())
    })
    .await?;
    // Otherwise clients can connect only after `listen` below, when branches can be managed too.
    let socket = match socket {
        Some(socket) => socket,
        None => Socket::bind(listen).map_err(cannot_listen)?,
    };
    let bound = socket.local_addr()?;

    let history_policy = match opts.retention {
        Some(retention) => HistoryPolicy::Tiered(TieredRetention::for_window(retention)),
        None => HistoryPolicy::KeepAll,
    };
    let config = StoreConfig {
        history_retention: opts.retention,
        history_policy: Some(history_policy),
        max_branch_bytes: opts.max_branch_bytes,
        ..StoreConfig::default()
    };

    if let Some(ha_opts) = opts.ha {
        return serve_ha(
            data_dir,
            socket,
            bound,
            config,
            tls,
            opts.no_password,
            opts.retention,
            opts.drain_timeout,
            opts.http_listen,
            opts.admin_token,
            standard_limits,
            admission,
            memory_budget,
            *ha_opts,
            upgrades,
            lock,
        )
        .await;
    }

    let db = KvistDb::open_with_config(&data_dir, config)?;
    classify_branch_write_tiers(db.store());
    let mut server = PgWireServer::new(db.store().clone())
        .with_per_branch_limits(standard_limits)
        .with_admission(Arc::clone(&admission))
        .with_memory_budget(Arc::clone(&memory_budget));
    if let Some(tls) = tls {
        server = server.with_tls(tls);
    }
    let passwords = if opts.no_password {
        None
    } else {
        let p = BranchPasswords::load_or_create(&data_dir, db.store().clone())?;
        let lookup = p.clone();
        server = server.with_auth(AuthMode::PerBranch(std::sync::Arc::new(move |branch| {
            lookup.password_for(branch)
        })));
        Some(p)
    };

    let admin = AdminServer::bind(&data_dir, db.store().clone(), passwords, bound)
        .map_err(|e| {
            format!(
                "cannot open the branch socket in {}: {e}",
                data_dir.display()
            )
        })?
        .with_post_clone_sql(post_clone_sql);
    let (http_stop_tx, http_task) = match opts.http_listen {
        Some(addr) => {
            let http = HaHttpServer::bind(addr, None, opts.admin_token)
                .await
                .map_err(|e| format!("cannot listen on HTTP {addr}: {e}"))?
                .with_store(db.store().clone())
                .with_admission(Arc::clone(&admission))
                .with_memory_budget(Arc::clone(&memory_budget));
            let http_bound = http.local_addr()?;
            println!("HTTP health endpoint listening on http://{http_bound}/healthz");
            let (tx, rx) = watch::channel(false);
            let task = tokio::spawn(http.serve(rx));
            (Some(tx), Some(task))
        }
        None => (None, None),
    };
    let mut signals = StopSignals::new()?;
    let admin_task = tokio::spawn(admin.serve());
    let listener = socket.listen().map_err(cannot_listen)?;
    let sockets = vec![("pg", share(&listener)?)];

    println!(
        "Kvist is listening on {bound} (data: {})",
        data_dir.display()
    );
    println!("Get the connection string with: kvistdb branch url main");
    match opts.retention {
        Some(d) => println!(
            "Keeping {} hours of history (--retention-hours)",
            d.as_secs() / 3600
        ),
        None => println!("Keeping all history; the data directory will keep growing"),
    }
    if let Some(path) = &opts.post_clone_sql_file {
        println!(
            "Post-clone data masking enabled (--post-clone-sql-file: {})",
            path.display()
        );
    }
    if opts.no_password && !bound.ip().is_loopback() {
        eprintln!("Warning: --no-password lets anyone on the network open every branch");
    }

    let auto_analyzer = AutoAnalyzer::spawn(db.store().clone(), AutoAnalyzeConfig::from_env());

    let db_vacuum = db.clone();
    tokio::spawn(async move {
        let mut last_vacuum = Instant::now();
        let mut last_commits = db_vacuum.store().total_commit_count();
        loop {
            tokio::time::sleep(VACUUM_CHECK_INTERVAL).await;
            let current_commits = db_vacuum.store().total_commit_count();
            if last_vacuum.elapsed() < VACUUM_INTERVAL
                && current_commits.saturating_sub(last_commits) < EARLY_VACUUM_COMMIT_DELTA
            {
                continue;
            }
            let db = db_vacuum.clone();
            match tokio::task::spawn_blocking(move || db.vacuum()).await {
                Ok(Ok(r)) => {
                    last_vacuum = Instant::now();
                    last_commits = db_vacuum.store().total_commit_count();
                    tracing::debug!(?r, "vacuumed");
                }
                Ok(Err(e)) => eprintln!("kvistdb: vacuum failed: {e}"),
                Err(e) => eprintln!("kvistdb: vacuum failed: {e}"),
            }
        }
    });

    let drain = server.drain();
    let (_never, mut shutdown) = watch::channel(false);
    let checkpoint = || async {
        let db = db.clone();
        let _ = tokio::task::spawn_blocking(move || db.checkpoint()).await;
    };
    let stop = async {
        // A checkpoint while this server still answers makes the one at the end short.
        let failed = |message| eprintln!("kvistdb: {message}");
        let replaced = (upgrades.stop_requested(&mut signals, sockets, checkpoint, failed)).await;
        println!("\nShutting down Kvist...");
        signals.exit_on_next(replaced);
        lock.mark_draining();
        drain.finish(opts.drain_timeout).await;
    };
    let (served, ()) = tokio::join!(server.serve_listener(listener, &mut shutdown), stop);
    served?;
    auto_analyzer.stop().await;
    if let Some(tx) = http_stop_tx {
        let _ = tx.send(true);
    }
    if let Some(task) = http_task {
        let _ = task.await;
    }
    checkpoint().await;
    // Dropping the task removes the socket file.
    admin_task.abort();
    let _ = admin_task.await;
    lock.keep_until_exit();
    Ok(())
}

struct HaStoreResolver {
    coord: Arc<HaCoordinator>,
    default_branch: String,
}

impl StoreResolver for HaStoreResolver {
    fn resolve(
        &self,
        _database: &str,
        _user: &str,
        route_token: Option<&str>,
    ) -> Result<(KvistStore, String), String> {
        let st = self.coord.status();
        if !matches!(st.role, HaRole::Primary | HaRole::Standby) {
            return Err(format!(
                "HA node '{}' is currently {:?} and not accepting client connections",
                st.node_id, st.role
            ));
        }
        let store = self.coord.store().ok_or_else(|| {
            format!(
                "HA node '{}' is currently {:?} and has no active store",
                st.node_id, st.role
            )
        })?;
        let branch = route_token
            .filter(|s| !s.is_empty())
            .unwrap_or(&self.default_branch)
            .to_string();
        if is_internal_mask_branch(&branch) {
            return Err(format!("branch \"{branch}\" not found"));
        }
        store
            .branch_head(&branch)
            .map_err(|e| format!("branch \"{branch}\" not found: {e}"))?;
        if branch != "main" {
            let _ = store.set_branch_write_tier(&branch, WriteTier::Standard);
        }
        Ok((store, branch))
    }
}

fn concrete_advertise_addr(addr: SocketAddr) -> String {
    if !addr.ip().is_unspecified() {
        return addr.to_string();
    }
    let ip: IpAddr = match addr.ip() {
        IpAddr::V4(_) => Ipv4Addr::LOCALHOST.into(),
        IpAddr::V6(_) => Ipv6Addr::LOCALHOST.into(),
    };
    SocketAddr::new(ip, addr.port()).to_string()
}

#[allow(clippy::too_many_arguments)]
async fn serve_ha(
    data_dir: std::path::PathBuf,
    socket: Socket,
    bound: SocketAddr,
    store_config: StoreConfig,
    tls: Option<tokio_rustls::TlsAcceptor>,
    no_password: bool,
    retention: Option<Duration>,
    drain_timeout: Duration,
    http_listen: Option<SocketAddr>,
    admin_token: Option<String>,
    standard_limits: SessionLimits,
    admission: Arc<QueryAdmission>,
    memory_budget: Arc<GlobalMemoryBudget>,
    ha_opts: HaServeOptions,
    upgrades: Upgrades,
    mut lock: DataDirLock,
) -> Result<(), Box<dyn Error>> {
    let opened = ha_opts.open_stores()?;
    let (config_store, object_store, wal_prefix) =
        (opened.config_store, opened.object_store, opened.wal_prefix);
    let pg_advertise = ha_opts
        .advertise_pg
        .clone()
        .unwrap_or_else(|| concrete_advertise_addr(bound));
    let repl_advertise = ha_opts
        .advertise_repl
        .clone()
        .unwrap_or_else(|| concrete_advertise_addr(ha_opts.repl_listen));

    let node = NodeEndpoint {
        node_id: ha_opts.node_id.clone(),
        pg_addr: pg_advertise,
        repl_addr: repl_advertise,
    };
    let mut ha_cfg =
        HaCoordinatorConfig::new(ha_opts.cluster_id.clone(), node, &data_dir, ha_opts.role);
    ha_cfg.repl_bind_addr = Some(ha_opts.repl_listen.to_string());
    ha_cfg.replication_secret = ha_opts.repl_secret.clone();
    ha_cfg.sync_mode = ha_opts.sync_mode;
    ha_cfg.sync_standbys = ha_opts.sync_standbys.clone();
    ha_cfg.wal_fallback_prefix = wal_prefix;
    ha_cfg.store_config = store_config;

    let coord = Arc::new(HaCoordinator::start(ha_cfg, config_store, Some(object_store)).await?);
    if let Some(store) = coord.store() {
        classify_branch_write_tiers(&store);
    }
    let (session_epoch_tx, session_epoch_rx) = watch::channel(0u64);
    let epoch_coord = Arc::clone(&coord);
    let epoch_task = tokio::spawn(async move {
        let mut rx = epoch_coord.subscribe_status();
        let init = rx.borrow().clone();
        if matches!(init.role, HaRole::Primary | HaRole::Standby)
            && let Some(store) = epoch_coord.store()
        {
            classify_branch_write_tiers(&store);
        }
        let mut last_role = init.role;
        let mut last_primary_id = init.primary_id;
        let mut last_primary_repl = init.primary_repl_addr;
        while rx.changed().await.is_ok() {
            let snap = rx.borrow().clone();
            let role = snap.role;
            if matches!(role, HaRole::Primary | HaRole::Standby)
                && let Some(store) = epoch_coord.store()
            {
                classify_branch_write_tiers(&store);
            }
            // Evict active PG sessions whenever the node steps down, is fenced, stops, rejoins
            // from fenced, or retargets a standby follower so no idle connection pins a stale
            // `KvistStore` / `DirLock`. (`Standby -> Primary` promotion is intentionally kept
            // open so `pg_is_in_recovery()` flips `true -> false` on live connections.)
            let standby_retargeted = role == HaRole::Standby
                && last_role == HaRole::Standby
                && (snap.primary_id != last_primary_id
                    || snap.primary_repl_addr != last_primary_repl);
            let should_evict = matches!(role, HaRole::Fenced | HaRole::Stopped)
                || (last_role == HaRole::Primary && role != HaRole::Primary)
                || (last_role == HaRole::Fenced && role == HaRole::Standby)
                || standby_retargeted;
            last_role = role;
            last_primary_id = snap.primary_id;
            last_primary_repl = snap.primary_repl_addr;
            if should_evict {
                session_epoch_tx.send_modify(|epoch| *epoch = epoch.wrapping_add(1));
            }
        }
    });

    let resolver = Arc::new(HaStoreResolver {
        coord: Arc::clone(&coord),
        default_branch: "main".to_string(),
    });
    let mut server = PgWireServer::with_resolver(resolver)
        .with_per_branch_limits(standard_limits)
        .with_session_epoch(session_epoch_rx)
        .with_commit_durability(coord.clone())
        .with_admission(Arc::clone(&admission))
        .with_memory_budget(Arc::clone(&memory_budget));
    if let Some(tls) = tls {
        server = server.with_tls(tls);
    }
    if !no_password {
        let secret = BranchPasswords::load_or_create_secret(&data_dir)?;
        let auth_coord = Arc::clone(&coord);
        server = server.with_auth(AuthMode::PerBranch(Arc::new(move |branch| {
            let store = auth_coord.store()?;
            BranchPasswords::derive_for_store(&secret, &store, branch)
        })));
    }

    let (http_stop_tx, http_task) = match http_listen {
        Some(addr) => {
            let http = HaHttpServer::bind(addr, Some(Arc::clone(&coord)), admin_token)
                .await
                .map_err(|e| format!("cannot listen on HTTP {addr}: {e}"))?
                .with_admission(Arc::clone(&admission))
                .with_memory_budget(Arc::clone(&memory_budget));
            let http_bound = http.local_addr()?;
            println!("HTTP health & HA endpoint listening on http://{http_bound}/ha/status");
            let (tx, rx) = watch::channel(false);
            let task = tokio::spawn(http.serve(rx));
            (Some(tx), Some(task))
        }
        None => (None, None),
    };

    let mut signals = StopSignals::new()?;
    let listener = socket
        .listen()
        .map_err(|e| format!("cannot listen on {bound}: {e}"))?;
    let sockets = vec![("pg", share(&listener)?)];

    let st = coord.status();
    println!(
        "Kvist HA node '{}' (cluster '{}', role: {:?}, term: {}) listening on {bound} (data: {})",
        st.node_id,
        st.cluster_id,
        st.role,
        st.term,
        data_dir.display()
    );
    match retention {
        Some(d) => println!(
            "Keeping {} hours of history (--retention-hours)",
            d.as_secs() / 3600
        ),
        None => println!("Keeping all history; the data directory will keep growing"),
    }
    if no_password && !bound.ip().is_loopback() {
        eprintln!("Warning: --no-password lets anyone on the network open every branch");
    }

    let auto_analyze_cfg = AutoAnalyzeConfig::from_env();
    let (auto_analyze_stop_tx, mut auto_analyze_stop_rx) = watch::channel(false);
    let auto_analyze_task = if auto_analyze_cfg.enabled {
        let aa_coord = Arc::clone(&coord);
        Some(tokio::spawn(async move {
            let mut status_rx = aa_coord.subscribe_status();
            let mut active: Option<(u64, AutoAnalyzer)> = None;
            loop {
                if *auto_analyze_stop_rx.borrow() {
                    break;
                }
                let (role, term) = {
                    let st = status_rx.borrow_and_update();
                    (st.role, st.term)
                };
                if role == HaRole::Primary {
                    if active.as_ref().is_some_and(|(t, _)| *t != term)
                        && let Some((_, old)) = active.take()
                    {
                        old.stop().await;
                    }
                    if active.is_none()
                        && let Some(store) = aa_coord.store()
                    {
                        active = Some((term, AutoAnalyzer::spawn(store, auto_analyze_cfg.clone())));
                    }
                } else if let Some((_, aa)) = active.take() {
                    // Stop and drop immediately on step-down/fence so no background task pins a
                    // stale `KvistStore` or `DirLock` during KREP rejoin.
                    aa.stop().await;
                }
                tokio::select! {
                    biased;
                    _ = auto_analyze_stop_rx.changed() => {
                        if *auto_analyze_stop_rx.borrow() {
                            break;
                        }
                    }
                    res = status_rx.changed() => {
                        if res.is_err() {
                            break;
                        }
                    }
                }
            }
            if let Some((_, aa)) = active.take() {
                aa.stop().await;
            }
        }))
    } else {
        None
    };

    let drain = server.drain();
    let (_never, mut shutdown) = watch::channel(false);
    let checkpoint = || async {
        if let Some(store) = coord.store() {
            let _ = tokio::task::spawn_blocking(move || store.checkpoint()).await;
        }
    };
    let stop = async {
        let failed = |message| eprintln!("kvistdb: {message}");
        let replaced = (upgrades.stop_requested(&mut signals, sockets, checkpoint, failed)).await;
        println!("\nShutting down Kvist HA node...");
        signals.exit_on_next(replaced);
        lock.mark_draining();
        drain.finish(drain_timeout).await;
    };
    let (served, ()) = tokio::join!(server.serve_listener(listener, &mut shutdown), stop);
    served?;
    let _ = auto_analyze_stop_tx.send(true);
    if let Some(task) = auto_analyze_task {
        let _ = task.await;
    }
    epoch_task.abort();
    let _ = epoch_task.await;
    drop(server);
    if let Some(tx) = http_stop_tx {
        let _ = tx.send(true);
    }
    if let Some(task) = http_task {
        let _ = task.await;
    }
    let _ = coord.stop().await;
    lock.keep_until_exit();
    Ok(())
}
