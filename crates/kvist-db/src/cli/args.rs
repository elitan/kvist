//! Command line of `kvistdb`.

use std::ffi::OsString;
use std::io;
use std::net::SocketAddr;
use std::path::{Path, PathBuf};
use std::sync::Arc;
use std::time::Duration;

use super::Target;
use super::env_file::is_variable_name;
use super::exec::{ChildCommand, ExecOptions};
use super::import::{ImportOptions, ImportTarget};
use super::sync::SyncOptions;
use crate::ha_coordinator::HaInitialRole;
use crate::ha_lease::{ConfigStore, HaSyncMode, S3CasConfigStore};
use crate::tiering::{LocalObjectStore, ObjectStore, S3Config, S3HttpObjectStore};
use crate::{
    AdmissionConfig, BranchTier, DEFAULT_MAX_ACTIVE_QUERIES_PER_STANDARD_BRANCH,
    GlobalMemoryBudget, MAX_SAMPLES, QueryAdmission, SessionLimits,
};

pub const USAGE: &str = "\
Kvist: a Postgres-compatible database that branches instantly

Start the server:
  kvistdb [--data-dir <DIR>] [--listen <HOST:PORT>] [--no-password]
          [--tls-cert <PEM> --tls-key <PEM>] [--retention-hours <N|forever>]
          [--drain-timeout-secs <N>] [--max-branch-bytes <BYTES>]
          [--max-query-memory-mb <MB>] [--standard-branch-work-mem-mb <MB>]
          [--standard-branch-statement-timeout-ms <MS>]
          [--standard-branch-idle-in-tx-timeout-ms <MS>]
          [--standard-branch-transaction-timeout-ms <MS>]
          [--standard-branch-max-concurrent-queries <N>]
          [--post-clone-sql-file <PATH>]
          [--http-listen <HOST:PORT>]
          [--ha-node-id <ID> --ha-cluster-id <ID> --ha-config-store <URI>]
          [--ha-role <auto|primary|standby>] [--ha-repl-listen <HOST:PORT>]
          [--ha-advertise-pg <HOST:PORT>] [--ha-advertise-repl <HOST:PORT>]
          [--ha-sync-mode <s3-wal-fallback|strict|async>] [--ha-sync-standbys <IDS>]

Manage branches of the running server:
  kvistdb branch create <NAME> [--from <BRANCH>] [--at <TIME>] [--ttl <DURATION>]
                               [--mask-sql <SQL> | --mask-file <PATH>]
                                    Create a branch and print its connection string
  kvistdb branch list               List branches
  kvistdb branch url <NAME>         Print a branch's connection string
  kvistdb branch info <NAME>        Show a branch and when it expires
  kvistdb branch diff <NAME> [--base <BRANCH>] [--samples <N>] [--sql] [--two-way]
                                    Show what a branch changed: definitions and row counts,
                                    or runnable PostgreSQL DDL with --sql (3-way from merge
                                    base by default)
  kvistdb branch reset <NAME> [--from <BRANCH>] [--mask-sql <SQL> | --mask-file <PATH>]
                              [-- <COMMAND> [ARGS...]]
                                    Replace a branch with a fresh copy, and optionally run
                                    a command with DATABASE_URL and KVIST_BRANCH set
  kvistdb branch delete <NAME>      Delete a branch
  kvistdb branch sync [--name <NAME>] [--parent <BRANCH>] [--ttl <DURATION>] [--reset]
                      [--status] [--env-file <PATH>] [--env-var <VARIABLE>]
                                    Create or reuse the branch for the current git branch
                                    and print its connection string

Run a command with DATABASE_URL and KVIST_BRANCH set. The branch is created if needed:
  kvistdb branch exec <NAME> [--from <BRANCH>] [--ephemeral] [--ttl <DURATION>]
                             -- <COMMAND> [ARGS...]

Run an SQL file, such as a dump from pg_dump, on a branch:
  kvistdb import <FILE|-> [--branch <BRANCH>] [--pg-dump | --strict]

Give an AI agent tools for branches and SQL (MCP server on stdin and stdout):
  kvistdb mcp

Check a local data directory without starting the server:
  kvistdb verify [--data-dir <DIR>] [--json]

Manage a high-availability node over HTTP:
  kvistdb ha status --url <HTTP_URL> [--json]
                                    Show live HA role, term, LSN watermarks and lease
  kvistdb ha step-down --url <HTTP_URL> [--token <TOKEN>] [--timeout <SECS>] [--json]
                                    Hand off the primary role with zero RPO
  kvistdb ha promote --url <HTTP_URL> [--token <TOKEN>] [--force] [--json]
                                    Promote a standby node to primary

Options:
  --data-dir <DIR>   Where the data is stored (or set KVIST_DATA_DIR for verify).
                     Default: ./kvistdb-data if it exists, otherwise ~/.kvist/data
  --listen <ADDR>    Address to listen on. Default: 127.0.0.1:5432
  --no-password      Let anyone who can connect open every branch
  --tls-cert <PEM>   Offer TLS to clients. Needs --tls-key as well
  --tls-key <PEM>
  --retention-hours <N|forever>
                     How far back --at and time travel reach. Default: 168 (7 days).
                     Older history is dropped hourly; branches are always kept
  --drain-timeout-secs <N>
                     How long open transactions may take to finish when the server
                     stops, or set KVIST_DRAIN_TIMEOUT_SECS. Default: 30
  --max-branch-bytes <BYTES>
                     Maximum CoW delta bytes per branch, or set KVIST_MAX_BRANCH_BYTES
                     (0 or unset: unlimited)
  --max-query-memory-mb <MB>
                     Global query memory cap across all branches in MiB, or set
                     KVIST_MAX_QUERY_MEMORY_MB (0: unlimited; default: quarter of
                     memory, 256 to 1024 MiB)
  --standard-branch-work-mem-mb <MB>
                     Non-overridable work_mem ceiling in MiB for non-main branches,
                     or set KVIST_STANDARD_BRANCH_WORK_MEM_MB (0 or unset: unlimited)
  --standard-branch-statement-timeout-ms <MS>
                     Non-overridable statement_timeout ceiling in ms for non-main
                     branches, or set KVIST_STANDARD_BRANCH_STATEMENT_TIMEOUT_MS
                     (0 or unset: unlimited)
  --standard-branch-idle-in-tx-timeout-ms <MS>
                     Non-overridable idle_in_transaction_session_timeout ceiling in ms
                     for non-main branches, or set
                     KVIST_STANDARD_BRANCH_IDLE_IN_TX_TIMEOUT_MS (0 or unset: unlimited)
  --standard-branch-transaction-timeout-ms <MS>
                     Non-overridable transaction_timeout ceiling in ms for non-main
                     branches, or set KVIST_STANDARD_BRANCH_TRANSACTION_TIMEOUT_MS
                     (0 or unset: unlimited)
  --standard-branch-max-concurrent-queries <N>
                     Maximum concurrent queries per non-main branch before async
                     priority queuing, or set
                     KVIST_STANDARD_BRANCH_MAX_CONCURRENT_QUERIES (default: 4)
  --post-clone-sql-file <PATH>
                     Mandatory SQL masking file run on every branch create and reset
                     before the branch is published, or set KVIST_POST_CLONE_SQL_FILE
  --http-listen <ADDR>
                     Optional HTTP health and HA admin address (/healthz, /readyz,
                     /ha/status), or set KVIST_HTTP_LISTEN
  --ha-node-id <ID>  Enable PacificA HA mode with this node ID (or KVIST_HA_NODE_ID)
  --ha-cluster-id <ID>
                     HA cluster identifier (or KVIST_HA_CLUSTER_ID)
  --ha-config-store <URI>
                     HA ConfigStore & WAL fallback URI: file://<DIR>, s3://<BUCKET>[/<PREFIX>],
                     or https://<HOST>/<BUCKET>[/<PREFIX>] (or KVIST_HA_CONFIG_STORE)
  --ha-role <auto|primary|standby>
                     Initial HA startup role (or KVIST_HA_ROLE). Default: auto
  --ha-repl-listen <ADDR>
                     TCP address for HA replication (or KVIST_HA_REPL_LISTEN).
                     Default: 127.0.0.1:5433
  --ha-advertise-pg <HOST:PORT>
                     PostgreSQL address advertised to HA peers (or KVIST_HA_ADVERTISE_PG)
  --ha-advertise-repl <HOST:PORT>
                     Replication address advertised to HA peers (or KVIST_HA_ADVERTISE_REPL)
  --ha-sync-mode <s3-wal-fallback|strict|async>
                     HA commit durability mode (or KVIST_HA_SYNC_MODE). Default: s3-wal-fallback
  --ha-sync-standbys <IDS>
                     Comma-separated standby node IDs for sync quorum (or KVIST_HA_SYNC_STANDBYS)
  --from <BRANCH>    Branch to copy. Default: main
  --base <BRANCH>    Branch to compare with. Default: main
  --samples <N>      Changed rows to show of each table, up to 100. Default: 3
  --sql              Emit runnable PostgreSQL DDL for schema changes (3-way from merge base)
  --two-way          With --sql, compare directly against --base head instead of merge base
  --at <TIME>        Copy the branch as it was, e.g. -5m, -2h or a timestamp
  --ttl <DURATION>   Delete the branch after this time, e.g. 30m, 2h or 1d
  --mask-sql <SQL>   SQL masking script to run before publishing a created or reset branch
  --mask-file <PATH> File with SQL masking statements to run before publishing a branch
  --ephemeral        Delete the branch when the command ends
  --name <NAME>      Branch to sync. Default: the current git branch
  --parent <BRANCH>  Branch to copy or --reset to. Default: main
  --reset            Replace the branch with a fresh copy if it exists
  --status           Show if the branch exists, and change nothing
  --env-file <PATH>  Set the connection string and KVIST_BRANCH in this file
  --env-var <VARIABLE>
                     Variable for the connection string. Default: DATABASE_URL
  --branch <BRANCH>  Branch to import into, or set KVIST_BRANCH. Default: the one of
                     the current git branch, or main outside of a git repository
  --pg-dump          Skip what a dump has and Kvist does not need. This is the default
  --strict           Skip nothing, and fail on everything Kvist does not support
  --token <TOKEN>    Admin Bearer token for `ha step-down` and `ha promote`,
                     or set KVIST_ADMIN_TOKEN
  --timeout <SECS>   How long `ha step-down` waits for catch-up in seconds. Default: 10
  --force            With `ha promote`, promote immediately without waiting for lease expiry
  --json             Print JSON, for scripts
  -h, --help         Show this help
  -V, --version      Show version

Use a Kvist server instead of a local data directory (branch, import and mcp), or an HA node:
  --url <URL>        Address of the dashboard (or set KVIST_URL), an HA node HTTP endpoint
                     for `ha` (or set KVIST_HA_URL), or postgresql://... for `import`
  --api-key <KEY>    Or set KVIST_API_KEY, which keeps the key out of process lists
  --project <SLUG>   Or set KVIST_PROJECT. Default: the project of the key
There, `reset` and `diff` use the parent of the branch instead of main";

/// How long transactions and running statements may take to finish when a server stops.
pub const DRAIN_TIMEOUT_VAR: &str = "KVIST_DRAIN_TIMEOUT_SECS";
pub const DEFAULT_DRAIN_TIMEOUT: Duration = Duration::from_secs(30);
/// Default per-branch CoW delta byte cap (`0` or unset means unlimited).
pub const MAX_BRANCH_BYTES_VAR: &str = "KVIST_MAX_BRANCH_BYTES";
/// Global query memory cap across all branches in MiB (`0` = unlimited; unset = container-aware
/// default: quarter of memory clamped to 256..=1024 MiB).
pub const MAX_QUERY_MEMORY_MB_VAR: &str = "KVIST_MAX_QUERY_MEMORY_MB";
/// Non-overridable `work_mem` ceiling in MiB for non-`main` branches (`0` or unset = unlimited).
pub const STANDARD_BRANCH_WORK_MEM_MB_VAR: &str = "KVIST_STANDARD_BRANCH_WORK_MEM_MB";
/// Non-overridable `statement_timeout` ceiling in ms for non-`main` branches (`0` or unset = unlimited).
pub const STANDARD_BRANCH_STATEMENT_TIMEOUT_MS_VAR: &str =
    "KVIST_STANDARD_BRANCH_STATEMENT_TIMEOUT_MS";
/// Non-overridable `idle_in_transaction_session_timeout` ceiling in ms for non-`main` branches
/// (`0` or unset = unlimited).
pub const STANDARD_BRANCH_IDLE_IN_TX_TIMEOUT_MS_VAR: &str =
    "KVIST_STANDARD_BRANCH_IDLE_IN_TX_TIMEOUT_MS";
/// Non-overridable `transaction_timeout` ceiling in ms for non-`main` branches (`0` or unset = unlimited).
pub const STANDARD_BRANCH_TRANSACTION_TIMEOUT_MS_VAR: &str =
    "KVIST_STANDARD_BRANCH_TRANSACTION_TIMEOUT_MS";
/// Maximum concurrent queries per non-`main` branch before async priority queuing (default: `4`).
pub const STANDARD_BRANCH_MAX_CONCURRENT_QUERIES_VAR: &str =
    "KVIST_STANDARD_BRANCH_MAX_CONCURRENT_QUERIES";
/// Mandatory server-wide post-clone data masking SQL file path.
pub const POST_CLONE_SQL_FILE_VAR: &str = "KVIST_POST_CLONE_SQL_FILE";
/// Optional HTTP health & HA admin listener address.
pub const HTTP_LISTEN_VAR: &str = "KVIST_HTTP_LISTEN";
/// Bearer token guarding mutating HA admin endpoints (`POST /ha/step-down`, `POST /ha/promote`).
pub const ADMIN_TOKEN_VAR: &str = "KVIST_ADMIN_TOKEN";
/// Default HTTP base URL for `kvistdb ha` CLI commands when `--url` is omitted.
pub const HA_URL_VAR: &str = "KVIST_HA_URL";
pub const HA_NODE_ID_VAR: &str = "KVIST_HA_NODE_ID";
pub const HA_CLUSTER_ID_VAR: &str = "KVIST_HA_CLUSTER_ID";
pub const HA_CONFIG_STORE_VAR: &str = "KVIST_HA_CONFIG_STORE";
pub const HA_ROLE_VAR: &str = "KVIST_HA_ROLE";
pub const HA_REPL_LISTEN_VAR: &str = "KVIST_HA_REPL_LISTEN";
pub const HA_ADVERTISE_PG_VAR: &str = "KVIST_HA_ADVERTISE_PG";
pub const HA_ADVERTISE_REPL_VAR: &str = "KVIST_HA_ADVERTISE_REPL";
pub const HA_SYNC_MODE_VAR: &str = "KVIST_HA_SYNC_MODE";
pub const HA_SYNC_STANDBYS_VAR: &str = "KVIST_HA_SYNC_STANDBYS";
pub const HA_REPL_SECRET_VAR: &str = "KVIST_HA_REPL_SECRET";

/// Opt-in PacificA HA coordinator configuration parsed from `kvistdb` CLI flags / env vars.
#[derive(Clone)]
pub struct HaServeOptions {
    pub node_id: String,
    pub cluster_id: String,
    pub config_store: String,
    pub role: HaInitialRole,
    pub repl_listen: SocketAddr,
    pub advertise_pg: Option<String>,
    pub advertise_repl: Option<String>,
    pub sync_mode: HaSyncMode,
    pub sync_standbys: Vec<String>,
    pub repl_secret: String,
    pub s3_endpoint: Option<String>,
    pub s3_region: String,
    pub s3_access_key_id: Option<String>,
    pub s3_secret_access_key: Option<String>,
}

impl std::fmt::Debug for HaServeOptions {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("HaServeOptions")
            .field("node_id", &self.node_id)
            .field("cluster_id", &self.cluster_id)
            .field("config_store", &self.config_store)
            .field("role", &self.role)
            .field("repl_listen", &self.repl_listen)
            .field("advertise_pg", &self.advertise_pg)
            .field("advertise_repl", &self.advertise_repl)
            .field("sync_mode", &self.sync_mode)
            .field("sync_standbys", &self.sync_standbys)
            .field("has_repl_secret", &!self.repl_secret.is_empty())
            .field("s3_endpoint", &self.s3_endpoint)
            .field("s3_region", &self.s3_region)
            .finish_non_exhaustive()
    }
}

/// Concrete stores opened from [`HaServeOptions::open_stores`].
pub struct OpenedHaStores {
    pub config_store: Arc<dyn ConfigStore>,
    pub object_store: Arc<dyn ObjectStore>,
    pub wal_prefix: String,
}

impl HaServeOptions {
    /// Open the [`ConfigStore`] (`S3CasConfigStore`) and [`ObjectStore`] backing this HA node.
    pub fn open_stores(&self) -> io::Result<OpenedHaStores> {
        if let Some(dir) = self.config_store.strip_prefix("file://") {
            let dir = dir.trim();
            if dir.is_empty() {
                return Err(io::Error::new(
                    io::ErrorKind::InvalidInput,
                    "file:// HA config store URI needs a directory path",
                ));
            }
            let obj: Arc<dyn ObjectStore> =
                Arc::new(LocalObjectStore::new(dir).map_err(|e| io::Error::other(e.to_string()))?);
            let prefix = self.cluster_id.clone();
            let cfg: Arc<dyn ConfigStore> =
                Arc::new(S3CasConfigStore::new(Arc::clone(&obj), &prefix));
            return Ok(OpenedHaStores {
                config_store: cfg,
                object_store: obj,
                wal_prefix: prefix,
            });
        }

        let (endpoint_host, use_tls, bucket, prefix) =
            if let Some(rest) = self.config_store.strip_prefix("s3://") {
                let (bucket, prefix) = split_bucket_and_prefix(rest, &self.cluster_id)?;
                let (ep, tls) = match self.s3_endpoint.as_deref() {
                    Some(raw) => parse_endpoint_host(raw)?,
                    None => (format!("s3.{}.amazonaws.com:443", self.s3_region), true),
                };
                (ep, tls, bucket, prefix)
            } else if let Some(rest) = self
                .config_store
                .strip_prefix("https://")
                .or_else(|| self.config_store.strip_prefix("http://"))
            {
                let use_tls = self.config_store.starts_with("https://");
                let (host, path) = rest.split_once('/').ok_or_else(|| {
                io::Error::new(
                    io::ErrorKind::InvalidInput,
                    "http(s):// HA config store URI must be http(s)://<host>/<bucket>[/<prefix>]",
                )
            })?;
                let host = host.trim();
                if host.is_empty() {
                    return Err(io::Error::new(
                        io::ErrorKind::InvalidInput,
                        "missing host in HA config store URI",
                    ));
                }
                let (bucket, prefix) = split_bucket_and_prefix(path, &self.cluster_id)?;
                (host.to_string(), use_tls, bucket, prefix)
            } else {
                return Err(io::Error::new(
                    io::ErrorKind::InvalidInput,
                    "unsupported --ha-config-store URI (use file://, s3://, http://, or https://)",
                ));
            };

        let access_key = self
            .s3_access_key_id
            .as_deref()
            .filter(|s| !s.is_empty())
            .ok_or_else(|| {
                io::Error::new(
                    io::ErrorKind::InvalidInput,
                    "S3 HA config store requires KVIST_S3_ACCESS_KEY_ID (or S3_ACCESS_KEY_ID / AWS_ACCESS_KEY_ID)",
                )
            })?;
        let secret_key = self
            .s3_secret_access_key
            .as_deref()
            .filter(|s| !s.is_empty())
            .ok_or_else(|| {
                io::Error::new(
                    io::ErrorKind::InvalidInput,
                    "S3 HA config store requires KVIST_S3_SECRET_ACCESS_KEY (or S3_SECRET_ACCESS_KEY / AWS_SECRET_ACCESS_KEY)",
                )
            })?;

        let s3_cfg = S3Config::new(
            endpoint_host,
            bucket,
            self.s3_region.clone(),
            access_key,
            secret_key,
        )
        .with_tls(use_tls);
        let obj: Arc<dyn ObjectStore> = Arc::new(S3HttpObjectStore::new(s3_cfg));
        let cfg: Arc<dyn ConfigStore> = Arc::new(S3CasConfigStore::new(Arc::clone(&obj), &prefix));
        Ok(OpenedHaStores {
            config_store: cfg,
            object_store: obj,
            wal_prefix: prefix,
        })
    }
}

fn split_bucket_and_prefix(rest: &str, default_prefix: &str) -> io::Result<(String, String)> {
    let trimmed = rest.trim_matches('/');
    if trimmed.is_empty() {
        return Err(io::Error::new(
            io::ErrorKind::InvalidInput,
            "HA config store URI is missing a bucket name",
        ));
    }
    let (bucket, prefix) = match trimmed.split_once('/') {
        Some((b, p)) if !p.trim_matches('/').is_empty() => {
            (b.to_string(), p.trim_matches('/').to_string())
        }
        Some((b, _)) => (b.to_string(), default_prefix.to_string()),
        None => (trimmed.to_string(), default_prefix.to_string()),
    };
    if bucket.is_empty() {
        return Err(io::Error::new(
            io::ErrorKind::InvalidInput,
            "HA config store URI is missing a bucket name",
        ));
    }
    Ok((bucket, prefix))
}

fn parse_endpoint_host(raw: &str) -> io::Result<(String, bool)> {
    let trimmed = raw.trim().trim_end_matches('/');
    if let Some(host) = trimmed.strip_prefix("https://") {
        if host.is_empty() || host.contains('/') {
            return Err(io::Error::new(
                io::ErrorKind::InvalidInput,
                "invalid S3 endpoint URL",
            ));
        }
        Ok((host.to_string(), true))
    } else if let Some(host) = trimmed.strip_prefix("http://") {
        if host.is_empty() || host.contains('/') {
            return Err(io::Error::new(
                io::ErrorKind::InvalidInput,
                "invalid S3 endpoint URL",
            ));
        }
        Ok((host.to_string(), false))
    } else if !trimmed.is_empty() && !trimmed.contains('/') {
        Ok((trimmed.to_string(), true))
    } else {
        Err(io::Error::new(
            io::ErrorKind::InvalidInput,
            "invalid S3 endpoint host",
        ))
    }
}

pub struct ServeOptions {
    pub data_dir: PathBuf,
    pub listen: SocketAddr,
    pub no_password: bool,
    /// Certificate and key files.
    pub tls: Option<(PathBuf, PathBuf)>,
    /// `None` keeps all history.
    pub retention: Option<Duration>,
    pub drain_timeout: Duration,
    /// `None` allows unlimited CoW delta bytes per branch.
    pub max_branch_bytes: Option<u64>,
    /// Global query memory cap across all branches in MiB (`None` = unlimited via explicit `0`).
    pub max_query_memory_mb: Option<u64>,
    /// Non-overridable `work_mem` ceiling in MiB for `BranchTier::Standard` branches.
    pub standard_branch_work_mem_mb: Option<u64>,
    /// Non-overridable `statement_timeout` ceiling in ms for `BranchTier::Standard` branches.
    pub standard_branch_statement_timeout_ms: Option<u64>,
    /// Non-overridable `idle_in_transaction_session_timeout` ceiling in ms for `BranchTier::Standard` branches.
    pub standard_branch_idle_in_tx_timeout_ms: Option<u64>,
    /// Non-overridable `transaction_timeout` ceiling in ms for `BranchTier::Standard` branches.
    pub standard_branch_transaction_timeout_ms: Option<u64>,
    /// Maximum concurrent queries per `BranchTier::Standard` branch before async priority queuing.
    pub standard_branch_max_concurrent_queries: usize,
    /// Optional mandatory server-wide post-clone SQL masking script path.
    pub post_clone_sql_file: Option<PathBuf>,
    /// Optional HTTP health & HA admin listener.
    pub http_listen: Option<SocketAddr>,
    /// Optional Bearer token guarding mutating HA admin HTTP actions.
    pub admin_token: Option<String>,
    /// Opt-in PacificA HA configuration (`None` = standalone mode).
    pub ha: Option<Box<HaServeOptions>>,
}

impl ServeOptions {
    /// Server-enforced ceilings applied to `BranchTier::Standard` (non-`main`) branches.
    pub fn standard_branch_limits(&self) -> SessionLimits {
        SessionLimits {
            tier: BranchTier::Standard,
            max_statement_timeout: self
                .standard_branch_statement_timeout_ms
                .filter(|&ms| ms > 0)
                .map(Duration::from_millis),
            max_idle_in_transaction_timeout: self
                .standard_branch_idle_in_tx_timeout_ms
                .filter(|&ms| ms > 0)
                .map(Duration::from_millis),
            max_transaction_timeout: self
                .standard_branch_transaction_timeout_ms
                .filter(|&ms| ms > 0)
                .map(Duration::from_millis),
            max_work_mem_bytes: self
                .standard_branch_work_mem_mb
                .filter(|&mb| mb > 0)
                .map(|mb| mb.saturating_mul(1024 * 1024)),
            ..SessionLimits::for_tier(BranchTier::Standard)
        }
    }

    /// Process-wide query memory budget shared across all branches.
    pub fn global_memory_budget(&self) -> Arc<GlobalMemoryBudget> {
        let limit_bytes = self
            .max_query_memory_mb
            .filter(|&mb| mb > 0)
            .map_or(0, |mb| mb.saturating_mul(1024 * 1024));
        Arc::new(GlobalMemoryBudget::new(limit_bytes))
    }

    /// Async priority query admission configuration shared across all branches.
    pub fn query_admission_config(&self) -> AdmissionConfig {
        AdmissionConfig::with_max_per_standard_branch(self.standard_branch_max_concurrent_queries)
    }

    /// Shared async priority [`QueryAdmission`] scheduler for this server.
    pub fn query_admission(&self) -> Arc<QueryAdmission> {
        Arc::new(QueryAdmission::new(self.query_admission_config()))
    }
}

impl std::fmt::Debug for ServeOptions {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("ServeOptions")
            .field("data_dir", &self.data_dir)
            .field("listen", &self.listen)
            .field("no_password", &self.no_password)
            .field("tls", &self.tls)
            .field("retention", &self.retention)
            .field("drain_timeout", &self.drain_timeout)
            .field("max_branch_bytes", &self.max_branch_bytes)
            .field("max_query_memory_mb", &self.max_query_memory_mb)
            .field(
                "standard_branch_work_mem_mb",
                &self.standard_branch_work_mem_mb,
            )
            .field(
                "standard_branch_statement_timeout_ms",
                &self.standard_branch_statement_timeout_ms,
            )
            .field(
                "standard_branch_idle_in_tx_timeout_ms",
                &self.standard_branch_idle_in_tx_timeout_ms,
            )
            .field(
                "standard_branch_transaction_timeout_ms",
                &self.standard_branch_transaction_timeout_ms,
            )
            .field(
                "standard_branch_max_concurrent_queries",
                &self.standard_branch_max_concurrent_queries,
            )
            .field("post_clone_sql_file", &self.post_clone_sql_file)
            .field("http_listen", &self.http_listen)
            .field("has_admin_token", &self.admin_token.is_some())
            .field("ha", &self.ha)
            .finish()
    }
}

#[derive(Debug)]
pub enum Command {
    Help,
    Version,
    Serve(ServeOptions),
    Branch {
        target: Target,
        json: bool,
        action: Action,
    },
    Import {
        target: ImportTarget,
        json: bool,
        options: ImportOptions,
    },
    Mcp(Target),
    Verify {
        data_dir: PathBuf,
        json: bool,
    },
    Ha(HaCommand),
}

pub struct HaCommand {
    pub url: String,
    pub json: bool,
    pub action: HaAction,
}

impl std::fmt::Debug for HaCommand {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("HaCommand")
            .field("url", &super::without_secrets(&self.url))
            .field("json", &self.json)
            .field("action", &self.action)
            .finish()
    }
}

pub enum HaAction {
    Status,
    StepDown {
        token: Option<String>,
        timeout: Option<Duration>,
    },
    Promote {
        token: Option<String>,
        force: bool,
    },
}

impl std::fmt::Debug for HaAction {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            Self::Status => f.write_str("Status"),
            Self::StepDown { token, timeout } => f
                .debug_struct("StepDown")
                .field("has_token", &token.is_some())
                .field("timeout", timeout)
                .finish(),
            Self::Promote { token, force } => f
                .debug_struct("Promote")
                .field("has_token", &token.is_some())
                .field("force", force)
                .finish(),
        }
    }
}

/// Optional per-command post-clone data masking script (`--mask-sql` or `--mask-file`).
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum MaskHook {
    Sql(String),
    File(PathBuf),
}

#[derive(Debug)]
pub enum Action {
    Create {
        name: String,
        from: Option<String>,
        at: Option<String>,
        ttl: Option<Duration>,
        mask: Option<MaskHook>,
    },
    List,
    Info {
        name: String,
    },
    Url {
        name: String,
    },
    Diff {
        name: String,
        base: Option<String>,
        samples: Option<usize>,
        sql: bool,
        two_way: bool,
    },
    Reset {
        name: String,
        from: Option<String>,
        mask: Option<MaskHook>,
        exec: Option<ChildCommand>,
    },
    Delete {
        name: String,
    },
    Sync(SyncOptions),
    Exec(ExecOptions),
}

/// Parse a duration such as `90s`, `30m`, `2h` or `1d`.
pub fn parse_ttl(value: &str) -> Result<Duration, String> {
    let bad = || format!("invalid duration: {value} (use for example 30m, 2h or 1d)");
    let unit = value.chars().last().ok_or_else(bad)?;
    let seconds: u64 = match unit {
        's' => 1,
        'm' => 60,
        'h' => 3600,
        'd' => 86_400,
        _ => return Err(bad()),
    };
    let number = &value[..value.len() - 1];
    if !number.bytes().all(|b| b.is_ascii_digit()) {
        return Err(bad());
    }
    let total = number
        .parse::<u64>()
        .ok()
        .and_then(|n| n.checked_mul(seconds))
        .ok_or_else(bad)?;
    if total == 0 {
        return Err("a time limit must be longer than zero".into());
    }
    Ok(Duration::from_secs(total))
}

fn parse_retention(value: &str) -> Result<Option<Duration>, String> {
    if value == "forever" {
        return Ok(None);
    }
    let hours: u32 =
        (value.parse()).map_err(|_| "--retention-hours needs a whole number or `forever`")?;
    Ok(Some(Duration::from_secs(u64::from(hours) * 3600)))
}

/// Seconds, also fractions of them.
pub fn parse_drain_timeout(value: &str) -> Option<Duration> {
    let limit = Duration::try_from_secs_f64(value.trim().parse().ok()?).ok()?;
    // More would be too much for a clock.
    Some(limit.min(Duration::from_secs(u32::MAX.into())))
}

/// Positive seconds (including fractions) for `kvistdb ha step-down --timeout`.
pub fn parse_ha_timeout(value: &str) -> Option<Duration> {
    let secs: f64 = value.trim().parse().ok()?;
    if !secs.is_finite() || secs <= 0.0 {
        return None;
    }
    let limit = Duration::try_from_secs_f64(secs).ok()?;
    if limit.is_zero() {
        return None;
    }
    Some(limit.min(Duration::from_secs(u32::MAX.into())))
}

/// Whole bytes; `0` means unlimited (`None`).
pub fn parse_max_branch_bytes(value: &str) -> Option<Option<u64>> {
    let bytes: u64 = value.trim().parse().ok()?;
    Some((bytes > 0).then_some(bytes))
}

/// Whole MiB; `0` means unlimited (`None`).
fn parse_optional_mb(value: &str) -> Option<Option<u64>> {
    let mb: u64 = value.trim().parse().ok()?;
    Some((mb > 0).then_some(mb))
}

/// Whole milliseconds; `0` means unlimited (`None`), capped at `i32::MAX` (matching PostgreSQL).
fn parse_optional_ms(value: &str) -> Option<Option<u64>> {
    let ms: u64 = value.trim().parse().ok()?;
    Some((ms > 0).then(|| ms.min(i32::MAX as u64)))
}

/// Positive whole number (`>= 1`).
fn parse_positive_usize(value: &str) -> Option<usize> {
    value.trim().parse::<usize>().ok().filter(|&n| n > 0)
}

/// Default global query memory cap in MiB when `KVIST_MAX_QUERY_MEMORY_MB` and
/// `--max-query-memory-mb` are unset: a quarter of machine or container memory, clamped to
/// `256..=1024` MiB (`512` MiB if total memory cannot be determined).
pub fn default_max_query_memory_mb() -> u64 {
    default_max_query_memory_mb_for(total_memory_bytes())
}

fn default_max_query_memory_mb_for(total_bytes: Option<u64>) -> u64 {
    const MIN_MB: u64 = 256;
    const MAX_MB: u64 = 1024;
    const FALLBACK_MB: u64 = 512;
    match total_bytes {
        Some(bytes) if bytes > 0 => ((bytes / 4) / (1024 * 1024)).clamp(MIN_MB, MAX_MB),
        _ => FALLBACK_MB,
    }
}

/// Bytes of physical memory available to this process (respecting Linux cgroup v1/v2 limits).
fn total_memory_bytes() -> Option<u64> {
    // SAFETY: both calls only read static system constants.
    let (pages, page_size) = unsafe {
        (
            libc::sysconf(libc::_SC_PHYS_PAGES),
            libc::sysconf(libc::_SC_PAGESIZE),
        )
    };
    let machine = u64::try_from(pages)
        .ok()
        .zip(u64::try_from(page_size).ok())
        .map(|(pages, size)| pages.saturating_mul(size))
        .filter(|bytes| *bytes > 0);
    let own_groups = std::fs::read_to_string("/proc/self/cgroup").unwrap_or_default();
    let group = cgroup_memory_limit(&own_groups, Path::new("/sys/fs/cgroup"));
    machine.into_iter().chain(group).min()
}

fn cgroup_memory_limit(own_groups: &str, root: &Path) -> Option<u64> {
    let mut lowest = None;
    for line in own_groups.lines() {
        let mut fields = line.splitn(3, ':').skip(1);
        let (Some(controllers), Some(path)) = (fields.next(), fields.next()) else {
            continue;
        };
        let (root, files): (PathBuf, &[&str]) = if controllers.is_empty() {
            (root.into(), &["memory.max", "memory.high"])
        } else if controllers.split(',').any(|c| c == "memory") {
            (root.join("memory"), &["memory.limit_in_bytes"])
        } else {
            continue;
        };
        for dir in Path::new(path.trim_start_matches('/')).ancestors() {
            for file in files {
                let limit = std::fs::read_to_string(root.join(dir).join(file))
                    .ok()
                    .and_then(|text| text.trim().parse::<u64>().ok());
                lowest = lowest.into_iter().chain(limit).min();
            }
        }
    }
    lowest
}

fn parse_ha_role(value: &str) -> Result<HaInitialRole, String> {
    match value.trim().to_ascii_lowercase().as_str() {
        "auto" => Ok(HaInitialRole::Auto),
        "primary" => Ok(HaInitialRole::Primary),
        "standby" => Ok(HaInitialRole::Standby),
        _ => Err(format!(
            "invalid HA role '{value}' (expected auto, primary, or standby)"
        )),
    }
}

fn parse_ha_sync_mode(value: &str) -> Result<HaSyncMode, String> {
    match value.trim().to_ascii_lowercase().as_str() {
        "s3-wal-fallback" | "s3_wal_fallback" => Ok(HaSyncMode::S3WalFallback),
        "strict" => Ok(HaSyncMode::Strict),
        "async" => Ok(HaSyncMode::Async),
        _ => Err(format!(
            "invalid HA sync mode '{value}' (expected s3-wal-fallback, strict, or async)"
        )),
    }
}

fn parse_ha_standbys(value: &str) -> Vec<String> {
    value
        .split(',')
        .map(str::trim)
        .filter(|s| !s.is_empty())
        .map(ToOwned::to_owned)
        .collect()
}

fn default_data_dir(home: Option<OsString>) -> PathBuf {
    let local = PathBuf::from("kvistdb-data");
    match home {
        Some(home) if !local.exists() => PathBuf::from(home).join(".kvist/data"),
        _ => local,
    }
}

/// Parse the arguments after the program name. `env` looks up environment variables.
pub fn parse_args(
    args: impl IntoIterator<Item = OsString>,
    env: impl Fn(&str) -> Option<OsString>,
) -> Result<Command, String> {
    let mut words = Vec::new();
    // Options that were given, to reject those that do not fit the command.
    let mut given: Vec<String> = Vec::new();
    let mut data_dir = None;
    let mut listen = None;
    let mut cert = None;
    let mut key = None;
    let mut retention = None;
    let mut drain_timeout = None;
    let mut max_branch_bytes = None;
    let mut max_query_memory_mb = None;
    let mut standard_branch_work_mem_mb = None;
    let mut standard_branch_statement_timeout_ms = None;
    let mut standard_branch_idle_in_tx_timeout_ms = None;
    let mut standard_branch_transaction_timeout_ms = None;
    let mut standard_branch_max_concurrent_queries = None;
    let mut post_clone_sql_file = None;
    let mut http_listen = None;
    let mut ha_node_id = None;
    let mut ha_cluster_id = None;
    let mut ha_config_store = None;
    let mut ha_role = None;
    let mut ha_repl_listen = None;
    let mut ha_advertise_pg = None;
    let mut ha_advertise_repl = None;
    let mut ha_sync_mode = None;
    let mut ha_sync_standbys = None;
    let mut from = None;
    let mut at = None;
    let mut ttl = None;
    let mut mask_sql = None;
    let mut mask_file = None;
    let mut base = None;
    let mut samples = None;
    let mut url = None;
    let mut api_key = None;
    let mut project = None;
    let mut token = None;
    let mut timeout = None;
    let mut sync_name = None;
    let mut parent = None;
    let mut env_file = None;
    let mut env_var = None;
    let mut branch = None;
    let mut child: Option<Vec<OsString>> = None;
    let mut version = false;

    let mut args = args.into_iter();
    while let Some(raw_arg) = args.next() {
        let arg = raw_arg
            .to_str()
            // Without the argument, which can have a key in it.
            .ok_or("an argument is not UTF-8 text")?;
        if arg.starts_with("--") && arg != "--" {
            given.push(arg.to_string());
        }
        let mut value_os = || args.next().ok_or_else(|| format!("{arg} needs a value"));
        let mut value_str = || -> Result<String, String> {
            let v = value_os()?;
            v.into_string()
                // Without the value, which can be a key.
                .map_err(|_| format!("{arg} needs UTF-8 text"))
        };
        match arg {
            "-h" | "--help" => return Ok(Command::Help),
            "-V" | "--version" => version = true,
            "--" => {
                child = Some(args.by_ref().collect());
                break;
            }
            "--data-dir" => data_dir = Some(PathBuf::from(value_os()?)),
            "--listen" => {
                let v = value_str()?;
                listen = Some(v.parse().map_err(|_| format!("invalid address: {v}"))?);
            }
            "--no-password" | "--ephemeral" | "--json" | "--reset" | "--status" | "--pg-dump"
            | "--strict" | "--sql" | "--two-way" | "--force" => {}
            "--env-file" => env_file = Some(PathBuf::from(value_os()?)),
            "--env-var" => {
                let v = value_str()?;
                if !is_variable_name(&v) || v == "KVIST_BRANCH" {
                    return Err("--env-var needs the name of a variable, e.g. DATABASE_URL".into());
                }
                env_var = Some(v);
            }
            "--tls-cert" => cert = Some(PathBuf::from(value_os()?)),
            "--tls-key" => key = Some(PathBuf::from(value_os()?)),
            "--retention-hours" => retention = Some(parse_retention(&value_str()?)?),
            "--drain-timeout-secs" => {
                let limit = parse_drain_timeout(&value_str()?);
                drain_timeout = Some(limit.ok_or_else(|| format!("{arg} needs a number"))?);
            }
            "--max-branch-bytes" => {
                let limit = parse_max_branch_bytes(&value_str()?);
                max_branch_bytes =
                    Some(limit.ok_or_else(|| format!("{arg} needs a whole number of bytes"))?);
            }
            "--max-query-memory-mb" => {
                let limit = parse_optional_mb(&value_str()?);
                max_query_memory_mb =
                    Some(limit.ok_or_else(|| format!("{arg} needs a whole number of MiB"))?);
            }
            "--standard-branch-work-mem-mb" => {
                let limit = parse_optional_mb(&value_str()?);
                standard_branch_work_mem_mb =
                    Some(limit.ok_or_else(|| format!("{arg} needs a whole number of MiB"))?);
            }
            "--standard-branch-statement-timeout-ms" => {
                let limit = parse_optional_ms(&value_str()?);
                standard_branch_statement_timeout_ms = Some(
                    limit.ok_or_else(|| format!("{arg} needs a whole number of milliseconds"))?,
                );
            }
            "--standard-branch-idle-in-tx-timeout-ms" => {
                let limit = parse_optional_ms(&value_str()?);
                standard_branch_idle_in_tx_timeout_ms = Some(
                    limit.ok_or_else(|| format!("{arg} needs a whole number of milliseconds"))?,
                );
            }
            "--standard-branch-transaction-timeout-ms" => {
                let limit = parse_optional_ms(&value_str()?);
                standard_branch_transaction_timeout_ms = Some(
                    limit.ok_or_else(|| format!("{arg} needs a whole number of milliseconds"))?,
                );
            }
            "--standard-branch-max-concurrent-queries" => {
                let limit = parse_positive_usize(&value_str()?);
                standard_branch_max_concurrent_queries =
                    Some(limit.ok_or_else(|| format!("{arg} needs a positive whole number"))?);
            }
            "--post-clone-sql-file" => {
                let v = value_os()?;
                if v.is_empty() {
                    return Err("--post-clone-sql-file is empty".into());
                }
                post_clone_sql_file = Some(PathBuf::from(v));
            }
            "--mask-sql" => {
                let v = value_str()?;
                if v.trim().is_empty() {
                    return Err("--mask-sql must not be empty".into());
                }
                mask_sql = Some(v);
            }
            "--mask-file" => {
                let v = value_os()?;
                if v.is_empty() {
                    return Err("--mask-file is empty".into());
                }
                mask_file = Some(PathBuf::from(v));
            }
            "--http-listen" => {
                let v = value_str()?;
                http_listen = Some(
                    v.parse()
                        .map_err(|_| format!("invalid --http-listen address: {v}"))?,
                );
            }
            "--ha-node-id" => {
                let v = value_str()?;
                if v.trim().is_empty() {
                    return Err("--ha-node-id must not be empty".into());
                }
                ha_node_id = Some(v);
            }
            "--ha-cluster-id" => {
                let v = value_str()?;
                if v.trim().is_empty() {
                    return Err("--ha-cluster-id must not be empty".into());
                }
                ha_cluster_id = Some(v);
            }
            "--ha-config-store" => {
                let v = value_str()?;
                if v.trim().is_empty() {
                    return Err("--ha-config-store must not be empty".into());
                }
                ha_config_store = Some(v);
            }
            "--ha-role" => {
                ha_role = Some(parse_ha_role(&value_str()?)?);
            }
            "--ha-repl-listen" => {
                let v = value_str()?;
                ha_repl_listen = Some(
                    v.parse()
                        .map_err(|_| format!("invalid --ha-repl-listen address: {v}"))?,
                );
            }
            "--ha-advertise-pg" => {
                let v = value_str()?;
                if v.trim().is_empty() {
                    return Err("--ha-advertise-pg must not be empty".into());
                }
                ha_advertise_pg = Some(v);
            }
            "--ha-advertise-repl" => {
                let v = value_str()?;
                if v.trim().is_empty() {
                    return Err("--ha-advertise-repl must not be empty".into());
                }
                ha_advertise_repl = Some(v);
            }
            "--ha-sync-mode" => {
                ha_sync_mode = Some(parse_ha_sync_mode(&value_str()?)?);
            }
            "--ha-sync-standbys" => {
                ha_sync_standbys = Some(parse_ha_standbys(&value_str()?));
            }
            "--from" => from = Some(value_str()?),
            "--at" => at = Some(value_str()?),
            "--ttl" => ttl = Some(parse_ttl(&value_str()?)?),
            "--base" => base = Some(value_str()?),
            "--samples" => {
                let v = value_str()?;
                let count = v.parse().ok().filter(|&n| n <= MAX_SAMPLES);
                let bad = || format!("--samples needs a number up to {MAX_SAMPLES}, not {v}");
                samples = Some(count.ok_or_else(bad)?);
            }
            "--timeout" => {
                let limit = parse_ha_timeout(&value_str()?);
                timeout =
                    Some(limit.ok_or_else(|| format!("{arg} needs a positive number of seconds"))?);
            }
            "--url" | "--api-key" | "--project" | "--token" | "--name" | "--parent"
            | "--branch" => {
                let value = value_str()?;
                // Most likely a variable that is not set.
                if value.is_empty() {
                    return Err(format!("{arg} is empty"));
                }
                match arg {
                    "--url" => url = Some(value),
                    "--api-key" => api_key = Some(value),
                    "--token" => token = Some(value),
                    "--name" => sync_name = Some(value),
                    "--parent" => parent = Some(value),
                    "--branch" => branch = Some(value),
                    _ => project = Some(value),
                }
            }
            a if a.starts_with('-') && a != "-" => {
                // Without the value, which can be a key.
                return Err(match a.split_once('=') {
                    Some((option, _)) => {
                        format!("unknown option: {option}= (write a space instead of the =)")
                    }
                    None => format!("unknown option: {a}"),
                });
            }
            _ => words.push(arg.to_string()),
        }
    }

    if version {
        if !words.is_empty() || child.is_some() || given.iter().any(|g| g != "--version") {
            return Err("-V / --version cannot be combined with other arguments".into());
        }
        return Ok(Command::Version);
    }

    let words: Vec<&str> = words.iter().map(String::as_str).collect();
    let has = |flag: &str| given.iter().any(|g| g == flag);
    let own_options: &[&str] = match words[..] {
        [] => &[
            "--listen",
            "--no-password",
            "--tls-cert",
            "--tls-key",
            "--retention-hours",
            "--drain-timeout-secs",
            "--max-branch-bytes",
            "--max-query-memory-mb",
            "--standard-branch-work-mem-mb",
            "--standard-branch-statement-timeout-ms",
            "--standard-branch-idle-in-tx-timeout-ms",
            "--standard-branch-transaction-timeout-ms",
            "--standard-branch-max-concurrent-queries",
            "--post-clone-sql-file",
            "--http-listen",
            "--ha-node-id",
            "--ha-cluster-id",
            "--ha-config-store",
            "--ha-role",
            "--ha-repl-listen",
            "--ha-advertise-pg",
            "--ha-advertise-repl",
            "--ha-sync-mode",
            "--ha-sync-standbys",
        ],
        ["mcp"] => &["--url", "--api-key", "--project"],
        ["verify"] => &["--json"],
        ["ha", action, ..] => match action {
            "status" => &["--url", "--json"],
            "step-down" => &["--url", "--token", "--timeout", "--json"],
            "promote" => &["--url", "--token", "--force", "--json"],
            _ => &[],
        },
        ["import", _] => &["--branch", "--pg-dump", "--strict"],
        ["branch", action, ..] => match action {
            "create" => &["--from", "--at", "--ttl", "--mask-sql", "--mask-file"],
            "reset" => &["--from", "--mask-sql", "--mask-file"],
            "diff" => &["--base", "--samples", "--sql", "--two-way"],
            "exec" => &["--from", "--ttl", "--ephemeral"],
            "sync" => &[
                "--name",
                "--parent",
                "--ttl",
                "--reset",
                "--status",
                "--env-file",
                "--env-var",
            ],
            _ => &[],
        },
        _ => &[],
    };
    let for_branches = ["--json", "--url", "--api-key", "--project"];
    let is_branch = matches!(words[..], ["branch", ..] | ["import", _]);

    let mask = match (mask_sql, mask_file) {
        (Some(_), Some(_)) => return Err("use either --mask-sql or --mask-file".into()),
        (Some(sql), None) => Some(MaskHook::Sql(sql)),
        (None, Some(path)) => Some(MaskHook::File(path)),
        (None, None) => None,
    };

    let name = |n: &str| n.to_string();
    let action = match words[..] {
        [] | ["mcp"] | ["import", _] | ["verify"] | ["ha", "status" | "step-down" | "promote"] => {
            None
        }
        ["branch", "create", n] => Some(Action::Create {
            name: name(n),
            from,
            at,
            ttl,
            mask,
        }),
        ["branch", "list"] => Some(Action::List),
        ["branch", "info", n] => Some(Action::Info { name: name(n) }),
        ["branch", "url", n] => Some(Action::Url { name: name(n) }),
        ["branch", "diff", n] => {
            let sql = has("--sql");
            let two_way = has("--two-way");
            if two_way && !sql {
                return Err("--two-way needs --sql".into());
            }
            if sql && samples.is_some() {
                return Err("--samples does not work with --sql".into());
            }
            Some(Action::Diff {
                name: name(n),
                base,
                samples,
                sql,
                two_way,
            })
        }
        ["branch", "reset", n] => {
            let exec = match child.take() {
                Some(args) => {
                    let mut command = args.into_iter();
                    Some(ChildCommand {
                        program: command
                            .next()
                            .ok_or("branch reset needs a command after `--`")?,
                        args: command.collect(),
                    })
                }
                None => None,
            };
            Some(Action::Reset {
                name: name(n),
                from,
                mask,
                exec,
            })
        }
        ["branch", "delete", n] => Some(Action::Delete { name: name(n) }),
        ["branch", "sync"] => {
            if has("--status") && (has("--reset") || has("--ttl")) {
                return Err("--status changes nothing, so leave out --reset and --ttl".into());
            }
            if env_var.is_some() && env_file.is_none() {
                return Err("--env-var needs --env-file".into());
            }
            Some(Action::Sync(SyncOptions {
                name: sync_name,
                parent: parent.unwrap_or_else(|| "main".into()),
                ttl,
                reset: has("--reset"),
                status: has("--status"),
                env_file,
                env_var: env_var.unwrap_or_else(|| "DATABASE_URL".into()),
            }))
        }
        ["branch", "exec", n] => {
            let mut command = child.take().unwrap_or_default().into_iter();
            Some(Action::Exec(ExecOptions {
                name: name(n),
                from,
                ttl,
                ephemeral: has("--ephemeral"),
                program: command
                    .next()
                    .ok_or("branch exec needs a command after `--`")?,
                args: command.collect(),
            }))
        }
        _ => {
            // Not the rest: without `--`, the arguments of a command for `branch exec` end up here,
            // and they can have a password in them.
            let shown = words.iter().take(2).map(|w| {
                let is_name = w.bytes().all(|b| b.is_ascii_alphabetic() || b == b'-');
                if is_name { *w } else { "***" }
            });
            let shown: Vec<&str> = shown.collect();
            let more = if words.len() > 2 { " ..." } else { "" };
            return Err(format!("unknown command: {}{more}", shown.join(" ")));
        }
    };
    if child.is_some() {
        return Err("`--` only works with branch exec and branch reset".into());
    }
    let allows_data_dir = !matches!(words[..], ["ha", ..]);
    if let Some(flag) = given.iter().find(|g| {
        let g = g.as_str();
        !(allows_data_dir && g == "--data-dir")
            && !own_options.contains(&g)
            && !(is_branch && for_branches.contains(&g))
    }) {
        let command = match words[..] {
            [] => "when starting the server".to_string(),
            [first] => format!("with {first}"),
            // Not the name of the file.
            ["import", ..] => "with import".to_string(),
            [first, second, ..] => format!("with {first} {second}"),
        };
        return Err(format!("{flag} does not work {command}"));
    }

    let env_text = |name: &str| -> Result<Option<String>, String> {
        match env(name).filter(|v| !v.is_empty()) {
            Some(v) => v
                .into_string()
                .map(Some)
                .map_err(|_| format!("{name} is not UTF-8 text")),
            None => Ok(None),
        }
    };
    if words.is_empty() {
        let drain_timeout = match drain_timeout {
            Some(limit) => limit,
            None => match env_text(DRAIN_TIMEOUT_VAR)? {
                Some(secs) => parse_drain_timeout(&secs)
                    .ok_or_else(|| format!("{DRAIN_TIMEOUT_VAR} needs a number"))?,
                None => DEFAULT_DRAIN_TIMEOUT,
            },
        };
        let max_branch_bytes = match max_branch_bytes {
            Some(limit) => limit,
            None => match env_text(MAX_BRANCH_BYTES_VAR)? {
                Some(bytes) => parse_max_branch_bytes(&bytes).ok_or_else(|| {
                    format!("{MAX_BRANCH_BYTES_VAR} needs a whole number of bytes")
                })?,
                None => None,
            },
        };
        let max_query_memory_mb = match max_query_memory_mb {
            Some(limit) => limit,
            None => match env_text(MAX_QUERY_MEMORY_MB_VAR)? {
                Some(mb) => parse_optional_mb(&mb).ok_or_else(|| {
                    format!("{MAX_QUERY_MEMORY_MB_VAR} needs a whole number of MiB")
                })?,
                None => Some(default_max_query_memory_mb()),
            },
        };
        let standard_branch_work_mem_mb = match standard_branch_work_mem_mb {
            Some(limit) => limit,
            None => match env_text(STANDARD_BRANCH_WORK_MEM_MB_VAR)? {
                Some(mb) => parse_optional_mb(&mb).ok_or_else(|| {
                    format!("{STANDARD_BRANCH_WORK_MEM_MB_VAR} needs a whole number of MiB")
                })?,
                None => None,
            },
        };
        let standard_branch_statement_timeout_ms = match standard_branch_statement_timeout_ms {
            Some(limit) => limit,
            None => match env_text(STANDARD_BRANCH_STATEMENT_TIMEOUT_MS_VAR)? {
                Some(ms) => parse_optional_ms(&ms).ok_or_else(|| {
                    format!(
                        "{STANDARD_BRANCH_STATEMENT_TIMEOUT_MS_VAR} needs a whole number of milliseconds"
                    )
                })?,
                None => None,
            },
        };
        let standard_branch_idle_in_tx_timeout_ms = match standard_branch_idle_in_tx_timeout_ms {
            Some(limit) => limit,
            None => match env_text(STANDARD_BRANCH_IDLE_IN_TX_TIMEOUT_MS_VAR)? {
                Some(ms) => parse_optional_ms(&ms).ok_or_else(|| {
                    format!(
                        "{STANDARD_BRANCH_IDLE_IN_TX_TIMEOUT_MS_VAR} needs a whole number of milliseconds"
                    )
                })?,
                None => None,
            },
        };
        let standard_branch_transaction_timeout_ms = match standard_branch_transaction_timeout_ms {
            Some(limit) => limit,
            None => match env_text(STANDARD_BRANCH_TRANSACTION_TIMEOUT_MS_VAR)? {
                Some(ms) => parse_optional_ms(&ms).ok_or_else(|| {
                    format!(
                        "{STANDARD_BRANCH_TRANSACTION_TIMEOUT_MS_VAR} needs a whole number of milliseconds"
                    )
                })?,
                None => None,
            },
        };
        let standard_branch_max_concurrent_queries = match standard_branch_max_concurrent_queries {
            Some(limit) => limit,
            None => match env_text(STANDARD_BRANCH_MAX_CONCURRENT_QUERIES_VAR)? {
                Some(n) => parse_positive_usize(&n).ok_or_else(|| {
                    format!(
                        "{STANDARD_BRANCH_MAX_CONCURRENT_QUERIES_VAR} needs a positive whole number"
                    )
                })?,
                None => DEFAULT_MAX_ACTIVE_QUERIES_PER_STANDARD_BRANCH,
            },
        };
        let post_clone_sql_file = match post_clone_sql_file {
            Some(path) => Some(path),
            None => env(POST_CLONE_SQL_FILE_VAR)
                .filter(|v| !v.is_empty())
                .map(PathBuf::from),
        };
        let tls = match (cert, key) {
            (Some(c), Some(k)) => Some((c, k)),
            (None, None) => None,
            _ => return Err("--tls-cert and --tls-key must be given together".into()),
        };
        let http_listen = match http_listen {
            Some(addr) => Some(addr),
            None => match env_text(HTTP_LISTEN_VAR)? {
                Some(raw) => Some(
                    raw.parse()
                        .map_err(|_| format!("invalid {HTTP_LISTEN_VAR} address: {raw}"))?,
                ),
                None => None,
            },
        };
        let admin_token = env_text(ADMIN_TOKEN_VAR)?;

        let ha_node_id = match ha_node_id {
            Some(v) => Some(v),
            None => env_text(HA_NODE_ID_VAR)?,
        };
        let ha_cluster_id = match ha_cluster_id {
            Some(v) => Some(v),
            None => env_text(HA_CLUSTER_ID_VAR)?,
        };
        let ha_config_store = match ha_config_store {
            Some(v) => Some(v),
            None => env_text(HA_CONFIG_STORE_VAR)?,
        };
        let ha_role_env = env_text(HA_ROLE_VAR)?;
        let ha_repl_listen_env = env_text(HA_REPL_LISTEN_VAR)?;
        let ha_advertise_pg = match ha_advertise_pg {
            Some(v) => Some(v),
            None => env_text(HA_ADVERTISE_PG_VAR)?,
        };
        let ha_advertise_repl = match ha_advertise_repl {
            Some(v) => Some(v),
            None => env_text(HA_ADVERTISE_REPL_VAR)?,
        };
        let ha_sync_mode_env = env_text(HA_SYNC_MODE_VAR)?;
        let ha_sync_standbys_env = env_text(HA_SYNC_STANDBYS_VAR)?;

        let any_ha = ha_node_id.is_some()
            || ha_cluster_id.is_some()
            || ha_config_store.is_some()
            || ha_role.is_some()
            || ha_role_env.is_some()
            || ha_repl_listen.is_some()
            || ha_repl_listen_env.is_some()
            || ha_advertise_pg.is_some()
            || ha_advertise_repl.is_some()
            || ha_sync_mode.is_some()
            || ha_sync_mode_env.is_some()
            || ha_sync_standbys.is_some()
            || ha_sync_standbys_env.is_some();

        let ha = if any_ha {
            let node_id =
                ha_node_id.ok_or("HA mode requires --ha-node-id (or KVIST_HA_NODE_ID)")?;
            let cluster_id =
                ha_cluster_id.ok_or("HA mode requires --ha-cluster-id (or KVIST_HA_CLUSTER_ID)")?;
            let config_store = ha_config_store
                .ok_or("HA mode requires --ha-config-store (or KVIST_HA_CONFIG_STORE)")?;
            if !(config_store.starts_with("file://")
                || config_store.starts_with("s3://")
                || config_store.starts_with("http://")
                || config_store.starts_with("https://"))
            {
                return Err(
                    "--ha-config-store must start with file://, s3://, http://, or https://".into(),
                );
            }
            let role = match ha_role {
                Some(r) => r,
                None => match ha_role_env {
                    Some(raw) => parse_ha_role(&raw)?,
                    None => HaInitialRole::Auto,
                },
            };
            let repl_listen = match ha_repl_listen {
                Some(addr) => addr,
                None => match ha_repl_listen_env {
                    Some(raw) => raw
                        .parse()
                        .map_err(|_| format!("invalid {HA_REPL_LISTEN_VAR} address: {raw}"))?,
                    None => SocketAddr::from(([127, 0, 0, 1], 5433)),
                },
            };
            let sync_mode = match ha_sync_mode {
                Some(m) => m,
                None => match ha_sync_mode_env {
                    Some(raw) => parse_ha_sync_mode(&raw)?,
                    None => HaSyncMode::S3WalFallback,
                },
            };
            let sync_standbys = match ha_sync_standbys {
                Some(list) => list,
                None => ha_sync_standbys_env
                    .as_deref()
                    .map(parse_ha_standbys)
                    .unwrap_or_default(),
            };
            let repl_secret = env_text(HA_REPL_SECRET_VAR)?.unwrap_or_default();
            if !repl_listen.ip().is_loopback() && repl_secret.is_empty() {
                return Err(format!(
                    "non-loopback --ha-repl-listen ({repl_listen}) requires {HA_REPL_SECRET_VAR}"
                ));
            }
            let first_env = |names: &[&str]| -> Result<Option<String>, String> {
                for name in names {
                    if let Some(v) = env_text(name)? {
                        return Ok(Some(v));
                    }
                }
                Ok(None)
            };
            let s3_endpoint = first_env(&["KVIST_S3_ENDPOINT", "S3_ENDPOINT", "AWS_ENDPOINT_URL"])?;
            let s3_region = first_env(&["KVIST_S3_REGION", "S3_REGION", "AWS_REGION"])?
                .unwrap_or_else(|| "us-east-1".to_string());
            let s3_access_key_id = first_env(&[
                "KVIST_S3_ACCESS_KEY_ID",
                "S3_ACCESS_KEY_ID",
                "AWS_ACCESS_KEY_ID",
            ])?;
            let s3_secret_access_key = first_env(&[
                "KVIST_S3_SECRET_ACCESS_KEY",
                "S3_SECRET_ACCESS_KEY",
                "AWS_SECRET_ACCESS_KEY",
            ])?;

            Some(Box::new(HaServeOptions {
                node_id,
                cluster_id,
                config_store,
                role,
                repl_listen,
                advertise_pg: ha_advertise_pg,
                advertise_repl: ha_advertise_repl,
                sync_mode,
                sync_standbys,
                repl_secret,
                s3_endpoint,
                s3_region,
                s3_access_key_id,
                s3_secret_access_key,
            }))
        } else {
            None
        };

        if ha.is_some() && post_clone_sql_file.is_some() {
            return Err(
                "--post-clone-sql-file (or KVIST_POST_CLONE_SQL_FILE) is not supported with HA mode"
                    .into(),
            );
        }

        return Ok(Command::Serve(ServeOptions {
            data_dir: data_dir.unwrap_or_else(|| default_data_dir(env("HOME"))),
            listen: listen.unwrap_or_else(|| SocketAddr::from(([127, 0, 0, 1], 5432))),
            no_password: has("--no-password"),
            tls,
            retention: retention.unwrap_or(Some(Duration::from_secs(168 * 3600))),
            drain_timeout,
            max_branch_bytes,
            max_query_memory_mb,
            standard_branch_work_mem_mb,
            standard_branch_statement_timeout_ms,
            standard_branch_idle_in_tx_timeout_ms,
            standard_branch_transaction_timeout_ms,
            standard_branch_max_concurrent_queries,
            post_clone_sql_file,
            http_listen,
            admin_token,
            ha,
        }));
    }
    if words == ["verify"] {
        let data_dir = data_dir
            .or_else(|| {
                env("KVIST_DATA_DIR")
                    .filter(|v| !v.is_empty())
                    .map(PathBuf::from)
            })
            .unwrap_or_else(|| default_data_dir(env("HOME")));
        return Ok(Command::Verify {
            data_dir,
            json: has("--json"),
        });
    }
    if let ["ha", subcommand] = words[..] {
        let url = match url {
            Some(u) => u,
            None => env_text(HA_URL_VAR)?
                .ok_or_else(|| format!("ha {subcommand} needs --url or {HA_URL_VAR}"))?,
        };
        let action = match subcommand {
            "status" => HaAction::Status,
            "step-down" => {
                let token = match token {
                    Some(t) => Some(t),
                    None => env_text(ADMIN_TOKEN_VAR)?,
                };
                HaAction::StepDown { token, timeout }
            }
            "promote" => {
                let token = match token {
                    Some(t) => Some(t),
                    None => env_text(ADMIN_TOKEN_VAR)?,
                };
                HaAction::Promote {
                    token,
                    force: has("--force"),
                }
            }
            _ => unreachable!("validated above"),
        };
        return Ok(Command::Ha(HaCommand {
            url,
            json: has("--json"),
            action,
        }));
    }

    if data_dir.is_some() && url.is_some() {
        return Err("use either --data-dir or --url".into());
    }
    let import = match words[..] {
        ["import", file] => Some(ImportOptions {
            file: (file != "-").then(|| PathBuf::from(file)),
            strict: has("--strict"),
        }),
        _ => None,
    };
    if let Some(options) = &import {
        if options.strict && has("--pg-dump") {
            return Err("use either --pg-dump or --strict".into());
        }
        let is_database = |url: &String| {
            let scheme = url.split_once("://").map(|(scheme, _)| scheme);
            matches!(scheme, Some("postgres" | "postgresql"))
        };
        if let Some(url) = url.take_if(|url| is_database(url)) {
            if branch.is_some() || api_key.is_some() || project.is_some() {
                return Err(
                    "a connection string has a branch already; leave out --branch, --api-key \
                     and --project"
                        .into(),
                );
            }
            return Ok(Command::Import {
                target: ImportTarget::Url(url),
                json: has("--json"),
                options: options.clone(),
            });
        }
        if branch.is_none() {
            branch = env_text("KVIST_BRANCH")?;
        }
    }
    // An option wins over the environment.
    if url.is_none() && data_dir.is_none() {
        url = env_text("KVIST_URL")?;
    }
    let target = match url {
        Some(url) => Target::Remote {
            url,
            api_key: match api_key {
                Some(key) => Some(key),
                None => env_text("KVIST_API_KEY")?,
            },
            project: match project {
                Some(project) => Some(project),
                None => env_text("KVIST_PROJECT")?,
            },
        },
        None if api_key.is_some() || project.is_some() => {
            return Err("--api-key and --project need --url or KVIST_URL".into());
        }
        None => Target::Local {
            data_dir: data_dir.unwrap_or_else(|| default_data_dir(env("HOME"))),
        },
    };
    if let Some(options) = import {
        return Ok(Command::Import {
            target: ImportTarget::Branch {
                server: target,
                branch,
            },
            json: has("--json"),
            options,
        });
    }
    Ok(match action {
        Some(action) => Command::Branch {
            target,
            json: has("--json"),
            action,
        },
        None => Command::Mcp(target),
    })
}

#[cfg(test)]
mod tests {
    use super::*;

    fn parse_with(s: &str, vars: &[(&str, &str)]) -> Result<Command, String> {
        parse_args(s.split_whitespace().map(OsString::from), |name| {
            let found = vars.iter().find(|(n, _)| *n == name);
            found.map(|(_, v)| OsString::from(v))
        })
    }

    fn parse(s: &str) -> Result<Command, String> {
        parse_with(s, &[])
    }

    #[test]
    fn parses_branch_commands_and_rejects_mistakes() {
        assert!(matches!(
            parse("branch create a --from b --at -5m --ttl 2h"),
            Ok(Command::Branch {
                json: false,
                action: Action::Create {
                    name,
                    from,
                    at,
                    ttl,
                    mask: None,
                },
                ..
            }) if name == "a"
                && from.as_deref() == Some("b")
                && at.as_deref() == Some("-5m")
                && ttl == Some(Duration::from_secs(7200))
        ));
        assert!(matches!(
            parse("--listen 127.0.0.1:5433 --retention-hours 2 --tls-cert c --tls-key k"),
            Ok(Command::Serve(o)) if o.listen.port() == 5433
                && !o.no_password
                && o.tls.is_some()
                && o.retention == Some(Duration::from_secs(7200))
                && o.drain_timeout == DEFAULT_DRAIN_TIMEOUT
        ));
        let drain_timeout = |s: &str, var: &str| match parse_with(s, &[(DRAIN_TIMEOUT_VAR, var)]) {
            Ok(Command::Serve(o)) => Ok(o.drain_timeout.as_millis()),
            other => Err(format!("{other:?}")),
        };
        assert_eq!(drain_timeout("", "7"), Ok(7000));
        assert_eq!(drain_timeout("--drain-timeout-secs 0.5", "7"), Ok(500));
        assert!(drain_timeout("", "soon").is_err());
        let max_bytes = |s: &str, var: &str| match parse_with(s, &[(MAX_BRANCH_BYTES_VAR, var)]) {
            Ok(Command::Serve(o)) => Ok(o.max_branch_bytes),
            other => Err(format!("{other:?}")),
        };
        assert_eq!(max_bytes("", "262144"), Ok(Some(262_144)));
        assert_eq!(
            max_bytes("--max-branch-bytes 65536", "262144"),
            Ok(Some(65_536))
        );
        assert_eq!(max_bytes("--max-branch-bytes 0", "262144"), Ok(None));
        assert_eq!(max_bytes("", "0"), Ok(None));
        assert!(max_bytes("", "nope").is_err());
        assert!(matches!(
            parse("branch diff a --base b --samples 9 --json"),
            Ok(Command::Branch {
                json: true,
                action: Action::Diff { name, base, samples: Some(9), sql: false, two_way: false },
                ..
            }) if name == "a" && base.as_deref() == Some("b")
        ));
        assert!(matches!(
            parse("branch diff a --sql --two-way --base b --json"),
            Ok(Command::Branch {
                json: true,
                action: Action::Diff { name, base, samples: None, sql: true, two_way: true },
                ..
            }) if name == "a" && base.as_deref() == Some("b")
        ));
        assert!(matches!(
            parse("branch reset a --from dev -- npm run migrate --flag"),
            Ok(Command::Branch {
                json: false,
                action: Action::Reset { name, from, mask: None, exec: Some(cmd) },
                ..
            }) if name == "a"
                && from.as_deref() == Some("dev")
                && cmd.program == "npm"
                && cmd.args == ["run", "migrate", "--flag"]
        ));
        assert!(matches!(
            parse("branch reset a"),
            Ok(Command::Branch {
                json: false,
                action: Action::Reset { name, from: None, mask: None, exec: None },
                ..
            }) if name == "a"
        ));
        // Everything after `--` belongs to the command.
        assert!(matches!(
            parse("branch exec a --ephemeral -- psql --json -- x"),
            Ok(Command::Branch { json: false, action: Action::Exec(o), .. })
                if o.ephemeral && o.program == "psql" && o.args == ["--json", "--", "x"]
        ));
        for bad in [
            "branch",
            "branch create",
            "branch diff a --samples 101",
            "branch diff a --samples -1",
            "branch diff a --two-way",
            "branch diff a --sql --samples 1",
            "branch reset a --",
            "branch list --sql",
            "brnach list",
            "--password x",
            "--listen",
            "branch delete a --from b",
            "branch list --no-password",
            "branch list --retention-hours 5",
            "--retention-hours -1",
            "--drain-timeout-secs -1",
            "branch list --drain-timeout-secs 1",
            "--max-branch-bytes -1",
            "--max-branch-bytes abc",
            "branch list --max-branch-bytes 1024",
            "--tls-cert c",
            "--ttl 1h",
            "--json",
            "--url http://x",
            "branch create a --ttl 0m",
            "branch create a --ttl 5",
            "branch create a --ttl -5m",
            "branch create a --ttl 99999999999999999999d",
            "branch create a --ttl 9999999999999999999d",
            "branch create a --ttl é",
            "branch create a --ephemeral",
            "branch create a -- ls",
            "branch exec a",
            "branch exec a --",
            "branch exec a ls",
            "branch merge a",
            "branch list --url http://x --data-dir d",
            "branch list --api-key k",
            "mcp --json",
            "mcp x",
        ] {
            assert!(parse(bad).is_err(), "{bad} should be rejected");
        }
    }

    #[test]
    fn parses_sync() {
        let sync = |s: &str| match parse(s) {
            Ok(Command::Branch {
                action: Action::Sync(options),
                ..
            }) => options,
            other => panic!("{s}: {other:?}"),
        };
        let plain = sync("branch sync");
        assert_eq!((plain.name, plain.parent), (None, "main".into()));
        assert_eq!(plain.env_var, "DATABASE_URL");
        assert!(!plain.reset && !plain.status);
        let all = sync(
            "branch sync --name a/b --parent dev --ttl 2h --reset --env-file .env --env-var DB_1",
        );
        assert_eq!(all.name.as_deref(), Some("a/b"));
        assert_eq!((all.parent.as_str(), all.env_var.as_str()), ("dev", "DB_1"));
        assert_eq!(all.ttl, Some(Duration::from_secs(7200)));
        assert!(all.reset && all.env_file.is_some());
        for bad in [
            "branch sync a",
            "branch sync --from a",
            "branch sync --status --reset",
            "branch sync --status --ttl 1h",
            "branch sync --env-var A",
            "branch sync --env-file .env --env-var 1A",
            "branch sync --env-file .env --env-var A=B",
            "branch sync --env-file .env --env-var KVIST_BRANCH",
            "branch sync --strict",
            "branch create a --reset",
        ] {
            assert!(parse(bad).is_err(), "{bad} should be rejected");
        }
    }

    #[test]
    fn parses_import() {
        let vars = [("KVIST_BRANCH", "env"), ("KVIST_URL", "http://env")];
        let import = |s: &str| match parse_with(s, &vars) {
            Ok(Command::Import {
                target, options, ..
            }) => (target, options),
            other => panic!("{s}: {other:?}"),
        };
        let (target, options) = import("import dump.sql");
        assert!(matches!(
            target,
            ImportTarget::Branch { server: Target::Remote { .. }, branch: Some(b) } if b == "env"
        ));
        assert_eq!(options.file, Some("dump.sql".into()));
        assert!(!options.strict);
        let (target, options) = import("import - --strict --branch dev --data-dir d");
        assert!(matches!(
            target,
            ImportTarget::Branch { server: Target::Local { .. }, branch: Some(b) } if b == "dev"
        ));
        assert!(options.file.is_none() && options.strict);
        let (target, _) = import("import - --pg-dump --url postgresql://u:hunter2@h/d");
        assert!(matches!(&target, ImportTarget::Url(url) if url.ends_with("/d")));
        assert!(!format!("{target:?}").contains("hunter2"));
        for bad in [
            "import",
            "import a b",
            "import a --pg-dump --strict",
            "import a --url postgres://h/d --branch b",
            "import a --url postgres://h/d --api-key k",
            "import a --url postgres://h/d --data-dir d",
            "import a --ttl 1h",
            "branch list --url http://h --branch b",
        ] {
            assert!(parse(bad).is_err(), "{bad} should be rejected");
        }
    }

    #[test]
    fn options_win_over_the_environment() {
        let vars = [
            ("KVIST_URL", "http://env"),
            ("KVIST_API_KEY", "env-key"),
            ("KVIST_PROJECT", "env-project"),
        ];
        let target = |s: &str| match parse_with(s, &vars) {
            Ok(Command::Branch { target, .. } | Command::Mcp(target)) => target,
            other => panic!("{s}: {other:?}"),
        };
        assert!(matches!(
            target("mcp"),
            Target::Remote { url, api_key, project } if url == "http://env"
                && api_key.as_deref() == Some("env-key")
                && project.as_deref() == Some("env-project")
        ));
        assert!(matches!(
            target("branch list --url http://x --api-key k --project p"),
            Target::Remote { url, api_key, project } if url == "http://x"
                && api_key.as_deref() == Some("k")
                && project.as_deref() == Some("p")
        ));
        assert!(matches!(
            target("branch list --data-dir d"),
            Target::Local { data_dir } if data_dir.as_os_str() == "d"
        ));
        // The variables are for clients. They must not affect starting a server.
        assert!(matches!(parse_with("", &vars), Ok(Command::Serve(_))));
    }

    #[test]
    fn parses_version_flags() {
        assert!(matches!(parse("-V"), Ok(Command::Version)));
        assert!(matches!(parse("--version"), Ok(Command::Version)));
        // Version flags after `--` belong to the child command.
        assert!(matches!(
            parse("branch exec a -- psql --version"),
            Ok(Command::Branch {
                action: Action::Exec(o),
                ..
            }) if o.program == "psql" && o.args == ["--version"]
        ));
        for bad in [
            "--version extra",
            "--version --json",
            "-V --listen 127.0.0.1:5432",
            "branch list --version",
            "--version --",
        ] {
            assert!(parse(bad).is_err(), "{bad} should be rejected");
        }
    }

    #[test]
    fn parses_verify() {
        assert!(matches!(
            parse("verify --data-dir /tmp/kv --json"),
            Ok(Command::Verify { data_dir, json: true }) if data_dir.as_os_str() == "/tmp/kv"
        ));
        assert!(matches!(
            parse_with("verify", &[("KVIST_DATA_DIR", "/env/kv")]),
            Ok(Command::Verify { data_dir, json: false }) if data_dir.as_os_str() == "/env/kv"
        ));
        assert!(matches!(
            parse_with(
                "verify --data-dir /cli/kv",
                &[("KVIST_DATA_DIR", "/env/kv"), ("KVIST_URL", "http://env")]
            ),
            Ok(Command::Verify { data_dir, json: false }) if data_dir.as_os_str() == "/cli/kv"
        ));
        for bad in [
            "verify extra",
            "verify --url http://x",
            "verify --from main",
            "verify --no-password",
        ] {
            assert!(parse(bad).is_err(), "{bad} should be rejected");
        }
    }

    #[test]
    fn parses_ha_and_http_serve_options() {
        let Ok(Command::Serve(opts)) = parse(
            "--listen 127.0.0.1:5432 --http-listen 127.0.0.1:8080 \
             --ha-node-id node-a --ha-cluster-id prod --ha-config-store file:///tmp/ha \
             --ha-role primary --ha-repl-listen 127.0.0.1:5433 \
             --ha-advertise-pg 10.0.0.1:5432 --ha-advertise-repl 10.0.0.1:5433 \
             --ha-sync-mode strict --ha-sync-standbys node-b,node-c",
        ) else {
            panic!("expected Serve command");
        };
        assert_eq!(opts.http_listen, Some("127.0.0.1:8080".parse().unwrap()));
        let ha = opts.ha.expect("expected HA options");
        assert_eq!(ha.node_id, "node-a");
        assert_eq!(ha.cluster_id, "prod");
        assert_eq!(ha.config_store, "file:///tmp/ha");
        assert_eq!(ha.role, HaInitialRole::Primary);
        assert_eq!(ha.repl_listen, "127.0.0.1:5433".parse().unwrap());
        assert_eq!(ha.advertise_pg.as_deref(), Some("10.0.0.1:5432"));
        assert_eq!(ha.advertise_repl.as_deref(), Some("10.0.0.1:5433"));
        assert_eq!(ha.sync_mode, HaSyncMode::Strict);
        assert_eq!(ha.sync_standbys, vec!["node-b", "node-c"]);

        // Env vars work too, and CLI flags override env vars.
        let vars = [
            (HTTP_LISTEN_VAR, "127.0.0.1:8081"),
            (ADMIN_TOKEN_VAR, "secret-admin"),
            (HA_NODE_ID_VAR, "env-node"),
            (HA_CLUSTER_ID_VAR, "env-cluster"),
            (HA_CONFIG_STORE_VAR, "s3://my-bucket/prefix"),
            (HA_ROLE_VAR, "standby"),
            (HA_REPL_LISTEN_VAR, "127.0.0.1:5444"),
            (HA_SYNC_MODE_VAR, "async"),
            (HA_SYNC_STANDBYS_VAR, "node-b"),
            (HA_REPL_SECRET_VAR, "repl-secret"),
        ];
        let Ok(Command::Serve(opts)) = parse_with("--ha-node-id cli-node", &vars) else {
            panic!("expected Serve from env");
        };
        assert_eq!(opts.http_listen, Some("127.0.0.1:8081".parse().unwrap()));
        assert_eq!(opts.admin_token.as_deref(), Some("secret-admin"));
        assert!(!format!("{opts:?}").contains("secret-admin"));
        let ha = opts.ha.expect("expected HA from env");
        assert_eq!(ha.node_id, "cli-node");
        assert_eq!(ha.cluster_id, "env-cluster");
        assert_eq!(ha.role, HaInitialRole::Standby);
        assert_eq!(ha.sync_mode, HaSyncMode::Async);
        assert_eq!(ha.repl_secret, "repl-secret");
        assert!(!format!("{ha:?}").contains("repl-secret"));

        // Standalone default keeps ha = None and http_listen = None.
        let Ok(Command::Serve(plain)) = parse("") else {
            panic!("expected standalone Serve");
        };
        assert!(plain.ha.is_none());
        assert!(plain.http_listen.is_none());

        // Missing required HA fields or invalid values fail cleanly.
        for bad in [
            "--ha-node-id node-a",
            "--ha-node-id node-a --ha-cluster-id prod",
            "--ha-node-id node-a --ha-cluster-id prod --ha-config-store ftp://bad",
            "--ha-node-id node-a --ha-cluster-id prod --ha-config-store file:///tmp/ha --ha-role leader",
            "--ha-node-id node-a --ha-cluster-id prod --ha-config-store file:///tmp/ha --ha-sync-mode bogus",
            "--ha-node-id node-a --ha-cluster-id prod --ha-config-store file:///tmp/ha --ha-repl-listen 0.0.0.0:5433",
            "--http-listen not-an-addr",
            "branch list --ha-node-id node-a",
            "branch list --http-listen 127.0.0.1:8080",
        ] {
            assert!(parse(bad).is_err(), "{bad} should be rejected");
        }
    }

    #[test]
    fn parses_ha_cli_subcommands_and_rejects_mistakes() {
        // --help works on `ha` and all its subcommands.
        for help_cmd in [
            "ha --help",
            "ha status --help",
            "ha step-down -h",
            "ha promote --help",
        ] {
            assert!(matches!(parse(help_cmd), Ok(Command::Help)), "{help_cmd}");
        }

        // `ha status` with explicit --url and --json.
        let Ok(Command::Ha(cmd)) = parse("ha status --url http://127.0.0.1:8080 --json") else {
            panic!("expected Ha status command");
        };
        assert_eq!(cmd.url, "http://127.0.0.1:8080");
        assert!(cmd.json);
        assert!(matches!(cmd.action, HaAction::Status));

        // `ha status` falls back to KVIST_HA_URL, and CLI --url wins over env.
        let Ok(Command::Ha(cmd)) = parse_with("ha status", &[(HA_URL_VAR, "http://10.0.0.1:8080")])
        else {
            panic!("expected Ha status from KVIST_HA_URL");
        };
        assert_eq!(cmd.url, "http://10.0.0.1:8080");
        assert!(!cmd.json);

        let Ok(Command::Ha(cmd)) = parse_with(
            "ha status --url http://10.0.0.2:8080",
            &[(HA_URL_VAR, "http://10.0.0.1:8080")],
        ) else {
            panic!("expected Ha status with CLI override");
        };
        assert_eq!(cmd.url, "http://10.0.0.2:8080");

        // `ha step-down` with --token, --timeout, --json and secret-safe Debug.
        let Ok(Command::Ha(cmd)) = parse(
            "ha step-down --url http://127.0.0.1:8080 --token s3cr3t-step --timeout 12.5 --json",
        ) else {
            panic!("expected Ha step-down command");
        };
        assert!(cmd.json);
        assert!(
            !format!("{cmd:?}").contains("s3cr3t-step"),
            "Debug must not leak token: {cmd:?}"
        );
        assert!(matches!(
            cmd.action,
            HaAction::StepDown { token: Some(ref t), timeout: Some(d) }
                if t == "s3cr3t-step" && d == Duration::from_millis(12_500)
        ));

        // `ha step-down` falls back to KVIST_ADMIN_TOKEN and KVIST_HA_URL.
        let Ok(Command::Ha(cmd)) = parse_with(
            "ha step-down",
            &[
                (HA_URL_VAR, "http://127.0.0.1:8080"),
                (ADMIN_TOKEN_VAR, "env-admin-tok"),
            ],
        ) else {
            panic!("expected Ha step-down from env");
        };
        assert!(!format!("{cmd:?}").contains("env-admin-tok"));
        assert!(matches!(
            cmd.action,
            HaAction::StepDown { token: Some(ref t), timeout: None } if t == "env-admin-tok"
        ));

        // `ha promote` with --force and CLI --token overriding KVIST_ADMIN_TOKEN.
        let Ok(Command::Ha(cmd)) = parse_with(
            "ha promote --url http://127.0.0.1:8081 --token cli-tok --force",
            &[(ADMIN_TOKEN_VAR, "env-tok")],
        ) else {
            panic!("expected Ha promote command");
        };
        assert!(!cmd.json);
        assert!(!format!("{cmd:?}").contains("cli-tok"));
        assert!(matches!(
            cmd.action,
            HaAction::Promote { token: Some(ref t), force: true } if t == "cli-tok"
        ));

        // `ha promote` without --token or env leaves token None (server enforces 401/403).
        let Ok(Command::Ha(cmd)) = parse("ha promote --url http://127.0.0.1:8081") else {
            panic!("expected Ha promote without token");
        };
        assert!(matches!(
            cmd.action,
            HaAction::Promote {
                token: None,
                force: false
            }
        ));

        // KVIST_URL (dashboard) must NOT silently act as KVIST_HA_URL.
        assert!(parse_with("ha status", &[("KVIST_URL", "http://127.0.0.1:3000")]).is_err());

        // Invalid invocations, missing --url, unknown flags, wrong subcommand options.
        for bad in [
            "ha",
            "ha bogus",
            "ha status",
            "ha step-down",
            "ha promote",
            "ha status extra --url http://127.0.0.1:8080",
            "ha status --url http://127.0.0.1:8080 --token t",
            "ha status --url http://127.0.0.1:8080 --timeout 5",
            "ha status --url http://127.0.0.1:8080 --force",
            "ha status --url http://127.0.0.1:8080 --data-dir /tmp/d",
            "ha status --url http://127.0.0.1:8080 --api-key k",
            "ha status --url http://127.0.0.1:8080 --unknown",
            "ha step-down --url http://127.0.0.1:8080 --force",
            "ha step-down --url http://127.0.0.1:8080 --timeout 0",
            "ha step-down --url http://127.0.0.1:8080 --timeout -5",
            "ha step-down --url http://127.0.0.1:8080 --timeout abc",
            "ha step-down --url http://127.0.0.1:8080 --timeout NaN",
            "ha step-down --url http://127.0.0.1:8080 --timeout inf",
            "ha step-down --url http://127.0.0.1:8080 --token",
            "ha promote --url http://127.0.0.1:8080 --timeout 5",
            "ha promote --url http://127.0.0.1:8080 --data-dir /tmp/d",
            "branch list --force",
            "branch list --token t",
            "branch list --timeout 5",
            "--force",
            "--token t",
            "--timeout 5",
        ] {
            assert!(parse(bad).is_err(), "{bad} should be rejected");
        }

        // Empty --token / --url arguments fail cleanly.
        assert!(
            parse_args(
                [
                    "ha",
                    "step-down",
                    "--url",
                    "http://127.0.0.1:8080",
                    "--token",
                    ""
                ]
                .into_iter()
                .map(OsString::from),
                |_| None,
            )
            .is_err()
        );
    }

    #[test]
    fn parses_post_clone_masking_options() {
        let Ok(Command::Serve(opts)) = parse("--post-clone-sql-file /etc/kvist/mask.sql") else {
            panic!("expected Serve with post-clone-sql-file");
        };
        assert_eq!(
            opts.post_clone_sql_file,
            Some(PathBuf::from("/etc/kvist/mask.sql"))
        );

        let Ok(Command::Serve(opts)) =
            parse_with("", &[(POST_CLONE_SQL_FILE_VAR, "/env/mask.sql")])
        else {
            panic!("expected Serve with KVIST_POST_CLONE_SQL_FILE");
        };
        assert_eq!(
            opts.post_clone_sql_file,
            Some(PathBuf::from("/env/mask.sql"))
        );

        // CLI flag overrides env var.
        let Ok(Command::Serve(opts)) = parse_with(
            "--post-clone-sql-file /cli/mask.sql",
            &[(POST_CLONE_SQL_FILE_VAR, "/env/mask.sql")],
        ) else {
            panic!("expected Serve with CLI override");
        };
        assert_eq!(
            opts.post_clone_sql_file,
            Some(PathBuf::from("/cli/mask.sql"))
        );

        // Branch create with --mask-sql (with spaces in SQL).
        let create_sql = parse_args(
            [
                "branch",
                "create",
                "dev",
                "--mask-sql",
                "UPDATE users SET email = 'x@example.com';",
            ]
            .into_iter()
            .map(OsString::from),
            |_| None,
        );
        assert!(matches!(
            create_sql,
            Ok(Command::Branch {
                action: Action::Create {
                    name,
                    mask: Some(MaskHook::Sql(sql)),
                    ..
                },
                ..
            }) if name == "dev" && sql == "UPDATE users SET email = 'x@example.com';"
        ));

        // Branch create with --mask-file.
        assert!(matches!(
            parse("branch create dev --mask-file mask.sql"),
            Ok(Command::Branch {
                action: Action::Create {
                    name,
                    mask: Some(MaskHook::File(path)),
                    ..
                },
                ..
            }) if name == "dev" && path == std::path::Path::new("mask.sql")
        ));

        // Branch reset with --mask-file and post-reset command.
        assert!(matches!(
            parse("branch reset dev --from main --mask-file mask.sql -- echo ok"),
            Ok(Command::Branch {
                action: Action::Reset {
                    name,
                    from: Some(from),
                    mask: Some(MaskHook::File(path)),
                    exec: Some(cmd),
                },
                ..
            }) if name == "dev"
                && from == "main"
                && path == std::path::Path::new("mask.sql")
                && cmd.program == "echo"
        ));

        // Reject mutually exclusive --mask-sql and --mask-file, empty values, or wrong subcommands.
        for bad in [
            "branch create dev --mask-sql SELECT --mask-file mask.sql",
            "branch reset dev --mask-sql SELECT --mask-file mask.sql",
            "branch list --mask-sql SELECT",
            "branch delete dev --mask-file mask.sql",
            "branch create dev --post-clone-sql-file mask.sql",
            "--mask-sql SELECT",
            "--mask-file mask.sql",
            "--post-clone-sql-file",
            "--ha-node-id node-a --ha-cluster-id prod --ha-config-store file:///tmp/ha --post-clone-sql-file mask.sql",
            "branch create dev --mask-sql",
            "branch create dev --mask-file",
        ] {
            assert!(parse(bad).is_err(), "{bad} should be rejected");
        }
        assert!(
            parse_args(
                ["branch", "create", "dev", "--mask-sql", "   "]
                    .into_iter()
                    .map(OsString::from),
                |_| None,
            )
            .is_err()
        );
        assert!(
            parse_args(
                ["--post-clone-sql-file", ""]
                    .into_iter()
                    .map(OsString::from),
                |_| None,
            )
            .is_err()
        );
    }

    #[test]
    fn parses_qos_isolation_options_and_defaults() {
        // Default values when nothing is set: container-aware non-zero query memory cap,
        // unlimited standard ceilings, and default concurrency of 4.
        let Ok(Command::Serve(defaults)) = parse("") else {
            panic!("expected default Serve");
        };
        assert_eq!(
            defaults.max_query_memory_mb,
            Some(default_max_query_memory_mb())
        );
        assert!(
            (256..=1024).contains(&defaults.max_query_memory_mb.unwrap()),
            "default query memory cap should be within 256..=1024 MiB, got {:?}",
            defaults.max_query_memory_mb
        );
        assert_eq!(defaults.standard_branch_work_mem_mb, None);
        assert_eq!(defaults.standard_branch_statement_timeout_ms, None);
        assert_eq!(defaults.standard_branch_idle_in_tx_timeout_ms, None);
        assert_eq!(defaults.standard_branch_transaction_timeout_ms, None);
        assert_eq!(
            defaults.standard_branch_max_concurrent_queries,
            DEFAULT_MAX_ACTIVE_QUERIES_PER_STANDARD_BRANCH
        );

        // Container-aware default heuristic clamps properly and falls back to 512 MiB.
        assert_eq!(default_max_query_memory_mb_for(None), 512);
        assert_eq!(default_max_query_memory_mb_for(Some(0)), 512);
        assert_eq!(
            default_max_query_memory_mb_for(Some(512 * 1024 * 1024)),
            256
        );
        assert_eq!(
            default_max_query_memory_mb_for(Some(2 * 1024 * 1024 * 1024)),
            512
        );
        assert_eq!(
            default_max_query_memory_mb_for(Some(16 * 1024 * 1024 * 1024)),
            1024
        );

        // Env vars populate all 6 isolation fields.
        let vars = [
            (MAX_QUERY_MEMORY_MB_VAR, "128"),
            (STANDARD_BRANCH_WORK_MEM_MB_VAR, "16"),
            (STANDARD_BRANCH_STATEMENT_TIMEOUT_MS_VAR, "5000"),
            (STANDARD_BRANCH_IDLE_IN_TX_TIMEOUT_MS_VAR, "15000"),
            (STANDARD_BRANCH_TRANSACTION_TIMEOUT_MS_VAR, "30000"),
            (STANDARD_BRANCH_MAX_CONCURRENT_QUERIES_VAR, "2"),
        ];
        let Ok(Command::Serve(from_env)) = parse_with("", &vars) else {
            panic!("expected Serve from env");
        };
        assert_eq!(from_env.max_query_memory_mb, Some(128));
        assert_eq!(from_env.standard_branch_work_mem_mb, Some(16));
        assert_eq!(from_env.standard_branch_statement_timeout_ms, Some(5_000));
        assert_eq!(from_env.standard_branch_idle_in_tx_timeout_ms, Some(15_000));
        assert_eq!(
            from_env.standard_branch_transaction_timeout_ms,
            Some(30_000)
        );
        assert_eq!(from_env.standard_branch_max_concurrent_queries, 2);

        let limits = from_env.standard_branch_limits();
        assert_eq!(limits.tier, BranchTier::Standard);
        assert_eq!(limits.max_work_mem_bytes, Some(16 * 1024 * 1024));
        assert_eq!(limits.max_statement_timeout, Some(Duration::from_secs(5)));
        assert_eq!(
            limits.max_idle_in_transaction_timeout,
            Some(Duration::from_secs(15))
        );
        assert_eq!(
            limits.max_transaction_timeout,
            Some(Duration::from_secs(30))
        );
        assert_eq!(
            from_env.global_memory_budget().limit_bytes(),
            128 * 1024 * 1024
        );
        assert_eq!(
            from_env
                .query_admission_config()
                .max_active_queries_per_standard_branch,
            2
        );

        // CLI flags override env vars, including `0` explicitly disabling caps.
        let Ok(Command::Serve(cli_override)) = parse_with(
            "--max-query-memory-mb 0 --standard-branch-work-mem-mb 0 \
             --standard-branch-statement-timeout-ms 250 \
             --standard-branch-idle-in-tx-timeout-ms 0 \
             --standard-branch-transaction-timeout-ms 1000 \
             --standard-branch-max-concurrent-queries 1",
            &vars,
        ) else {
            panic!("expected Serve with CLI overrides");
        };
        assert_eq!(cli_override.max_query_memory_mb, None);
        assert_eq!(cli_override.global_memory_budget().limit_bytes(), 0);
        assert_eq!(cli_override.standard_branch_work_mem_mb, None);
        assert_eq!(cli_override.standard_branch_statement_timeout_ms, Some(250));
        assert_eq!(cli_override.standard_branch_idle_in_tx_timeout_ms, None);
        assert_eq!(
            cli_override.standard_branch_transaction_timeout_ms,
            Some(1_000)
        );
        assert_eq!(cli_override.standard_branch_max_concurrent_queries, 1);

        // Env `0` explicitly sets unlimited query memory.
        let Ok(Command::Serve(env_zero)) = parse_with("", &[(MAX_QUERY_MEMORY_MB_VAR, "0")]) else {
            panic!("expected Serve with env 0");
        };
        assert_eq!(env_zero.max_query_memory_mb, None);
        assert_eq!(env_zero.global_memory_budget().limit_bytes(), 0);

        // Invalid values and wrong subcommands fail cleanly.
        for bad in [
            "--max-query-memory-mb -1",
            "--max-query-memory-mb abc",
            "--standard-branch-work-mem-mb -5",
            "--standard-branch-statement-timeout-ms nope",
            "--standard-branch-idle-in-tx-timeout-ms -1",
            "--standard-branch-transaction-timeout-ms nope",
            "--standard-branch-max-concurrent-queries 0",
            "--standard-branch-max-concurrent-queries -2",
            "--standard-branch-max-concurrent-queries abc",
            "branch list --max-query-memory-mb 64",
            "branch list --standard-branch-work-mem-mb 8",
            "branch list --standard-branch-statement-timeout-ms 100",
            "branch list --standard-branch-idle-in-tx-timeout-ms 100",
            "branch list --standard-branch-transaction-timeout-ms 100",
            "branch list --standard-branch-max-concurrent-queries 2",
        ] {
            assert!(parse(bad).is_err(), "{bad} should be rejected");
        }
        assert!(parse_with("", &[(MAX_QUERY_MEMORY_MB_VAR, "bad")]).is_err());
        assert!(parse_with("", &[(STANDARD_BRANCH_MAX_CONCURRENT_QUERIES_VAR, "0")]).is_err());
    }
}
