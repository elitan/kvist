use std::net::{AddrParseError, Ipv6Addr, SocketAddr};
use std::path::PathBuf;
use std::sync::Arc;
use std::time::Duration;

use kvist_db::cli::{
    DEFAULT_DRAIN_TIMEOUT, DRAIN_TIMEOUT_VAR, MAX_BRANCH_BYTES_VAR, parse_drain_timeout,
    parse_max_branch_bytes,
};
use kvist_db::{
    AdmissionConfig, BranchTier, DEFAULT_MAX_ACTIVE_QUERIES_PER_STANDARD_BRANCH,
    GlobalMemoryBudget, KvistDbManager, SessionLimits,
};
use kvist_proxy::{BranchRouteTable, ProxyTlsConfig};
use northstack::Realtime;
use sqlx::SqlitePool;

use crate::features::backups::BackupRuns;
use crate::lifecycle::ProjectLocks;

fn env_bool(key: &str, default: bool) -> bool {
    match std::env::var(key) {
        Ok(v) => matches!(
            v.trim().to_ascii_lowercase().as_str(),
            "1" | "true" | "yes" | "on"
        ),
        Err(_) => default,
    }
}

fn env_non_empty(key: &str) -> Option<String> {
    std::env::var(key)
        .ok()
        .map(|s| s.trim().to_string())
        .filter(|s| !s.is_empty())
}

fn env_first(keys: &[&str]) -> Option<String> {
    for key in keys {
        if let Some(val) = env_non_empty(key) {
            return Some(val);
        }
    }
    None
}

fn env_parsed<T: std::str::FromStr>(key: &str) -> Option<T> {
    let raw = env_non_empty(key)?;
    match raw.parse::<T>() {
        Ok(val) => Some(val),
        Err(_) => {
            tracing::warn!(env = key, value = %raw, "ignoring invalid numeric environment variable");
            None
        }
    }
}

fn env_port(key: &str) -> Option<u16> {
    let raw = env_non_empty(key)?;
    match raw.parse::<u16>() {
        Ok(port) if port > 0 => Some(port),
        _ => {
            tracing::warn!(
                env = key,
                value = %raw,
                "ignoring invalid port environment variable (expected 1..=65535)"
            );
            None
        }
    }
}

fn parse_max_branch_bytes_env(raw: Option<String>) -> Option<u64> {
    let raw = raw?;
    match parse_max_branch_bytes(&raw) {
        Some(limit) => limit,
        None => {
            tracing::warn!(
                env = MAX_BRANCH_BYTES_VAR,
                value = %raw,
                "ignoring invalid numeric environment variable"
            );
            None
        }
    }
}

fn env_positive_ms(key: &str) -> Option<u64> {
    env_parsed::<u64>(key)
        .filter(|&ms| ms > 0)
        .map(|ms| ms.min(i32::MAX as u64))
}

/// Runtime configuration for the Kvist control plane & embedded PostgreSQL-wire proxy.
#[derive(Clone)]
pub struct KvistRuntimeConfig {
    /// Local IP address the PostgreSQL wire proxy binds to (`KVIST_PROXY_HOST`, default `127.0.0.1`).
    pub proxy_host: String,
    /// Local TCP port the PostgreSQL wire proxy binds to (`KVIST_PROXY_PORT`, default `54320`).
    pub proxy_port: u16,
    /// Optional public hostname or IP advertised in generated connection URIs (`KVIST_PROXY_PUBLIC_HOST`).
    /// When unset, falls back to `proxy_host` (or `localhost` when binding `0.0.0.0` / `::`).
    pub proxy_public_host: Option<String>,
    /// Optional public port advertised in generated connection URIs (`KVIST_PROXY_PUBLIC_PORT`).
    /// When unset, falls back to `proxy_port`.
    pub proxy_public_port: Option<u16>,
    pub idle_timeout_secs: u64,
    /// Log queries that take at least this many milliseconds (`KVIST_SLOW_QUERY_MS`, default 250;
    /// `-1` logs only failed queries).
    pub slow_query_ms: i64,
    pub proxy_max_connections: usize,
    pub proxy_max_connections_per_branch: usize,
    pub proxy_tls_cert: Option<PathBuf>,
    pub proxy_tls_key: Option<PathBuf>,
    pub proxy_require_tls: bool,
    pub proxy_sni_base_domain: Option<String>,
    /// Interval in seconds to check TLS cert/key files for live reload (`0` disables polling; SIGHUP still reloads).
    pub proxy_tls_reload_secs: u64,
    /// How long requests, transactions and jobs may take to finish when the server stops
    /// (`KVIST_DRAIN_TIMEOUT_SECS`, default 30).
    pub drain_timeout: Duration,
    /// Optional default per-branch CoW delta byte cap (`KVIST_MAX_BRANCH_BYTES`; `0` or unset = unlimited).
    pub max_branch_bytes: Option<u64>,
    /// Optional non-overridable `statement_timeout` ceiling (ms) for non-protected branches
    /// (`KVIST_STANDARD_BRANCH_STATEMENT_TIMEOUT_MS`; `0` or unset = unlimited).
    pub standard_branch_statement_timeout_ms: Option<u64>,
    /// Optional non-overridable `idle_in_transaction_session_timeout` ceiling (ms) for
    /// non-protected branches (`KVIST_STANDARD_BRANCH_IDLE_IN_TX_TIMEOUT_MS`; `0` or unset = unlimited).
    pub standard_branch_idle_in_tx_timeout_ms: Option<u64>,
    /// Optional non-overridable `transaction_timeout` ceiling (ms) for non-protected branches
    /// (`KVIST_STANDARD_BRANCH_TRANSACTION_TIMEOUT_MS`; `0` or unset = unlimited).
    pub standard_branch_transaction_timeout_ms: Option<u64>,
    /// Maximum concurrent queries per non-protected (`BranchTier::Standard`) branch
    /// (`KVIST_STANDARD_BRANCH_MAX_CONCURRENT_QUERIES`, default `4`).
    pub standard_branch_max_concurrent_queries: usize,
    /// Optional global query memory cap across all branches in MiB (`KVIST_MAX_QUERY_MEMORY_MB`;
    /// `0` or unset = unlimited).
    pub max_query_memory_mb: Option<u64>,
    /// Optional non-overridable `work_mem` ceiling in MiB for non-protected branches
    /// (`KVIST_STANDARD_BRANCH_WORK_MEM_MB`; `0` or unset = unlimited).
    pub standard_branch_work_mem_mb: Option<u64>,
    /// Require login session (or Bearer API key) on all dashboard RPC procedures and SSE.
    pub auth_required: bool,
    /// When true (dev opt-out), disables per-branch SCRAM-SHA-256 passwords on the database proxy.
    pub db_auth_disabled: bool,
    /// When false (default in production), `/api/v1/*` fails closed even when zero API keys exist.
    pub allow_open_api: bool,
    /// Allow public self-signup via `auth.signup` after the first admin exists.
    pub allow_signup: bool,
    /// Optional webhook URL for backup/disk/restore operational alerts.
    pub alert_webhook_url: Option<String>,
    /// Optional HMAC-SHA256 signing secret for `X-Kvist-Signature-256` on alert webhooks.
    pub alert_webhook_secret: Option<String>,
    /// Optional static bearer token for Prometheus `/metrics`.
    pub metrics_token: Option<String>,
    /// Allow unauthenticated access to Prometheus `/metrics` (for private scrape networks).
    pub public_metrics: bool,
    /// Optional S3/R2 access key ID for off-site backups (`KVIST_S3_ACCESS_KEY_ID` / `S3_ACCESS_KEY_ID` / `AWS_ACCESS_KEY_ID`).
    pub s3_access_key_id: Option<String>,
    /// Optional S3/R2 secret access key for off-site backups (`KVIST_S3_SECRET_ACCESS_KEY` / `S3_SECRET_ACCESS_KEY` / `AWS_SECRET_ACCESS_KEY`).
    pub s3_secret_access_key: Option<String>,
    /// Audit log entries and branch events are deleted after this many days. `0` keeps them.
    pub activity_retention_days: i64,
    /// How long `backups.create` waits for the backup before it answers with status `running`:
    /// two thirds of `REQUEST_TIMEOUT_SECS`, and 20 s at most.
    pub backup_wait: Duration,
}

// Written by hand to keep secrets out of logs.
impl std::fmt::Debug for KvistRuntimeConfig {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("KvistRuntimeConfig")
            .field("proxy_host", &self.proxy_host)
            .field("proxy_port", &self.proxy_port)
            .field("proxy_public_host", &self.proxy_public_host)
            .field("proxy_public_port", &self.proxy_public_port)
            .field("proxy_require_tls", &self.proxy_require_tls)
            .field("auth_required", &self.auth_required)
            .field("db_auth_disabled", &self.db_auth_disabled)
            .field("allow_open_api", &self.allow_open_api)
            .field("allow_signup", &self.allow_signup)
            .field("public_metrics", &self.public_metrics)
            .field("max_branch_bytes", &self.max_branch_bytes)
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
            .field("max_query_memory_mb", &self.max_query_memory_mb)
            .field(
                "standard_branch_work_mem_mb",
                &self.standard_branch_work_mem_mb,
            )
            .finish_non_exhaustive()
    }
}

impl KvistRuntimeConfig {
    /// `None` logs only failed queries.
    pub fn slow_query_threshold(&self) -> Option<Duration> {
        u64::try_from(self.slow_query_ms)
            .ok()
            .map(Duration::from_millis)
    }

    /// Server-enforced timeout ceilings applied to `BranchTier::Standard` (non-protected) branches.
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

    /// Process-wide query memory budget shared across all branches managed by this server.
    pub fn global_memory_budget(&self) -> Arc<GlobalMemoryBudget> {
        let limit_bytes = self
            .max_query_memory_mb
            .filter(|&mb| mb > 0)
            .map_or(0, |mb| mb.saturating_mul(1024 * 1024));
        Arc::new(GlobalMemoryBudget::new(limit_bytes))
    }

    /// Query admission configuration shared across all branches managed by this server.
    pub fn query_admission_config(&self) -> AdmissionConfig {
        AdmissionConfig::with_max_per_standard_branch(self.standard_branch_max_concurrent_queries)
    }

    /// Load production-safe defaults from environment variables (used by the `app` binary).
    pub fn from_env() -> Self {
        Self {
            proxy_host: env_non_empty("KVIST_PROXY_HOST").unwrap_or_else(|| "127.0.0.1".into()),
            proxy_port: env_port("KVIST_PROXY_PORT").unwrap_or(54320),
            proxy_public_host: env_non_empty("KVIST_PROXY_PUBLIC_HOST"),
            proxy_public_port: env_port("KVIST_PROXY_PUBLIC_PORT"),
            idle_timeout_secs: env_parsed("KVIST_IDLE_TIMEOUT_SECS").unwrap_or(0),
            slow_query_ms: env_parsed("KVIST_SLOW_QUERY_MS").unwrap_or(250),
            proxy_max_connections: env_parsed("KVIST_PROXY_MAX_CONNECTIONS").unwrap_or(1024),
            proxy_max_connections_per_branch: env_parsed("KVIST_PROXY_MAX_CONNECTIONS_PER_BRANCH")
                .unwrap_or(256),
            proxy_tls_cert: env_non_empty("KVIST_PROXY_TLS_CERT").map(PathBuf::from),
            proxy_tls_key: env_non_empty("KVIST_PROXY_TLS_KEY").map(PathBuf::from),
            proxy_require_tls: env_bool("KVIST_PROXY_REQUIRE_TLS", false),
            proxy_sni_base_domain: env_non_empty("KVIST_PROXY_SNI_DOMAIN"),
            proxy_tls_reload_secs: env_parsed("KVIST_PROXY_TLS_RELOAD_SECS").unwrap_or(30),
            // The second one is from before both servers had the same name for it.
            drain_timeout: env_first(&[DRAIN_TIMEOUT_VAR, "KVIST_SHUTDOWN_DRAIN_SECS"])
                .and_then(|secs| parse_drain_timeout(&secs))
                .unwrap_or(DEFAULT_DRAIN_TIMEOUT),
            max_branch_bytes: parse_max_branch_bytes_env(env_non_empty(MAX_BRANCH_BYTES_VAR)),
            standard_branch_statement_timeout_ms: env_positive_ms(
                "KVIST_STANDARD_BRANCH_STATEMENT_TIMEOUT_MS",
            ),
            standard_branch_idle_in_tx_timeout_ms: env_positive_ms(
                "KVIST_STANDARD_BRANCH_IDLE_IN_TX_TIMEOUT_MS",
            ),
            standard_branch_transaction_timeout_ms: env_positive_ms(
                "KVIST_STANDARD_BRANCH_TRANSACTION_TIMEOUT_MS",
            ),
            standard_branch_max_concurrent_queries: env_parsed::<usize>(
                "KVIST_STANDARD_BRANCH_MAX_CONCURRENT_QUERIES",
            )
            .filter(|&n| n > 0)
            .unwrap_or(DEFAULT_MAX_ACTIVE_QUERIES_PER_STANDARD_BRANCH),
            max_query_memory_mb: env_parsed::<u64>("KVIST_MAX_QUERY_MEMORY_MB")
                .filter(|&mb| mb > 0),
            standard_branch_work_mem_mb: env_parsed::<u64>("KVIST_STANDARD_BRANCH_WORK_MEM_MB")
                .filter(|&mb| mb > 0),
            auth_required: !env_bool("KVIST_AUTH_DISABLED", false),
            db_auth_disabled: env_bool("KVIST_DB_AUTH_DISABLED", false),
            allow_open_api: env_bool("KVIST_ALLOW_OPEN_API", false),
            allow_signup: env_bool("KVIST_ALLOW_SIGNUP", false),
            alert_webhook_url: env_non_empty("KVIST_ALERT_WEBHOOK_URL"),
            alert_webhook_secret: env_non_empty("KVIST_ALERT_WEBHOOK_SECRET"),
            metrics_token: env_non_empty("METRICS_TOKEN"),
            public_metrics: env_bool("KVIST_PUBLIC_METRICS", false),
            s3_access_key_id: env_first(&[
                "KVIST_S3_ACCESS_KEY_ID",
                "S3_ACCESS_KEY_ID",
                "AWS_ACCESS_KEY_ID",
            ]),
            s3_secret_access_key: env_first(&[
                "KVIST_S3_SECRET_ACCESS_KEY",
                "S3_SECRET_ACCESS_KEY",
                "AWS_SECRET_ACCESS_KEY",
            ]),
            activity_retention_days: env_parsed("KVIST_ACTIVITY_RETENTION_DAYS").unwrap_or(90),
            backup_wait: Duration::from_secs(env_parsed("REQUEST_TIMEOUT_SECS").unwrap_or(30))
                .mul_f64(2.0 / 3.0)
                .min(Duration::from_secs(20)),
        }
    }

    /// Parse the local socket address (`KVIST_PROXY_HOST:KVIST_PROXY_PORT`) for binding the TCP listener.
    pub fn proxy_bind_addr(&self) -> std::result::Result<SocketAddr, AddrParseError> {
        let host = self.proxy_host.trim();
        if host.contains(':') && !host.starts_with('[') {
            format!("[{host}]:{}", self.proxy_port).parse()
        } else {
            format!("{host}:{}", self.proxy_port).parse()
        }
    }

    /// Effective public hostname or IP advertised in connection URIs and dashboard UI (unbracketed).
    /// Uses `KVIST_PROXY_PUBLIC_HOST` when set; otherwise falls back to `proxy_host`,
    /// translating wildcard bind addresses (`0.0.0.0`, `::`, `[::]`) to `localhost`.
    pub fn effective_proxy_public_host(&self) -> &str {
        if let Some(ref host) = self.proxy_public_host {
            let trimmed = host.trim();
            if !trimmed.is_empty() {
                let unbracketed = trimmed.trim_start_matches('[').trim_end_matches(']');
                if unbracketed.parse::<Ipv6Addr>().is_ok() {
                    return unbracketed;
                }
                return trimmed;
            }
        }
        let trimmed = self.proxy_host.trim();
        let unbracketed = trimmed.trim_start_matches('[').trim_end_matches(']');
        if unbracketed.is_empty()
            || unbracketed == "0.0.0.0"
            || unbracketed
                .parse::<Ipv6Addr>()
                .map(|ip| ip.is_unspecified())
                .unwrap_or(false)
        {
            "localhost"
        } else if unbracketed.parse::<Ipv6Addr>().is_ok() {
            unbracketed
        } else {
            trimmed
        }
    }

    /// Effective public host formatted for an RFC 3986 URI authority (IPv6 literals bracketed).
    pub fn formatted_proxy_public_host(&self) -> String {
        let host = self.effective_proxy_public_host();
        if host.parse::<Ipv6Addr>().is_ok() {
            format!("[{host}]")
        } else {
            host.to_string()
        }
    }

    /// Effective public port advertised in connection URIs and dashboard UI.
    /// Treats unset or `0` as falling back to `proxy_port`.
    pub fn effective_proxy_public_port(&self) -> u16 {
        self.proxy_public_port
            .filter(|&p| p > 0)
            .unwrap_or(self.proxy_port)
    }

    pub fn s3_credentials_configured(&self) -> bool {
        self.s3_access_key_id
            .as_deref()
            .map(str::trim)
            .is_some_and(|s| !s.is_empty())
            && self
                .s3_secret_access_key
                .as_deref()
                .map(str::trim)
                .is_some_and(|s| !s.is_empty())
    }

    pub fn proxy_tls_enabled(&self) -> bool {
        self.proxy_tls_cert.is_some() && self.proxy_tls_key.is_some()
    }

    pub fn proxy_tls_config(&self) -> Option<ProxyTlsConfig> {
        let cert_path = self.proxy_tls_cert.clone()?;
        let key_path = self.proxy_tls_key.clone()?;
        Some(ProxyTlsConfig {
            cert_path,
            key_path,
            require_tls: self.proxy_require_tls,
            sni_base_domain: self.proxy_sni_base_domain.clone(),
        })
    }
}

impl Default for KvistRuntimeConfig {
    /// Local / integration-test defaults (auth disabled unless opted in).
    /// Production binaries should use [`KvistRuntimeConfig::from_env`].
    fn default() -> Self {
        let mut cfg = Self::from_env();
        cfg.auth_required = false;
        cfg
    }
}

/// Shared application state available to every RPC procedure, REST handler, and background job.
#[derive(Clone)]
pub struct AppState {
    pub db: SqlitePool,
    pub kvistdb: Arc<KvistDbManager>,
    pub routes: Arc<BranchRouteTable>,
    pub realtime: Realtime,
    pub config: KvistRuntimeConfig,
    pub project_locks: ProjectLocks,
    pub backups: Arc<BackupRuns>,
}

impl AppState {
    /// Construct AppState backed by native Rust KvistDB (`KvistDbManager`).
    pub fn new(
        db: SqlitePool,
        kvistdb: Arc<KvistDbManager>,
        routes: Arc<BranchRouteTable>,
        realtime: Realtime,
        config: KvistRuntimeConfig,
    ) -> Self {
        Self {
            db,
            kvistdb,
            routes,
            realtime,
            config,
            project_locks: ProjectLocks::default(),
            backups: Arc::default(),
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn parses_max_branch_bytes_env_values() {
        assert_eq!(parse_max_branch_bytes_env(None), None);
        assert_eq!(parse_max_branch_bytes_env(Some("0".into())), None);
        assert_eq!(
            parse_max_branch_bytes_env(Some("65536".into())),
            Some(65_536)
        );
        assert_eq!(
            parse_max_branch_bytes_env(Some(" 1048576 ".into())),
            Some(1_048_576)
        );
        assert_eq!(parse_max_branch_bytes_env(Some("-1".into())), None);
        assert_eq!(
            parse_max_branch_bytes_env(Some("not-a-number".into())),
            None
        );
    }

    #[test]
    fn standard_branch_work_mem_limit_is_opt_in() {
        let mut cfg = KvistRuntimeConfig {
            standard_branch_work_mem_mb: None,
            ..Default::default()
        };
        assert_eq!(cfg.standard_branch_limits().max_work_mem_bytes, None);

        cfg.standard_branch_work_mem_mb = Some(0);
        assert_eq!(cfg.standard_branch_limits().max_work_mem_bytes, None);

        cfg.standard_branch_work_mem_mb = Some(64);
        assert_eq!(
            cfg.standard_branch_limits().max_work_mem_bytes,
            Some(64 * 1024 * 1024)
        );
    }
}
