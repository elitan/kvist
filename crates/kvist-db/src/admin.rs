//! Branch management for the standalone `kvistdb` server, outside SQL.
//!
//! The server listens on a Unix socket inside its data directory and the `kvistdb branch` commands
//! talk to it there. Access is controlled by file permissions, so a client that only has a database
//! connection string cannot create, reset, delete or open other branches.
//!
//! The protocol is one line of JSON each way: a [`BranchCommand`], answered by `{"ok": ...}` or
//! `{"error": "..."}`. The TypeScript SDK (`packages/kvist-live`) uses it too.

use std::collections::BTreeMap;
use std::fs::File;
use std::io::{BufRead, BufReader, Read, Write};
use std::net::{IpAddr, Ipv4Addr, Ipv6Addr, SocketAddr};
use std::os::unix::fs::{DirBuilderExt, FileTypeExt, MetadataExt, OpenOptionsExt, PermissionsExt};
use std::os::unix::net::{UnixListener as StdUnixListener, UnixStream as StdUnixStream};
use std::path::{Path, PathBuf};
use std::sync::{Arc, Mutex, MutexGuard};
use std::time::Duration;

use base64::Engine as _;
use base64::engine::general_purpose::URL_SAFE_NO_PAD;
use kvist_core::naming::normalize_slug;
use kvist_sql::ast::Statement;
use kvist_sql::types::parse_as_of_timestamp_ms;
use kvist_sql::{DiffBaseMode, DiffOptions, Session, branch_diff, branch_diff_sql, parse_sql};
use kvist_store::{BranchInfo, CommitId, KvistStore, StoreError, WriteTier};
pub use kvist_wire::{MASK_STAGE_BRANCH_PREFIX, is_internal_mask_branch};
use rand::RngCore;
use serde::{Deserialize, Serialize};
use tokio::io::{AsyncBufReadExt, AsyncReadExt, AsyncWriteExt};
use tokio::net::UnixListener;

use crate::history::{BranchHistory, CommitKind, HistoryCommit, HistoryRange};
use crate::tiering::hmac_sha256;

pub use crate::ha_http::HaHttpServer;

const SOCKET_FILE: &str = "kvistdb.sock";
const LOCK_FILE: &str = "kvistdb.lock";
const SECRET_FILE: &str = "kvistdb.secret";
const EXPIRY_FILE: &str = "kvistdb.expiry.json";
/// The operating system limit for socket paths, without the ending zero byte.
const MAX_SOCKET_PATH: usize = if cfg!(target_os = "linux") { 107 } else { 103 };
/// Maximum admin socket request length (512 KiB). Large enough for JSON-encoded per-command
/// masking SQL up to [`MAX_CLIENT_MASK_SQL_BYTES`] while still bounding untrusted input.
const MAX_REQUEST_BYTES: u64 = 512 * 1024;
/// How much more of a request that is too long is read and thrown away.
const MAX_DRAIN_BYTES: u64 = 4 << 20;
/// Maximum size of a server-wide `--post-clone-sql-file` script (1 MiB).
pub const MAX_POST_CLONE_SQL_BYTES: usize = 1024 * 1024;
/// Maximum size of a per-command `--mask-sql` / `--mask-file` script (256 KiB).
pub const MAX_CLIENT_MASK_SQL_BYTES: usize = 256 * 1024;
/// Commits in one answer to [`BranchCommand::Commits`].
pub const MAX_COMMITS: usize = 500;
const REAP_INTERVAL: Duration = Duration::from_secs(1);
const DEFAULT_BRANCH: &str = "main";

/// One branch command, sent as a single line of JSON.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(tag = "op", rename_all = "snake_case")]
pub enum BranchCommand {
    Create {
        name: String,
        from: String,
        /// Point in the source branch's history: `-5m`, `-2h` or a timestamp.
        #[serde(default)]
        at: Option<String>,
        /// Exact commit in the source branch's history. Cannot be combined with `at`.
        #[serde(default)]
        at_commit: Option<u64>,
        /// Delete the branch after this many seconds.
        #[serde(default)]
        ttl_secs: Option<u64>,
        /// Optional per-command post-clone SQL masking script executed on a private staging
        /// branch before publishing.
        #[serde(default, skip_serializing_if = "Option::is_none")]
        mask_sql: Option<String>,
    },
    List,
    /// One branch, including its connection string.
    Info {
        name: String,
    },
    /// Delete the branch `ttl_secs` from now, or never if it is `None`.
    SetTtl {
        name: String,
        #[serde(default)]
        ttl_secs: Option<u64>,
    },
    /// Commits of one branch, newest first, at most [`MAX_COMMITS`] at a time. For the next page,
    /// send the id of the last one as `before_commit`. The last page is the one with less than
    /// `limit`, or nothing.
    Commits {
        name: String,
        limit: usize,
        /// Only commits older than this one.
        #[serde(default)]
        before_commit: Option<u64>,
        /// Only commits before this time: `-5m`, `-2h` or a timestamp.
        #[serde(default)]
        before: Option<String>,
        /// Only commits since this time.
        #[serde(default)]
        since: Option<String>,
    },
    Url {
        name: String,
    },
    Reset {
        name: String,
        from: String,
        /// Optional per-command post-clone SQL masking script executed on a private staging
        /// branch before publishing.
        #[serde(default, skip_serializing_if = "Option::is_none")]
        mask_sql: Option<String>,
    },
    Delete {
        name: String,
        /// Only delete the branch if it still has this [`BranchEntry::id`].
        #[serde(default)]
        id: Option<u64>,
    },
    /// What `name` changed compared to `base`, as a [`kvist_sql::BranchDiff`].
    Diff {
        name: String,
        base: String,
        samples: Option<usize>,
    },
    /// Runnable PostgreSQL DDL for schema changes on `name` compared to `base`
    /// (3-way from `merge_base` by default, or 2-way when `two_way` is true).
    DiffSql {
        name: String,
        base: String,
        #[serde(default)]
        two_way: bool,
    },
}

#[derive(Debug, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
enum Reply {
    Ok(serde_json::Value),
    Error(String),
}

/// Entry in the reply to [`BranchCommand::List`].
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct BranchEntry {
    pub name: String,
    pub head_commit: u64,
    /// Never reused, so it tells a branch apart from a later one with the same name.
    pub id: u64,
    pub created_at_ms: u64,
    pub expires_at_ms: Option<u64>,
}

/// Reply to [`BranchCommand::Info`].
#[derive(Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct BranchDetails {
    #[serde(flatten)]
    pub entry: BranchEntry,
    pub url: String,
}

// Written by hand to keep secrets out of logs.
impl std::fmt::Debug for BranchDetails {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("BranchDetails")
            .field("entry", &self.entry)
            .finish_non_exhaustive()
    }
}

/// Entry in the reply to [`BranchCommand::Commits`], newest first.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct CommitEntry {
    pub commit_id: u64,
    pub parent_id: Option<u64>,
    pub timestamp_ms: u64,
    pub message: String,
    /// The commit changed a table, view or enum definition.
    pub is_ddl: bool,
}

impl From<HistoryCommit> for CommitEntry {
    fn from(commit: HistoryCommit) -> Self {
        Self {
            commit_id: commit.id.0,
            parent_id: commit.parent.map(|p| p.0),
            timestamp_ms: commit.timestamp_ms,
            message: commit.message,
            is_ddl: commit.kind == CommitKind::Schema,
        }
    }
}

/// Derives one password per branch from a secret stored next to the data.
///
/// Nothing has to be kept in sync with the branch list, and `kvistdb branch url` can always print
/// the connection string again. The branch id is part of the input, so a deleted branch's
/// password does not open a later branch with the same name.
#[derive(Clone)]
pub struct BranchPasswords {
    secret: Arc<[u8]>,
    store: KvistStore,
}

impl BranchPasswords {
    /// Load or create the raw 32-byte per-branch password derivation secret in `data_dir`
    /// without pinning a [`KvistStore`] handle (useful in HA mode where `HaCoordinator` owns
    /// store lifecycle across standby/primary transitions).
    pub fn load_or_create_secret(data_dir: &Path) -> std::io::Result<Arc<[u8]>> {
        let path = data_dir.join(SECRET_FILE);
        let secret = match std::fs::read(&path) {
            Ok(s) if s.len() == 32 => {
                std::fs::set_permissions(&path, std::fs::Permissions::from_mode(0o600))?;
                s
            }
            Ok(_) => {
                return Err(std::io::Error::new(
                    std::io::ErrorKind::InvalidData,
                    format!("{} is damaged", path.display()),
                ));
            }
            Err(e) if e.kind() == std::io::ErrorKind::NotFound => {
                let mut s = vec![0u8; 32];
                rand::rng().fill_bytes(&mut s);
                let nonce: u64 = rand::random();
                let tmp = data_dir.join(format!(
                    "{SECRET_FILE}.tmp.{}.{nonce:016x}",
                    std::process::id()
                ));
                let mut f = std::fs::OpenOptions::new()
                    .write(true)
                    .create_new(true)
                    .mode(0o600)
                    .open(&tmp)?;
                if let Err(err) = f.write_all(&s).and_then(|()| f.sync_all()) {
                    let _ = std::fs::remove_file(&tmp);
                    return Err(err);
                }
                drop(f);
                match std::fs::hard_link(&tmp, &path) {
                    Ok(()) => {
                        let _ = std::fs::remove_file(&tmp);
                        #[cfg(unix)]
                        if let Ok(dir) = std::fs::File::open(data_dir) {
                            let _ = dir.sync_all();
                        }
                        s
                    }
                    Err(e) if e.kind() == std::io::ErrorKind::AlreadyExists => {
                        let _ = std::fs::remove_file(&tmp);
                        let existing = std::fs::read(&path)?;
                        if existing.len() != 32 {
                            return Err(std::io::Error::new(
                                std::io::ErrorKind::InvalidData,
                                format!("{} is damaged", path.display()),
                            ));
                        }
                        std::fs::set_permissions(&path, std::fs::Permissions::from_mode(0o600))?;
                        existing
                    }
                    Err(e) => {
                        let _ = std::fs::remove_file(&tmp);
                        return Err(e);
                    }
                }
            }
            Err(e) => return Err(e),
        };
        Ok(secret.into())
    }

    /// Derive the password for `branch` on `store` using a secret loaded via
    /// [`Self::load_or_create_secret`].
    pub fn derive_for_store(secret: &[u8], store: &KvistStore, branch: &str) -> Option<String> {
        if is_internal_mask_branch(branch) {
            return None;
        }
        let id = store.branch_id(branch)?;
        let input = format!("{id}:{branch}");
        let mac = hmac_sha256(secret, input.as_bytes());
        Some(URL_SAFE_NO_PAD.encode(&mac[..24]))
    }

    /// Load the secret from `data_dir`, creating it (readable by the owner only) on first start.
    /// Uses a unique `O_EXCL` temporary file and non-overwriting `hard_link` publication so
    /// concurrent processes can never truncate or clobber an existing secret.
    pub fn load_or_create(data_dir: &Path, store: KvistStore) -> std::io::Result<Self> {
        let secret = Self::load_or_create_secret(data_dir)?;
        Ok(Self { secret, store })
    }

    /// Password for `branch`, or `None` if it does not exist.
    pub fn password_for(&self, branch: &str) -> Option<String> {
        self.password_for_version(branch, 0)
    }

    /// Password for `branch` at rotation `version`, or `None` if it does not exist.
    /// Version `0` matches [`Self::password_for`] (standalone `kvistdb` default).
    pub fn password_for_version(&self, branch: &str, version: u64) -> Option<String> {
        if is_internal_mask_branch(branch) {
            return None;
        }
        let id = self.store.branch_id(branch)?;
        let input = if version == 0 {
            format!("{id}:{branch}")
        } else {
            format!("{id}:{branch}:v{version}")
        };
        let mac = hmac_sha256(&self.secret, input.as_bytes());
        Some(URL_SAFE_NO_PAD.encode(&mac[..24]))
    }
}

/// When branches expire, by branch id. Ids are never reused, so an entry that outlives its branch can
/// not affect a later branch with the same name.
struct Expiries {
    path: PathBuf,
    by_id: Mutex<BTreeMap<u64, u64>>,
}

impl Expiries {
    fn load(data_dir: &Path) -> std::io::Result<Self> {
        let path = data_dir.join(EXPIRY_FILE);
        let by_id = match std::fs::read(&path) {
            Ok(raw) => serde_json::from_slice(&raw).map_err(|e| {
                std::io::Error::new(
                    std::io::ErrorKind::InvalidData,
                    format!("{} is damaged: {e}", path.display()),
                )
            })?,
            Err(e) if e.kind() == std::io::ErrorKind::NotFound => BTreeMap::new(),
            Err(e) => return Err(e),
        };
        Ok(Self {
            path,
            by_id: Mutex::new(by_id),
        })
    }

    /// Hold this while deleting a branch, so its expiry cannot change halfway.
    fn lock(&self) -> MutexGuard<'_, BTreeMap<u64, u64>> {
        self.by_id.lock().unwrap_or_else(|e| e.into_inner())
    }

    /// Set or clear one expiry. It is on disk when this returns; on an error nothing has changed.
    fn set(
        &self,
        by_id: &mut BTreeMap<u64, u64>,
        id: u64,
        expires_at_ms: Option<u64>,
    ) -> std::io::Result<()> {
        let before = match expires_at_ms {
            Some(at) => by_id.insert(id, at),
            None => by_id.remove(&id),
        };
        if before == expires_at_ms {
            return Ok(());
        }
        self.save(by_id).inspect_err(|_| {
            match before {
                Some(at) => by_id.insert(id, at),
                None => by_id.remove(&id),
            };
        })
    }

    fn save(&self, by_id: &BTreeMap<u64, u64>) -> std::io::Result<()> {
        let tmp = self.path.with_extension("json.tmp");
        let mut f = std::fs::OpenOptions::new()
            .write(true)
            .create(true)
            .truncate(true)
            .mode(0o600)
            .open(&tmp)?;
        f.write_all(&serde_json::to_vec(by_id)?)?;
        f.sync_all()?;
        std::fs::rename(&tmp, &self.path)?;
        match self.path.parent() {
            Some(dir) => File::open(dir)?.sync_all(),
            None => Ok(()),
        }
    }
}

fn now_ms() -> u64 {
    chrono::Utc::now().timestamp_millis().max(0) as u64
}

fn expiry_from_ttl(ttl_secs: u64) -> Result<u64, String> {
    if ttl_secs == 0 {
        return Err("a time limit must be longer than zero".into());
    }
    ttl_secs
        .checked_mul(1000)
        .and_then(|ms| ms.checked_add(now_ms()))
        // Has to be a valid date as well.
        .filter(|ms| {
            i64::try_from(*ms).is_ok_and(|ms| chrono::DateTime::from_timestamp_millis(ms).is_some())
        })
        .ok_or_else(|| "that time limit is too long".into())
}

/// Parse and validate a post-clone data masking SQL script.
///
/// Rejects empty, comment/semicolon-only, syntactically invalid, and `COPY` scripts.
fn parse_and_validate_mask_sql(sql: &str, source_label: &str) -> Result<Vec<Statement>, String> {
    if sql.trim().is_empty() {
        return Err(format!("masking SQL ({source_label}) is empty"));
    }
    let stmts = parse_sql(sql)
        .map_err(|e| format!("post-clone masking SQL ({source_label}) failed to parse: {e}"))?;
    if !stmts.iter().any(|s| !matches!(s, Statement::Empty)) {
        return Err(format!(
            "post-clone masking SQL ({source_label}) contains no executable SQL statements"
        ));
    }
    for stmt in &stmts {
        if matches!(
            stmt,
            Statement::CopyFromStdin { .. } | Statement::CopyToStdout { .. }
        ) {
            return Err(format!(
                "post-clone masking SQL ({source_label}) does not support COPY statements"
            ));
        }
    }
    Ok(stmts)
}

/// Load and validate a post-clone data masking SQL file.
///
/// Opens with `O_NONBLOCK` on Unix and inspects the opened descriptor to avoid `metadata()` ->
/// `open()` races. Enforces that `path` is a readable regular file, valid UTF-8, at most
/// `max_bytes` bytes, syntactically valid SQL, and contains at least one executable non-`COPY`
/// statement.
pub fn load_mask_sql_file(path: &Path, max_bytes: usize) -> Result<String, String> {
    let mut open = std::fs::OpenOptions::new();
    open.read(true);
    #[cfg(unix)]
    open.custom_flags(libc::O_NONBLOCK);
    let file = open
        .open(path)
        .map_err(|e| format!("cannot open masking SQL file {}: {e}", path.display()))?;
    let meta = file
        .metadata()
        .map_err(|e| format!("cannot inspect masking SQL file {}: {e}", path.display()))?;
    if !meta.is_file() {
        return Err(format!(
            "masking SQL path {} is not a regular file",
            path.display()
        ));
    }
    let mut raw = Vec::new();
    let limit = (max_bytes as u64).saturating_add(1);
    file.take(limit)
        .read_to_end(&mut raw)
        .map_err(|e| format!("cannot read masking SQL file {}: {e}", path.display()))?;
    if raw.len() > max_bytes {
        return Err(format!(
            "masking SQL file {} exceeds maximum size of {max_bytes} bytes",
            path.display()
        ));
    }
    let sql = String::from_utf8(raw).map_err(|_| {
        format!(
            "masking SQL file {} is not valid UTF-8 text",
            path.display()
        )
    })?;
    parse_and_validate_mask_sql(&sql, &path.display().to_string())?;
    Ok(sql)
}

/// Validate a per-command masking SQL string before sending or executing it.
pub fn validate_client_mask_sql(sql: &str) -> Result<(), String> {
    if sql.trim().is_empty() {
        return Err("masking SQL must not be empty".into());
    }
    if sql.len() > MAX_CLIENT_MASK_SQL_BYTES {
        return Err(format!(
            "masking SQL exceeds maximum size of {MAX_CLIENT_MASK_SQL_BYTES} bytes"
        ));
    }
    parse_and_validate_mask_sql(sql, "--mask-sql")?;
    Ok(())
}

/// Classify dirty-page writeback priority tiers for all branches currently in `store`:
/// `main` runs as [`WriteTier::Protected`] (100% dirty-page headroom) while every other user
/// branch runs as [`WriteTier::Standard`] (50% watermark under protected contention).
pub fn classify_branch_write_tiers(store: &KvistStore) {
    for branch in store.list_branches() {
        if is_internal_mask_branch(&branch.name) {
            continue;
        }
        let tier = if branch.name == DEFAULT_BRANCH {
            WriteTier::Protected
        } else {
            WriteTier::Standard
        };
        let _ = store.set_branch_write_tier(&branch.name, tier);
    }
}

/// Delete any orphaned internal post-clone masking staging branches left behind by a crash.
pub fn sweep_orphaned_mask_branches(store: &KvistStore) {
    if store.is_in_recovery() {
        return;
    }
    for branch in store.list_branches() {
        if is_internal_mask_branch(&branch.name) {
            match store.delete_branch(&branch.name) {
                Ok(()) => {
                    tracing::warn!(
                        branch = %branch.name,
                        "deleted orphaned post-clone masking staging branch on startup"
                    );
                }
                Err(e) => {
                    eprintln!(
                        "kvistdb: cannot delete orphaned masking branch {}: {e}",
                        branch.name
                    );
                }
            }
        }
    }
}

fn new_staging_branch_name() -> String {
    let mut bytes = [0u8; 16];
    rand::rng().fill_bytes(&mut bytes);
    let hi = u64::from_ne_bytes(bytes[..8].try_into().unwrap());
    let lo = u64::from_ne_bytes(bytes[8..].try_into().unwrap());
    format!("{MASK_STAGE_BRANCH_PREFIX}{hi:016x}{lo:016x}")
}

fn reject_internal_branch(name: &str) -> Result<(), String> {
    if is_internal_mask_branch(name) {
        return Err(StoreError::BranchNotFound(name.to_string()).to_string());
    }
    Ok(())
}

/// RAII guard that always deletes the private masking staging branch on exit (error, panic, or
/// after atomic publish).
struct StagingBranchGuard {
    store: KvistStore,
    name: String,
    active: bool,
}

impl StagingBranchGuard {
    fn new(store: KvistStore, name: String) -> Self {
        Self {
            store,
            name,
            active: true,
        }
    }

    fn cleanup(&mut self) {
        if self.active {
            self.active = false;
            if let Err(e) = self.store.delete_branch(&self.name) {
                tracing::warn!(
                    branch = %self.name,
                    error = %e,
                    "cannot delete post-clone masking staging branch"
                );
            }
        }
    }
}

impl Drop for StagingBranchGuard {
    fn drop(&mut self) {
        self.cleanup();
    }
}

/// Execute a multi-statement masking SQL script on `staging_branch`, failing closed on any parse,
/// execution, or unclosed-transaction error.
fn run_mask_sql_script(
    store: &KvistStore,
    staging_branch: &str,
    sql: &str,
    source_label: &str,
) -> Result<(), String> {
    let stmts = parse_and_validate_mask_sql(sql, source_label)?;
    let mut session = Session::new(store.clone(), staging_branch);
    // Superuser masking must bypass `FORCE ROW LEVEL SECURITY` so restrictive/default-deny RLS
    // policies cannot cause `UPDATE`/`DELETE` statements to silently match 0 rows and publish PII.
    session
        .execute_stmt(
            &Statement::Set {
                name: "row_security".into(),
                value: "off".into(),
                is_local: false,
            },
            &[],
        )
        .map_err(|e| {
            format!("post-clone masking SQL ({source_label}) failed to disable row_security: {e}")
        })?;
    let several = stmts.len() > 1;
    for stmt in &stmts {
        let controls_transaction = matches!(
            stmt,
            Statement::Begin { .. }
                | Statement::Commit
                | Statement::Rollback { .. }
                | Statement::Savepoint(_)
                | Statement::ReleaseSavepoint(_)
                | Statement::Empty
        );
        if several && !controls_transaction {
            session
                .begin_implicit()
                .map_err(|e| format!("post-clone masking SQL ({source_label}) failed: {e}"))?;
        }
        session
            .execute_stmt(stmt, &[])
            .map_err(|e| format!("post-clone masking SQL ({source_label}) failed: {e}"))?;
    }
    if session.in_implicit_transaction() {
        session.execute_stmt(&Statement::Commit, &[]).map_err(|e| {
            format!("post-clone masking SQL ({source_label}) failed to commit: {e}")
        })?;
    }
    if session.tx_status_byte() != b'I' {
        return Err(format!(
            "post-clone masking SQL ({source_label}) left an uncommitted transaction open; \
             add COMMIT or remove BEGIN"
        ));
    }
    Ok(())
}

/// Serves [`BranchCommand`]s for a running `kvistdb`.
pub struct AdminServer {
    listener: UnixListener,
    path: PathBuf,
    store: KvistStore,
    history: BranchHistory,
    passwords: Option<BranchPasswords>,
    pg_addr: SocketAddr,
    expiries: Expiries,
    /// Mandatory server-wide post-clone SQL masking script (`--post-clone-sql-file`).
    post_clone_sql: Option<String>,
}

/// Create `data_dir` if necessary, and keep other users out. Returns the path for its
/// [`DataDirLock`](crate::handoff::DataDirLock), which a server needs before it opens the store.
pub fn prepare_data_dir(data_dir: &Path) -> std::io::Result<PathBuf> {
    // Other users must not read the data files or connect to the socket, which would get around
    // branch passwords. Explicitly tighten existing directories as well (DirBuilder::mode only
    // applies when creating a new directory).
    std::fs::DirBuilder::new()
        .recursive(true)
        .mode(0o700)
        .create(data_dir)?;
    std::fs::set_permissions(data_dir, std::fs::Permissions::from_mode(0o700))?;
    for name in ["kvist.data", "kvist.wal"] {
        // Created by an older version.
        let path = data_dir.join(name);
        if path.exists() {
            std::fs::set_permissions(&path, std::fs::Permissions::from_mode(0o600))?;
        }
    }
    Ok(data_dir.join(LOCK_FILE))
}

/// A path short enough for a Unix socket's `sun_path` buffer.
///
/// When `data_dir/kvistdb.sock` fits within [`MAX_SOCKET_PATH`], this uses it directly.
/// Otherwise it creates a private (`0700`) temporary directory containing a symlink `d -> data_dir`
/// so `bind`/`connect` traverses a short path while the real socket stays inside `data_dir`.
/// Dropping the guard removes the symlink and temporary directory immediately.
struct ShortSocketPath {
    path: PathBuf,
    temp_dir: Option<PathBuf>,
}

impl ShortSocketPath {
    fn new(data_dir: &Path) -> std::io::Result<Self> {
        let direct = data_dir.join(SOCKET_FILE);
        if direct.as_os_str().len() <= MAX_SOCKET_PATH {
            return Ok(Self {
                path: direct,
                temp_dir: None,
            });
        }
        let canonical = std::fs::canonicalize(data_dir)?;
        let canonical_sock = canonical.join(SOCKET_FILE);
        if canonical_sock.as_os_str().len() <= MAX_SOCKET_PATH {
            return Ok(Self {
                path: canonical_sock,
                temp_dir: None,
            });
        }

        let mut last_err = None;
        let mut bytes = [0u8; 8];
        for base in candidate_temp_dirs() {
            for _ in 0..16 {
                rand::rng().fill_bytes(&mut bytes);
                let name = format!("kv-{:016x}", u64::from_ne_bytes(bytes));
                let dir = base.join(name);
                let link = dir.join("d");
                let sock = link.join(SOCKET_FILE);
                if sock.as_os_str().len() > MAX_SOCKET_PATH {
                    break;
                }
                match std::fs::DirBuilder::new().mode(0o700).create(&dir) {
                    Ok(()) => {
                        if let Err(e) = std::os::unix::fs::symlink(&canonical, &link) {
                            let _ = std::fs::remove_dir(&dir);
                            last_err = Some(e);
                            break;
                        }
                        return Ok(Self {
                            path: sock,
                            temp_dir: Some(dir),
                        });
                    }
                    Err(e) if e.kind() == std::io::ErrorKind::AlreadyExists => continue,
                    Err(e) => {
                        last_err = Some(e);
                        break;
                    }
                }
            }
        }
        Err(last_err.unwrap_or_else(|| {
            std::io::Error::new(
                std::io::ErrorKind::InvalidInput,
                format!(
                    "cannot create a short temporary symlink for socket in {}",
                    data_dir.display()
                ),
            )
        }))
    }
}

impl Drop for ShortSocketPath {
    fn drop(&mut self) {
        if let Some(dir) = self.temp_dir.take() {
            // Unlink the symlink itself before removing the directory; never recurse.
            let _ = std::fs::remove_file(dir.join("d"));
            let _ = std::fs::remove_dir(&dir);
        }
    }
}

/// Only place ephemeral symlink directories inside an absolute parent directory where another user
/// cannot rename or replace our `0700` child directory:
/// - owned by our effective UID and not group/world-writable (`mode & 0o022 == 0`), or
/// - sticky (`0o1000`) and owned by root or our effective UID (such as `/tmp`).
fn is_safe_temp_parent(dir: &Path) -> bool {
    if !dir.is_absolute() {
        return false;
    }
    let Ok(meta) = std::fs::metadata(dir) else {
        return false;
    };
    if !meta.is_dir() {
        return false;
    }
    let uid = meta.uid();
    let mode = meta.mode() & 0o7777;
    // SAFETY: `geteuid` has no preconditions and always succeeds.
    let euid = unsafe { libc::geteuid() };
    let private_to_owner = uid == euid && (mode & 0o022) == 0;
    let sticky_shared = (mode & 0o1000) != 0 && (uid == 0 || uid == euid);
    private_to_owner || sticky_shared
}

fn candidate_temp_dirs() -> Vec<PathBuf> {
    let mut dirs = Vec::new();
    for candidate in [
        std::env::var_os("XDG_RUNTIME_DIR")
            .filter(|v| !v.is_empty())
            .map(PathBuf::from),
        Some(std::env::temp_dir()),
        Some(PathBuf::from("/tmp")),
    ]
    .into_iter()
    .flatten()
    {
        if !dirs.contains(&candidate) && is_safe_temp_parent(&candidate) {
            dirs.push(candidate);
        }
    }
    dirs
}

impl AdminServer {
    /// Bind the socket in `data_dir`, which must be locked, see [`prepare_data_dir`]. `passwords: None` prints connection strings without one.
    pub fn bind(
        data_dir: &Path,
        store: KvistStore,
        passwords: Option<BranchPasswords>,
        pg_addr: SocketAddr,
    ) -> std::io::Result<Self> {
        let real_dir = std::fs::canonicalize(data_dir).unwrap_or_else(|_| data_dir.to_path_buf());
        let path = real_dir.join(SOCKET_FILE);
        // Left behind by a server that was killed.
        if std::fs::symlink_metadata(&path).is_ok_and(|m| m.file_type().is_socket()) {
            std::fs::remove_file(&path)?;
        }
        let bind_path = ShortSocketPath::new(data_dir)?;
        let listener = StdUnixListener::bind(&bind_path.path)?;
        drop(bind_path);
        std::fs::set_permissions(&path, std::fs::Permissions::from_mode(0o600))?;
        listener.set_nonblocking(true)?;
        let this = Self {
            listener: UnixListener::from_std(listener)?,
            path,
            history: BranchHistory::new(store.clone()),
            store,
            passwords,
            pg_addr,
            expiries: Expiries::load(&real_dir)?,
            post_clone_sql: None,
        };
        // Sweep any orphaned internal masking staging branches left behind by a crash.
        sweep_orphaned_mask_branches(&this.store);
        // Classify existing branches so non-`main` branches use `WriteTier::Standard`.
        classify_branch_write_tiers(&this.store);
        // Branches that expired while the server was down must not open again.
        this.reap_expired();
        Ok(this)
    }

    /// Attach a mandatory server-wide post-clone masking SQL script that runs on every
    /// `branch create` and `branch reset`.
    pub fn with_post_clone_sql(mut self, sql: Option<String>) -> Self {
        self.post_clone_sql = sql;
        self
    }

    /// Delete every branch whose time is up.
    fn reap_expired(&self) {
        let mut by_id = self.expiries.lock();
        let now = now_ms();
        if by_id.values().all(|at| *at > now) {
            return;
        }
        for branch in self.store.list_branches() {
            let expired = by_id.get(&branch.id).is_some_and(|at| *at <= now);
            if !expired || branch.name == DEFAULT_BRANCH || is_internal_mask_branch(&branch.name) {
                continue;
            }
            if let Err(e) = self.store.delete_branch(&branch.name) {
                eprintln!("kvistdb: cannot delete expired branch {}: {e}", branch.name);
                continue;
            }
            tracing::info!(branch = %branch.name, "deleted expired branch");
        }
        // Forget branches that are gone. A failed deletion stays, to be tried again.
        let live: Vec<u64> = self.store.list_branches().iter().map(|b| b.id).collect();
        by_id.retain(|id, _| live.contains(id));
        if let Err(e) = self.expiries.save(&by_id) {
            tracing::warn!(error = %e, "cannot save branch expiry times");
        }
    }

    pub async fn serve(self) {
        let this = Arc::new(self);
        let mut reap = tokio::time::interval(REAP_INTERVAL);
        reap.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Delay);
        loop {
            let accepted = tokio::select! {
                accepted = this.listener.accept() => accepted,
                _ = reap.tick() => {
                    let this = Arc::clone(&this);
                    let _ = tokio::task::spawn_blocking(move || {
                        this.reap_expired();
                        this.history.forget_unused();
                    }).await;
                    continue;
                }
            };
            let stream = match accepted {
                Ok((stream, _)) => stream,
                Err(e) => {
                    tracing::warn!(error = %e, "branch command socket failed to accept");
                    tokio::time::sleep(Duration::from_millis(100)).await;
                    continue;
                }
            };
            let this = Arc::clone(&this);
            tokio::spawn(async move {
                let (rd, mut wr) = stream.into_split();
                let mut line = String::new();
                let mut rd = tokio::io::BufReader::new(rd.take(MAX_REQUEST_BYTES));
                let read = rd.read_line(&mut line).await;
                let too_long = rd.get_ref().limit() == 0 && !line.ends_with('\n');
                let reply = match serde_json::from_str::<BranchCommand>(&line) {
                    _ if read.is_err() => Err("invalid request: not UTF-8 text".into()),
                    _ if too_long => Err(format!(
                        "invalid request: longer than {MAX_REQUEST_BYTES} bytes"
                    )),
                    Ok(cmd) => tokio::task::spawn_blocking(move || this.run(cmd))
                        .await
                        .unwrap_or_else(|e| Err(e.to_string())),
                    Err(e) => Err(format!("invalid request: {e}")),
                };
                let reply = match reply {
                    Ok(s) => Reply::Ok(s),
                    Err(s) => Reply::Error(s),
                };
                if let Ok(mut out) = serde_json::to_vec(&reply) {
                    out.push(b'\n');
                    let _ = wr.write_all(&out).await;
                }
                // A client that is still writing would get a broken pipe instead of the answer.
                if too_long {
                    rd.get_mut().set_limit(MAX_DRAIN_BYTES);
                    let mut sink = tokio::io::sink();
                    let drain = tokio::io::copy(&mut rd, &mut sink);
                    let _ = tokio::time::timeout(Duration::from_secs(5), drain).await;
                }
            });
        }
    }

    /// `create` stores names in lower case, so accept `MyAgent` for `myagent` everywhere. Branches
    /// made by older versions can have other names; those match exactly.
    fn find(&self, name: String) -> String {
        if self.store.branch_id(&name).is_some() {
            return name;
        }
        normalize_slug(&name).unwrap_or(name)
    }

    fn entry(&self, branch: BranchInfo, by_id: &BTreeMap<u64, u64>) -> BranchEntry {
        BranchEntry {
            expires_at_ms: by_id.get(&branch.id).copied(),
            name: branch.name,
            head_commit: branch.head.0,
            id: branch.id,
            created_at_ms: branch.created_at_ms,
        }
    }

    fn existing_id(&self, name: &str) -> Result<u64, String> {
        self.store
            .branch_id(name)
            .ok_or_else(|| StoreError::BranchNotFound(name.to_string()).to_string())
    }

    fn set_ttl(
        &self,
        by_id: &mut BTreeMap<u64, u64>,
        name: &str,
        ttl_secs: Option<u64>,
    ) -> Result<(), String> {
        if name == DEFAULT_BRANCH {
            return Err(format!("{DEFAULT_BRANCH} cannot expire"));
        }
        let expires_at_ms = ttl_secs.map(expiry_from_ttl).transpose()?;
        let id = self.existing_id(name)?;
        self.expiries
            .set(by_id, id, expires_at_ms)
            .map_err(|e| format!("cannot save when {name} expires: {e}"))
    }

    fn delete(&self, name: &str, expected_id: Option<u64>) -> Result<(), String> {
        let mut by_id = self.expiries.lock();
        let id = self.existing_id(name)?;
        if expected_id.is_some_and(|want| want != id) {
            return Err(StoreError::BranchNotFound(name.to_string()).to_string());
        }
        self.store.delete_branch(name).map_err(|e| e.to_string())?;
        // The branch is gone either way, and its id is never used again.
        if let Err(e) = self.expiries.set(&mut by_id, id, None) {
            tracing::warn!(error = %e, "cannot save branch expiry times");
        }
        Ok(())
    }

    fn create_branch_from_spec(
        &self,
        dest: &str,
        from: &str,
        at: Option<&str>,
        at_commit: Option<u64>,
        now: u64,
    ) -> Result<CommitId, String> {
        match (at, at_commit) {
            (Some(_), Some(_)) => Err("use either at or at_commit".into()),
            (Some(at), None) => {
                let ts = parse_as_of_timestamp_ms(at, now).map_err(|e| e.to_string())?;
                match self.store.create_branch_at_time(dest, from, ts) {
                    Err(StoreError::BeforeHistory { oldest_ms, .. }) => {
                        let oldest = chrono::DateTime::from_timestamp_millis(oldest_ms as i64)
                            .unwrap_or_default();
                        Err(format!(
                            "{from} has no history that far back; it starts at {}",
                            oldest.format("%Y-%m-%d %H:%M:%S UTC")
                        ))
                    }
                    created => created.map_err(|e| e.to_string()),
                }
            }
            (None, Some(commit)) => {
                let commit = CommitId(commit);
                if !self
                    .store
                    .branch_contains_commit(from, commit)
                    .map_err(|e| e.to_string())?
                {
                    return Err(format!(
                        "commit {} is not in the history of {from}",
                        commit.0
                    ));
                }
                self.store
                    .create_branch_at_commit(dest, commit, now)
                    .map_err(|e| e.to_string())
            }
            (None, None) => self
                .store
                .create_branch(dest, from)
                .map_err(|e| e.to_string()),
        }
    }

    fn apply_masking_hooks(
        &self,
        staging_branch: &str,
        client_mask_sql: Option<&str>,
    ) -> Result<(), String> {
        if let Some(server_sql) = self.post_clone_sql.as_deref() {
            run_mask_sql_script(
                &self.store,
                staging_branch,
                server_sql,
                "--post-clone-sql-file",
            )?;
            if client_mask_sql.is_some() {
                // Sever ancestry to unmasked source commits before running client-supplied SQL so
                // `--mask-sql` cannot read unmasked rows via `AS OF` / `kvist.as_of_commit`.
                self.store
                    .publish_branch_root(
                        staging_branch,
                        None,
                        staging_branch,
                        false,
                        false,
                        "post-clone mask barrier",
                    )
                    .map_err(|e| format!("post-clone masking barrier failed: {e}"))?;
            }
        }
        if let Some(client_sql) = client_mask_sql {
            run_mask_sql_script(&self.store, staging_branch, client_sql, "--mask-sql")?;
        }
        Ok(())
    }

    fn run(&self, cmd: BranchCommand) -> Result<serde_json::Value, String> {
        self.reap_expired();
        match cmd {
            BranchCommand::Create {
                name,
                from,
                at,
                at_commit,
                ttl_secs,
                mask_sql,
            } => {
                if let Some(ttl) = ttl_secs {
                    expiry_from_ttl(ttl)?;
                }
                let name = normalize_slug(&name).map_err(|e| e.to_string())?;
                let from = self.find(from);
                reject_internal_branch(&from)?;
                let now = chrono::Utc::now().timestamp_millis().max(0) as u64;
                let has_masking = self.post_clone_sql.is_some() || mask_sql.is_some();
                if !has_masking {
                    // Fast path when no masking hook is configured: zero overhead.
                    // Keeps the new branch from being deleted, and another one from taking its
                    // name, before its time limit is set.
                    let mut by_id = ttl_secs.map(|_| self.expiries.lock());
                    self.create_branch_from_spec(&name, &from, at.as_deref(), at_commit, now)?;
                    if name != DEFAULT_BRANCH {
                        let _ = self.store.set_branch_write_tier(&name, WriteTier::Standard);
                    }
                    if let Some(by_id) = &mut by_id
                        && let Err(e) = self.set_ttl(by_id, &name, ttl_secs)
                    {
                        let _ = self.store.delete_branch(&name);
                        return Err(e);
                    }
                    return self.url(&name).map(Into::into);
                }

                if let Some(ref client_sql) = mask_sql {
                    validate_client_mask_sql(client_sql)?;
                }
                // Fail fast before running masking if the target branch already exists.
                if self.store.branch_id(&name).is_some() {
                    return Err(StoreError::BranchAlreadyExists(name).to_string());
                }

                let staging = new_staging_branch_name();
                self.create_branch_from_spec(&staging, &from, at.as_deref(), at_commit, now)?;
                let mut guard = StagingBranchGuard::new(self.store.clone(), staging.clone());
                if name != DEFAULT_BRANCH {
                    let _ = self
                        .store
                        .set_branch_write_tier(&staging, WriteTier::Standard);
                }

                self.apply_masking_hooks(&staging, mask_sql.as_deref())?;

                // Publish atomically as one masked commit with no unmasked ancestor history so
                // neither transient readers nor `AS OF` time travel can see unmasked source rows.
                let mut by_id = ttl_secs.map(|_| self.expiries.lock());
                self.store
                    .publish_branch_root(
                        &name,
                        None,
                        &staging,
                        true,
                        false,
                        format!("create masked branch {name} from {from}"),
                    )
                    .map_err(|e| e.to_string())?;
                if name != DEFAULT_BRANCH {
                    let _ = self.store.set_branch_write_tier(&name, WriteTier::Standard);
                }
                if let Some(by_id) = &mut by_id
                    && let Err(e) = self.set_ttl(by_id, &name, ttl_secs)
                {
                    let _ = self.store.delete_branch(&name);
                    return Err(e);
                }
                guard.cleanup();
                self.url(&name).map(Into::into)
            }
            BranchCommand::List => {
                let by_id = self.expiries.lock();
                let branches = self.store.list_branches();
                to_value(
                    &branches
                        .into_iter()
                        .filter(|b| !is_internal_mask_branch(&b.name))
                        .map(|b| self.entry(b, &by_id))
                        .collect::<Vec<_>>(),
                )
            }
            BranchCommand::Info { name } => {
                let name = self.find(name);
                reject_internal_branch(&name)?;
                let by_id = self.expiries.lock();
                let branches = self.store.list_branches();
                let branch = branches
                    .into_iter()
                    .find(|b| b.name == name)
                    .ok_or_else(|| StoreError::BranchNotFound(name.clone()).to_string())?;
                to_value(&BranchDetails {
                    url: self.url(&name)?,
                    entry: self.entry(branch, &by_id),
                })
            }
            BranchCommand::SetTtl { name, ttl_secs } => {
                let name = self.find(name);
                reject_internal_branch(&name)?;
                self.set_ttl(&mut self.expiries.lock(), &name, ttl_secs)?;
                Ok(serde_json::Value::Null)
            }
            BranchCommand::Commits {
                name,
                limit,
                before_commit,
                before,
                since,
            } => {
                let name = self.find(name);
                reject_internal_branch(&name)?;
                let now = now_ms();
                let time = |at: Option<String>| {
                    let ms = at.map(|at| parse_as_of_timestamp_ms(&at, now));
                    ms.transpose().map_err(|e| e.to_string())
                };
                let range = HistoryRange {
                    before_commit: before_commit.map(CommitId),
                    before_ms: time(before)?,
                    since_ms: time(since)?,
                };
                let limit = limit.min(MAX_COMMITS);
                let page = (self.history)
                    .commits(&name, range, limit)
                    .map_err(|e| e.to_string())?;
                let commits = page.commits.into_iter().map(CommitEntry::from);
                to_value(&commits.collect::<Vec<_>>())
            }
            BranchCommand::Url { name } => {
                let name = self.find(name);
                reject_internal_branch(&name)?;
                self.url(&name).map(Into::into)
            }
            BranchCommand::Reset {
                name,
                from,
                mask_sql,
            } => {
                let (name, from) = (self.find(name), self.find(from));
                reject_internal_branch(&name)?;
                reject_internal_branch(&from)?;
                if name == from {
                    return Err(format!(
                        "cannot reset '{name}' to itself; pass another branch with --from"
                    ));
                }
                let has_masking = self.post_clone_sql.is_some() || mask_sql.is_some();
                if !has_masking {
                    self.store
                        .reset_branch_to_branch(&name, &from)
                        .map_err(|e| e.to_string())?;
                    let tier = if name == DEFAULT_BRANCH {
                        WriteTier::Protected
                    } else {
                        WriteTier::Standard
                    };
                    let _ = self.store.set_branch_write_tier(&name, tier);
                    return Ok(format!("Reset {name} to {from}").into());
                }

                if let Some(ref client_sql) = mask_sql {
                    validate_client_mask_sql(client_sql)?;
                }
                // Verify target and source exist before staging, and pin target branch ID so a
                // concurrent delete+recreate cannot be overwritten.
                let expected_id = self.existing_id(&name)?;
                self.store.branch_head(&from).map_err(|e| e.to_string())?;

                let staging = new_staging_branch_name();
                self.store
                    .create_branch(&staging, &from)
                    .map_err(|e| e.to_string())?;
                let mut guard = StagingBranchGuard::new(self.store.clone(), staging.clone());
                if name != DEFAULT_BRANCH {
                    let _ = self
                        .store
                        .set_branch_write_tier(&staging, WriteTier::Standard);
                }

                self.apply_masking_hooks(&staging, mask_sql.as_deref())?;

                // Atomically point `name` at the masked root while preserving its branch ID
                // (and therefore its password/connection string). `keep_parent: false` ensures
                // `AS OF` time travel on `name` cannot reach pre-mask commits.
                self.store
                    .publish_branch_root(
                        &name,
                        Some(expected_id),
                        &staging,
                        false,
                        false,
                        format!("reset branch {name} to {from} (masked)"),
                    )
                    .map_err(|e| e.to_string())?;
                let tier = if name == DEFAULT_BRANCH {
                    WriteTier::Protected
                } else {
                    WriteTier::Standard
                };
                let _ = self.store.set_branch_write_tier(&name, tier);
                guard.cleanup();
                Ok(format!("Reset {name} to {from}").into())
            }
            BranchCommand::Delete { name, id } => {
                let name = self.find(name);
                reject_internal_branch(&name)?;
                self.delete(&name, id)?;
                Ok(format!("Deleted {name}").into())
            }
            BranchCommand::Diff {
                name,
                base,
                samples,
            } => {
                let (name, base) = (self.find(name), self.find(base));
                reject_internal_branch(&name)?;
                reject_internal_branch(&base)?;
                let diff = DiffOptions::with_samples(samples)
                    .and_then(|options| branch_diff(&self.store, &base, &name, options));
                to_value(&diff.map_err(|e| e.to_string())?)
            }
            BranchCommand::DiffSql {
                name,
                base,
                two_way,
            } => {
                let (name, base) = (self.find(name), self.find(base));
                reject_internal_branch(&name)?;
                reject_internal_branch(&base)?;
                let mode = if two_way {
                    DiffBaseMode::TwoWay
                } else {
                    DiffBaseMode::ThreeWay
                };
                let diff = branch_diff_sql(&self.store, &base, &name, mode);
                to_value(&diff.map_err(|e| e.to_string())?)
            }
        }
    }

    fn url(&self, branch: &str) -> Result<String, String> {
        reject_internal_branch(branch)?;
        self.store.branch_head(branch).map_err(|e| e.to_string())?;
        let user = if branch == DEFAULT_BRANCH {
            "postgres".to_string()
        } else {
            format!("postgres%40{branch}")
        };
        let password = match &self.passwords {
            Some(p) => format!(
                ":{}",
                p.password_for(branch)
                    .ok_or_else(|| format!("branch not found: {branch}"))?
            ),
            None => String::new(),
        };
        // A wildcard listen address is not something a client can connect to.
        let mut addr = self.pg_addr;
        if addr.ip().is_unspecified() {
            addr.set_ip(match addr.ip() {
                IpAddr::V4(_) => Ipv4Addr::LOCALHOST.into(),
                IpAddr::V6(_) => Ipv6Addr::LOCALHOST.into(),
            });
        }
        Ok(format!("postgresql://{user}{password}@{addr}/postgres"))
    }
}

fn to_value<T: Serialize>(v: &T) -> Result<serde_json::Value, String> {
    serde_json::to_value(v).map_err(|e| e.to_string())
}

impl Drop for AdminServer {
    fn drop(&mut self) {
        let _ = std::fs::remove_file(&self.path);
    }
}

/// Send one command to the server running on `data_dir`.
pub fn send_command(data_dir: &Path, cmd: &BranchCommand) -> Result<serde_json::Value, String> {
    let cannot_reach = |e: std::io::Error| {
        format!(
            "cannot reach kvistdb on {} ({e}). Is the server running? \
             Use --data-dir if its data is somewhere else.",
            data_dir.display()
        )
    };
    let connect_path = ShortSocketPath::new(data_dir).map_err(cannot_reach)?;
    let mut stream = StdUnixStream::connect(&connect_path.path).map_err(cannot_reach)?;
    drop(connect_path);
    let mut line = serde_json::to_vec(cmd).map_err(|e| e.to_string())?;
    line.push(b'\n');
    stream.write_all(&line).map_err(|e| e.to_string())?;
    let mut reply = String::new();
    BufReader::new(stream.take(64 * 1024 * 1024))
        .read_line(&mut reply)
        .map_err(|e| e.to_string())?;
    match serde_json::from_str(&reply) {
        Ok(Reply::Ok(s)) => Ok(s),
        Ok(Reply::Error(s)) => Err(s),
        Err(_) => Err("kvistdb closed the connection without an answer".into()),
    }
}
