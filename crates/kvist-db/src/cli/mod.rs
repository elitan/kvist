//! The `kvistdb` command: branch commands for people, scripts and AI agents, against a local
//! `kvistdb` or a remote Kvist server.

mod args;
mod connect;
mod env_file;
mod exec;
mod git;
mod ha;
mod import;
mod local;
pub mod mcp;
mod remote;
mod sql_split;
mod sync;
mod verify;

use std::collections::BTreeSet;
use std::io::Write;
use std::path::PathBuf;
use std::time::Duration;

use serde::Serialize;
use serde_json::json;

pub use args::{
    ADMIN_TOKEN_VAR, Action, Command, DEFAULT_DRAIN_TIMEOUT, DRAIN_TIMEOUT_VAR,
    HA_ADVERTISE_PG_VAR, HA_ADVERTISE_REPL_VAR, HA_CLUSTER_ID_VAR, HA_CONFIG_STORE_VAR,
    HA_NODE_ID_VAR, HA_REPL_LISTEN_VAR, HA_REPL_SECRET_VAR, HA_ROLE_VAR, HA_SYNC_MODE_VAR,
    HA_SYNC_STANDBYS_VAR, HA_URL_VAR, HTTP_LISTEN_VAR, HaAction, HaCommand, HaServeOptions,
    MAX_BRANCH_BYTES_VAR, MAX_QUERY_MEMORY_MB_VAR, MaskHook, POST_CLONE_SQL_FILE_VAR,
    STANDARD_BRANCH_IDLE_IN_TX_TIMEOUT_MS_VAR, STANDARD_BRANCH_MAX_CONCURRENT_QUERIES_VAR,
    STANDARD_BRANCH_STATEMENT_TIMEOUT_MS_VAR, STANDARD_BRANCH_TRANSACTION_TIMEOUT_MS_VAR,
    STANDARD_BRANCH_WORK_MEM_MB_VAR, ServeOptions, USAGE, default_max_query_memory_mb, parse_args,
    parse_drain_timeout, parse_ha_timeout, parse_max_branch_bytes, parse_ttl,
};
pub use exec::{ChildCommand, ExecOptions};
pub use git::git_branch_slug;
pub use ha::{HaClient, PromoteReply, StepDownReply, describe_status, run_ha};
pub use import::{ImportOptions, ImportTarget};
pub use local::Local;
pub use remote::Remote;
pub use sync::SyncOptions;
pub use verify::{VerifyReport, run_verify, verify_dir};

use crate::{BranchDiff, Change, PgError, RowSample, SchemaDiffSql, WireQueryResult};

/// Which server to manage.
#[derive(Clone)]
pub enum Target {
    /// The `kvistdb` running on this data directory.
    Local { data_dir: PathBuf },
    /// A Kvist server's REST API.
    Remote {
        url: String,
        api_key: Option<String>,
        project: Option<String>,
    },
}

// Written by hand to keep the key out of logs.
impl std::fmt::Debug for Target {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            Self::Local { data_dir } => f.debug_tuple("Local").field(data_dir).finish(),
            Self::Remote { url, project, .. } => f
                .debug_struct("Remote")
                .field("url", &without_secrets(url))
                .field("project", project)
                .finish_non_exhaustive(),
        }
    }
}

impl Target {
    pub fn open(&self) -> Result<Box<dyn Backend>, String> {
        Ok(match self {
            Self::Local { data_dir } => Box::new(Local::new(data_dir.clone())),
            Self::Remote {
                url,
                api_key,
                project,
            } => Box::new(Remote::new(url, api_key.clone(), project.clone())?),
        })
    }
}

/// A URL for an error message. People mix up the address of the server with a connection string or a
/// key, so only the parts are shown that can not be a secret.
fn without_secrets(url: &str) -> String {
    let parts = url.split_once("://");
    let Some((scheme, rest)) = parts.filter(|(s, _)| s.bytes().all(|b| b.is_ascii_alphabetic()))
    else {
        return "***".into();
    };
    // A password may contain any character, also those that end a password in a proper URL.
    let (user, rest) = match rest.rsplit_once('@') {
        Some((user, _)) if user.contains(['?', '#']) => return format!("{scheme}://***"),
        Some((_, rest)) => ("***@", rest),
        None => ("", rest),
    };
    let (rest, cut) = match rest.find(['?', '#']) {
        Some(end) => (&rest[..end], "..."),
        None => (rest, ""),
    };
    // `user:password` without a host looks like a host with a strange port.
    let host = rest.split('/').next().unwrap_or_default();
    let port = host.rsplit(']').next().and_then(|h| h.split_once(':'));
    if port.is_some_and(|(_, port)| port.parse::<u16>().is_err()) {
        return format!("{scheme}://***");
    }
    format!("{scheme}://{user}{rest}{cut}")
}

/// A branch as printed by `--json` and returned by the MCP tools.
#[derive(Clone, PartialEq, Serialize)]
#[serde(rename_all = "camelCase")]
pub struct Branch {
    pub name: String,
    /// Tells a branch apart from a later one with the same name.
    pub id: String,
    /// Only known on a remote server.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub parent: Option<String>,
    pub created_at: String,
    pub expires_at: Option<String>,
    /// Cannot be deleted. `main` of a local server counts as protected.
    pub protected: bool,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub url: Option<String>,
}

// Written by hand to keep the password out of logs.
impl std::fmt::Debug for Branch {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("Branch")
            .field("name", &self.name)
            .field("id", &self.id)
            .field("parent", &self.parent)
            .field("created_at", &self.created_at)
            .field("expires_at", &self.expires_at)
            .field("protected", &self.protected)
            .finish_non_exhaustive()
    }
}

/// The operations that work the same on a local and a remote server. `None` for a branch to copy
/// or compare with means the server's default: `main`, or the parent on a remote server.
pub trait Backend: Send {
    /// The branch, or `None` if it does not exist.
    fn find(&self, name: &str) -> Result<Option<Branch>, String>;
    fn list(&self) -> Result<Vec<Branch>, String>;
    fn create(
        &self,
        name: &str,
        from: Option<&str>,
        at: Option<&str>,
        ttl: Option<Duration>,
    ) -> Result<Branch, String>;
    /// Create a branch with an optional per-command post-clone SQL masking script.
    fn create_with_mask(
        &self,
        name: &str,
        from: Option<&str>,
        at: Option<&str>,
        ttl: Option<Duration>,
        mask_sql: Option<&str>,
    ) -> Result<Branch, String> {
        if mask_sql.is_some() {
            return Err(
                "--mask-sql and --mask-file are currently supported on local kvistdb servers only"
                    .into(),
            );
        }
        self.create(name, from, at, ttl)
    }
    /// Delete the branch `ttl` from now.
    fn set_ttl(&self, name: &str, ttl: Duration) -> Result<Branch, String>;
    /// Connection string with password.
    fn url(&self, name: &str) -> Result<String, String>;
    fn reset(&self, name: &str, from: Option<&str>) -> Result<Branch, String>;
    /// Reset a branch with an optional per-command post-clone SQL masking script.
    fn reset_with_mask(
        &self,
        name: &str,
        from: Option<&str>,
        mask_sql: Option<&str>,
    ) -> Result<Branch, String> {
        if mask_sql.is_some() {
            return Err(
                "--mask-sql and --mask-file are currently supported on local kvistdb servers only"
                    .into(),
            );
        }
        self.reset(name, from)
    }
    /// With `id`, only delete the branch if it is still that one.
    fn delete(&self, name: &str, id: Option<&str>) -> Result<(), String>;
    /// What the branch changed compared to `base`, with up to `samples` rows of each table.
    fn diff(
        &self,
        name: &str,
        base: Option<&str>,
        samples: Option<usize>,
    ) -> Result<BranchDiff, String>;
    /// Runnable PostgreSQL DDL for schema changes on `name` compared to `base`
    /// (3-way from `merge_base` by default, or 2-way when `two_way` is true).
    fn diff_sql(
        &self,
        _name: &str,
        _base: Option<&str>,
        _two_way: bool,
    ) -> Result<SchemaDiffSql, String> {
        Err("branch diff --sql is not supported by this backend".into())
    }
    /// Run SQL. With `read_only`, refuse anything but plain reads.
    fn query(&self, name: &str, sql: &str, read_only: bool) -> Result<WireQueryResult, PgError>;

    fn info(&self, name: &str) -> Result<Branch, String> {
        self.find(name)?
            .ok_or_else(|| format!("branch not found: {name}"))
    }
}

fn resolve_mask_hook(mask: Option<&MaskHook>) -> Result<Option<String>, String> {
    match mask {
        None => Ok(None),
        Some(MaskHook::Sql(sql)) => {
            crate::admin::validate_client_mask_sql(sql)?;
            Ok(Some(sql.clone()))
        }
        Some(MaskHook::File(path)) => {
            let sql =
                crate::admin::load_mask_sql_file(path, crate::admin::MAX_CLIENT_MASK_SQL_BYTES)?;
            Ok(Some(sql))
        }
    }
}

/// Run a branch command. Returns the exit code: that of the child for `exec`, else 0.
pub fn run_branch(
    target: &Target,
    json: bool,
    action: &Action,
    out: &mut dyn Write,
) -> Result<u8, String> {
    let backend = target.open()?;
    let backend = backend.as_ref();
    let (value, text) = match action {
        Action::Create {
            name,
            from,
            at,
            ttl,
            mask,
        } => {
            let mask_sql = resolve_mask_hook(mask.as_ref())?;
            let branch = backend.create_with_mask(
                name,
                from.as_deref(),
                at.as_deref(),
                *ttl,
                mask_sql.as_deref(),
            )?;
            let url = branch.url.clone().unwrap_or_default();
            (json!(branch), url)
        }
        Action::List => {
            let branches = backend.list()?;
            let names: Vec<&str> = branches.iter().map(|b| b.name.as_str()).collect();
            let names = names.join("\n");
            (json!({ "branches": branches }), names)
        }
        Action::Info { name } => {
            let branch = backend.info(name)?;
            let text = describe(&branch);
            (json!(branch), text)
        }
        Action::Url { name } => {
            let url = backend.url(name)?;
            (json!({ "name": name, "url": url }), url)
        }
        Action::Diff {
            name,
            base,
            samples: _,
            sql: true,
            two_way,
        } => {
            let diff = backend.diff_sql(name, base.as_deref(), *two_way)?;
            if json {
                writeln!(out, "{}", json!(diff)).map_err(|e| e.to_string())?;
            } else {
                for warning in &diff.warnings {
                    eprintln!("Warning: {warning}");
                }
                if !diff.sql.is_empty() {
                    writeln!(out, "{}", diff.sql).map_err(|e| e.to_string())?;
                }
            }
            return Ok(0);
        }
        Action::Diff {
            name,
            base,
            samples,
            sql: false,
            two_way: _,
        } => {
            let diff = backend.diff(name, base.as_deref(), *samples)?;
            let text = describe_diff(&diff);
            (json!(diff), text)
        }
        Action::Reset {
            name,
            from,
            mask,
            exec: Some(command),
        } => {
            let mask_sql = resolve_mask_hook(mask.as_ref())?;
            let report = exec::reset_and_exec(
                backend,
                name,
                from.as_deref(),
                mask_sql.as_deref(),
                command,
                json,
            )?;
            if json {
                writeln!(out, "{}", json!(report)).map_err(|e| e.to_string())?;
            }
            return Ok(report.exit_code);
        }
        Action::Reset {
            name,
            from,
            mask,
            exec: None,
        } => {
            let mask_sql = resolve_mask_hook(mask.as_ref())?;
            let branch = backend.reset_with_mask(name, from.as_deref(), mask_sql.as_deref())?;
            let from = from.as_deref().or(branch.parent.as_deref());
            let text = format!("Reset {} to {}", branch.name, from.unwrap_or("main"));
            (json!(branch), text)
        }
        Action::Delete { name } => {
            backend.delete(name, None)?;
            let text = format!("Deleted {name}");
            (json!({ "name": name, "deleted": true }), text)
        }
        Action::Sync(options) if options.status => {
            let status = sync::status(backend, options)?;
            let text = sync::describe_status(&status);
            (json!(status), text)
        }
        Action::Sync(options) => {
            let synced = sync::sync(backend, options)?;
            if !json {
                // Standard output is for the connection string, as with `create`.
                eprintln!("{}", sync::describe_sync(&synced, &options.parent));
            }
            let url = synced.branch.url.clone().unwrap_or_default();
            (json!(synced), url)
        }
        Action::Exec(options) => {
            let report = exec::exec(backend, options, json)?;
            if json {
                writeln!(out, "{}", json!(report)).map_err(|e| e.to_string())?;
            }
            return Ok(report.exit_code);
        }
    };
    if json {
        writeln!(out, "{value}")
    } else {
        writeln!(out, "{text}")
    }
    .map_err(|e| e.to_string())?;
    Ok(0)
}

/// Run an SQL script on a branch and print what it did.
pub fn run_import(
    target: &ImportTarget,
    json: bool,
    options: &ImportOptions,
    out: &mut dyn Write,
) -> Result<u8, String> {
    import::import(target, options, json, out).map(|()| 0)
}

fn describe(b: &Branch) -> String {
    let mut lines = vec![format!("Name:     {}", b.name)];
    if let Some(parent) = &b.parent {
        lines.push(format!("Parent:   {parent}"));
    }
    lines.push(format!("Created:  {}", b.created_at));
    lines.push(format!(
        "Expires:  {}",
        b.expires_at.as_deref().unwrap_or("never")
    ));
    if let Some(url) = &b.url {
        lines.push(format!("URL:      {url}"));
    }
    lines.join("\n")
}

fn describe_diff(diff: &BranchDiff) -> String {
    if diff.identical {
        return format!("No differences between {} and {}", diff.branch, diff.base);
    }
    // The default database goes without saying.
    let of_database = |name: &str| match name {
        "postgres" => String::new(),
        name => format!(" in database {name}"),
    };
    let mut parts = Vec::new();
    for c in &diff.schema {
        let change = match c.change {
            Change::Added => "Added",
            Change::Removed => "Removed",
            Change::Modified => "Changed",
        };
        let place = of_database(&c.database);
        parts.push(format!("{change} {} {}{place}\n{}", c.kind, c.name, c.diff));
    }
    for t in &diff.tables {
        let place = of_database(&t.database);
        let at_least = if t.truncated { "at least " } else { "" };
        let mut lines = vec![format!(
            "Rows of {}{place}: {at_least}{} added, {} removed, {} modified",
            t.name, t.added, t.removed, t.modified
        )];
        if !t.not_compared.is_empty() {
            let columns = t.not_compared.join(", ");
            lines.push(format!("  (new columns not compared: {columns})"));
        }
        lines.extend(t.samples.iter().map(describe_row));
        if (t.samples.len() as u64) < t.added + t.removed + t.modified {
            lines.push("  ...".into());
        }
        parts.push(lines.join("\n"));
    }
    parts.join("\n\n")
}

fn describe_row(row: &RowSample) -> String {
    let (before, after) = (row.before.as_ref(), row.after.as_ref());
    let sign = match row.change {
        Change::Added => '+',
        Change::Removed => '-',
        Change::Modified => '~',
    };
    let text = |value: &Option<String>| match value {
        Some(text) => format!("{text:?}"),
        None => "NULL".into(),
    };
    let names = before
        .into_iter()
        .chain(after)
        .flat_map(|cells| cells.keys());
    let names: BTreeSet<&String> = names.collect();
    let cells = names.into_iter().map(|name| {
        let old = before.and_then(|cells| cells.get(name));
        let new = after.and_then(|cells| cells.get(name));
        match (old, new) {
            (Some(old), Some(new)) if old != new => {
                format!("{name}={} -> {}", text(old), text(new))
            }
            (Some(value), _) | (_, Some(value)) => format!("{name}={}", text(value)),
            (None, None) => String::new(),
        }
    });
    format!("  {sign} {}", cells.collect::<Vec<_>>().join(", "))
}

/// `ms` since 1970 as an RFC 3339 time.
fn rfc3339(ms: u64) -> String {
    i64::try_from(ms)
        .ok()
        .and_then(chrono::DateTime::from_timestamp_millis)
        .unwrap_or_default()
        .to_rfc3339_opts(chrono::SecondsFormat::Millis, true)
}
