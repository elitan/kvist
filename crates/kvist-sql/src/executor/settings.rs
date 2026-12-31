//! What a connection starts with, and going back to it.

use std::ops::{Deref, DerefMut};
use std::time::Duration;

use super::*;
use crate::parameters::{
    REPORTED, check_custom_name, check_value, is_without_effect, not_at_startup,
};
use crate::plpgsql::{Notice, Severity};
use crate::time_zone::{SessionZone, ZoneGuard, use_zone};

/// The settings of a session by their name in lower case.
#[derive(Debug, Clone, Default)]
pub(super) struct Settings {
    values: HashMap<String, String>,
    /// Grows whenever a value may have changed.
    version: u64,
    /// The time zone that belongs to a name, so that it is not looked up for every statement.
    zone: RefCell<Option<(String, Option<Arc<SessionZone>>)>>,
    /// Parsed `work_mem` bytes cached by `version` so statements never re-parse or hash-lookup
    /// `"work_mem"` on every query.
    work_mem_cache: Cell<Option<(u64, Option<u64>)>>,
}

impl Deref for Settings {
    type Target = HashMap<String, String>;

    fn deref(&self) -> &Self::Target {
        &self.values
    }
}

impl DerefMut for Settings {
    fn deref_mut(&mut self) -> &mut Self::Target {
        self.version += 1;
        &mut self.values
    }
}

impl PartialEq for Settings {
    fn eq(&self, other: &Self) -> bool {
        self.values == other.values
    }
}

impl FromIterator<(String, String)> for Settings {
    fn from_iter<I: IntoIterator<Item = (String, String)>>(settings: I) -> Self {
        Self {
            values: settings.into_iter().collect(),
            version: 0,
            zone: RefCell::default(),
            work_mem_cache: Cell::new(None),
        }
    }
}

/// Fails unless clients can choose this setting when they connect.
fn check_startup_name(name: &str) -> SqlResult<()> {
    let is_ours = matches!(
        name,
        "kvist.as_of_commit" | "kvist.branch" | "kvist.track_reads"
    );
    if is_ours || fixed_setting(name).is_some() || is_without_effect(name) {
        Ok(())
    } else if name.contains('.') && !name.starts_with("kvist.") {
        check_custom_name(name)
    } else {
        Err(not_at_startup(name))
    }
}

impl Settings {
    /// These settings, but with UTC as the time zone.
    pub(super) fn in_utc(&self) -> Self {
        let mut settings = self.clone();
        settings.insert("timezone".into(), "UTC".into());
        settings
    }

    /// What `timezone` is. `None` is UTC.
    pub(super) fn time_zone(&self) -> Option<Arc<SessionZone>> {
        let name = self.values.get("timezone").filter(|name| *name != "UTC")?;
        let mut known = self.zone.borrow_mut();
        match &*known {
            Some((known, zone)) if known == name => zone.clone(),
            _ => {
                let zone = SessionZone::of_name(name);
                *known = Some((name.clone(), zone.clone()));
                zone
            }
        }
    }

    /// Cached parsed `work_mem` bytes (`None` if not explicitly configured on this session).
    pub(super) fn parsed_work_mem_bytes(&self) -> SqlResult<Option<u64>> {
        if let Some((ver, cached)) = self.work_mem_cache.get()
            && ver == self.version
        {
            return Ok(cached);
        }
        let parsed = self
            .values
            .get("work_mem")
            .map(|v| crate::memory::parse_work_mem_bytes(v))
            .transpose()?;
        self.work_mem_cache.set(Some((self.version, parsed)));
        Ok(parsed)
    }
}

impl Session {
    /// The time zone that values are read and shown in, for [`use_zone`]. `None` is UTC.
    pub fn time_zone(&self) -> Option<Arc<SessionZone>> {
        self.settings.time_zone()
    }

    /// Pending `set_config('timezone', ...)` value queued on this session, if any.
    #[inline]
    pub(super) fn pending_time_zone(&self) -> Option<Option<Arc<SessionZone>>> {
        let pending = self.pending_settings.try_borrow().ok()?;
        if pending.is_empty() {
            return None;
        }
        let (_, val, _) = pending
            .iter()
            .rev()
            .find(|(k, _, _)| k == "timezone" || k == "time zone")?;
        let name = match val.as_deref() {
            Some(v) => Some(v.to_string()),
            None => self.initial_setting("timezone"),
        };
        Some(
            name.filter(|n| n != "UTC")
                .and_then(|n| SessionZone::of_name(&n)),
        )
    }

    /// Time zone including any deferred `set_config('timezone', ...)` update on this session.
    pub(super) fn live_time_zone(&self) -> Option<Arc<SessionZone>> {
        self.pending_time_zone().unwrap_or_else(|| self.time_zone())
    }

    /// True if this session has a live fork or deferred `set_config` updates that may have
    /// changed `TimeZone` relative to the surrounding statement's initial thread-local zone.
    #[inline]
    pub(super) fn has_dynamic_time_zone(&self) -> bool {
        self.fork.try_borrow().is_ok_and(|f| f.is_some())
            || self
                .pending_settings
                .try_borrow()
                .is_ok_and(|p| !p.is_empty())
    }

    /// Work in the time zone of this session on this thread until the guard is dropped. Statements
    /// do that themselves.
    pub fn use_time_zone(&self) -> ZoneGuard {
        use_zone(self.time_zone())
    }

    /// Set what `RESET` goes back to, as clients can when they connect. Fails for a setting that
    /// does not exist, unlike `SET`.
    pub fn set_at_startup(&mut self, name: &str, value: &str) -> SqlResult<()> {
        let name = name.to_ascii_lowercase();
        check_startup_name(&name)?;
        let value = match is_duration(&name) || name == "work_mem" {
            true => value.trim_matches('\''),
            false => value,
        };
        if name == "intervalstyle" {
            // Without the exception for `SET`.
            check_value(&name, value)?;
        }
        let value = self.checked_setting(&name, value)?;
        self.apply_set_config(&name, Some(&value), false)?;
        self.startup_settings.insert(name, value);
        Ok(())
    }

    /// The form in which to keep a value for a setting, if it can have it. `name` is in lower case.
    pub(super) fn checked_setting(&self, name: &str, value: &str) -> SqlResult<String> {
        let trimmed = value.trim();
        match name {
            "kvist.branch" => {
                return Err(SqlError::feature_not_supported(
                    "a connection cannot change branch; connect to the other branch instead",
                ));
            }
            "kvist.as_of_commit" => {
                // Same error for unknown commits and other branches' commits, so a connection
                // learns nothing about branches it cannot open.
                if let Some(cid) = parse_as_of_commit_setting(trimmed)?
                    && !self.store.branch_contains_commit(&self.branch, cid)?
                {
                    return Err(SqlError::invalid_value(format!(
                        "commit {} is not in the history of this branch",
                        cid.0
                    )));
                }
            }
            "kvist.track_reads" => drop(parse_bool_setting(trimmed)?),
            "default_text_search_config" => tsearch::Config::check_default(trimmed)?,
            "work_mem" => {
                let bytes = crate::memory::parse_work_mem_bytes(trimmed)?;
                return Ok(crate::memory::format_bytes_pg(bytes));
            }
            _ if is_duration(name) => drop(parse_duration_ms(name, trimmed)?),
            _ if trgm::is_threshold(name) => drop(trgm::parse_threshold(name, value)?),
            _ => {
                return check_value(name, value).or_else(|e| match (name, e.sqlstate()) {
                    // Rails asks every connection for another style, whether or not it ever reads an
                    // interval, so this only says that it stays the same.
                    ("intervalstyle", "0A000") => {
                        self.warn(e.to_string());
                        Ok(self.setting(name).unwrap_or("postgres").to_string())
                    }
                    _ => Err(e),
                });
            }
        }
        Ok(value.to_string())
    }

    fn warn(&self, message: String) {
        self.add_notice(Notice {
            severity: Severity::Warning,
            code: "0A000",
            message,
            fields: ErrorFields::default(),
        });
    }

    /// Returns `true` when the backing store is in recovery (`Standby` or `Fenced`).
    pub fn is_in_recovery(&self) -> bool {
        self.store.is_in_recovery()
    }

    /// Changes whenever one of `reported_settings` may have changed.
    pub fn settings_version(&self) -> u64 {
        self.settings
            .version
            .wrapping_add(self.store.role_epoch().rotate_left(32))
    }

    /// The settings that clients hear about, with the names that they know.
    pub fn reported_settings(&self) -> impl Iterator<Item = (&'static str, &str)> {
        REPORTED.into_iter().map(|name| {
            let value = match name {
                "default_transaction_read_only" => {
                    if self.default_read_only() {
                        Some("on")
                    } else {
                        Some("off")
                    }
                }
                "in_hot_standby" => {
                    if self.store.is_in_recovery() {
                        Some("on")
                    } else {
                        Some("off")
                    }
                }
                _ => {
                    let key = name.to_ascii_lowercase();
                    self.setting(&key).or_else(|| fixed_setting(&key))
                }
            };
            (name, value.unwrap_or_default())
        })
    }

    /// The value of a setting unless someone sets it.
    pub(super) fn initial_setting(&self, name: &str) -> Option<String> {
        (self.startup_settings.get(name).cloned())
            .or_else(|| default_setting(name).map(str::to_string))
    }

    /// Server-enforced branch tier & timeout limits active on this session.
    pub fn limits(&self) -> SessionLimits {
        self.limits
    }

    /// Configure server-enforced branch tier & timeout limits on this session.
    pub fn set_limits(&mut self, limits: SessionLimits) {
        self.limits = limits;
    }

    /// Optional shared [`crate::memory::GlobalMemoryBudget`] attached to this session.
    pub fn memory_budget(&self) -> Option<&Arc<crate::memory::GlobalMemoryBudget>> {
        self.memory_budget.as_ref()
    }

    /// Attach or replace the shared [`crate::memory::GlobalMemoryBudget`] on this session.
    pub fn set_memory_budget(&mut self, budget: Option<Arc<crate::memory::GlobalMemoryBudget>>) {
        self.memory_budget = budget;
        self.reusable_budget = None;
    }

    /// Effective `work_mem` in bytes for display (`SHOW` / `current_setting`), applying any
    /// server-enforced ceiling in `self.limits`.
    pub fn effective_work_mem_bytes(&self) -> SqlResult<u64> {
        let configured = self.settings.parsed_work_mem_bytes()?;
        Ok(self.limits.effective_work_mem_bytes(configured).0)
    }

    /// Hard per-query `work_mem` enforcement cap in bytes (`0` = unlimited until the client
    /// explicitly sets `work_mem` or a server ceiling/default applies).
    pub(super) fn enforced_work_mem_bytes(&self) -> SqlResult<u64> {
        let configured = self.settings.parsed_work_mem_bytes()?;
        Ok(self.limits.enforced_work_mem_bytes(configured))
    }

    /// Effective display string for `work_mem` (`SHOW`, `current_setting`, `set_config`),
    /// returning the clamped canonical PostgreSQL size string.
    pub(super) fn effective_work_mem_display(&self, raw: Option<&str>) -> String {
        let configured = raw.and_then(|v| crate::memory::parse_work_mem_bytes(v).ok());
        let (effective, _clamped) = self.limits.effective_work_mem_bytes(configured);
        crate::memory::format_bytes_pg(effective)
    }

    /// Effective timeout in milliseconds for one of the managed timeout GUCs (`statement_timeout`,
    /// `idle_in_transaction_session_timeout`, `transaction_timeout`, `lock_timeout`), applying any
    /// server-enforced ceiling/default in `self.limits`.
    pub(super) fn effective_timeout_ms(&self, name: &str) -> SqlResult<u64> {
        let configured = self
            .settings
            .get(name)
            .map(|v| parse_duration_ms(name, v.trim().trim_matches('\'')))
            .transpose()?;
        Ok(self.limits.effective_timeout_ms(name, configured).0)
    }

    /// Effective display string for a managed timeout GUC (`SHOW`, `current_setting`, `set_config`),
    /// returning the clamped canonical value when a server ceiling or default applies, or the
    /// client's raw value otherwise.
    pub(super) fn effective_timeout_display(&self, name: &str, raw: Option<&str>) -> String {
        let configured =
            raw.and_then(|v| parse_duration_ms(name, v.trim().trim_matches('\'')).ok());
        let (effective, clamped) = self.limits.effective_timeout_ms(name, configured);
        if clamped {
            format_duration_ms(effective)
        } else {
            raw.map(str::to_string)
                .unwrap_or_else(|| format_duration_ms(effective))
        }
    }

    /// Effective `statement_timeout` duration for this session (honoring any server ceiling).
    pub fn statement_timeout(&self) -> Option<Duration> {
        let ms = self.effective_timeout_ms("statement_timeout").ok()?;
        (ms > 0).then(|| Duration::from_millis(ms))
    }

    /// How long an open transaction may wait for its client.
    pub fn idle_in_transaction_timeout(&self) -> Option<Duration> {
        let ms = self
            .effective_timeout_ms("idle_in_transaction_session_timeout")
            .ok()?;
        (ms > 0).then(|| Duration::from_millis(ms))
    }

    /// Effective PG 17 `transaction_timeout` duration for this session.
    pub fn transaction_timeout(&self) -> Option<Duration> {
        let ms = self.effective_timeout_ms("transaction_timeout").ok()?;
        (ms > 0).then(|| Duration::from_millis(ms))
    }

    /// Monotonic wall-clock deadline of the active transaction (explicit `BEGIN ...` or implicit
    /// multi-statement / unsynced extended-query transaction), if `transaction_timeout` is active.
    pub fn transaction_deadline(&self) -> Option<Instant> {
        let tx = self.tx.as_ref().filter(|tx| !tx.own_statement)?;
        let timeout = self.transaction_timeout()?;
        tx.started_at.checked_add(timeout)
    }

    /// `RESET ALL`
    pub(super) fn reset_settings(&mut self) -> SqlResult<()> {
        let mut names: Vec<String> = self.settings.keys().cloned().collect();
        names.sort();
        for name in names {
            // Whoever pinned a session to a commit does not expect it to write or to read
            // anything newer after this.
            if name == "kvist.as_of_commit" {
                continue;
            }
            let is_local =
                (self.tx.as_ref()).is_some_and(|tx| tx.local_settings.iter().any(|s| s.0 == name));
            let is_initial = self.settings.get(&name) == self.initial_setting(&name).as_ref();
            if is_local || !is_initial {
                self.exec_set(&name, "default", false)?;
            }
        }
        Ok(())
    }

    /// `DISCARD ALL`, except for what only the connection knows about.
    pub(super) fn discard_all(&mut self) -> SqlResult<QueryResult> {
        if self.tx.is_some() {
            return Err(SqlError::Pg {
                code: "25001",
                message: "DISCARD ALL cannot run inside a transaction block".into(),
            });
        }
        self.reset_settings()?;
        self.clear_prepared_statements();
        self.store.advisory_unlock_all(self.lock_owner);
        self.session_advisory_locks.set(0);
        self.add_channel_action(ChannelAction::Unlisten(None))?;
        Ok(QueryResult::empty("DISCARD ALL"))
    }
}
