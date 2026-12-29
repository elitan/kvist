//! Background lazy auto-`ANALYZE` worker for automatic Cost-Based Optimizer (CBO) statistics.
//!
//! Design invariants:
//! - **Zero OLTP write-path overhead:** Never registers `on_commit` or `on_commit_event` listeners
//!   on [`KvistStore`]. Instead, a single lightweight background Tokio task polls
//!   [`KvistStore::list_branches`] every `check_interval` (default 10s) and compares each branch's
//!   `(branch_id -> head_commit_id)` against its previously observed head.
//! - **Zero cold-branch wake:** Records the initial branch heads at startup (and treats newly
//!   forked branches whose head already existed as untouched), so idle or scaled-to-zero branches
//!   are never scanned or analyzed until they receive actual writes.
//! - **Production latency isolation:** Checks [`kvist_store::busy_cores`] before each pass and
//!   before each table (deferring when foreground scans/queries are active), analyzes one table at
//!   a time via bounded-memory reservoir sampling, yields between tables, and never holds table or
//!   row locks.
//! - **Slim Commit DAG history:** Enforces `min_rows`, PostgreSQL-style
//!   `threshold + scale_factor * old_rows` drift gating, and per-table cooldowns, and batches all
//!   stale tables discovered for a `(branch, database)` in one pass into a single `AUTO ANALYZE`
//!   commit.
//! - **HA / Standby / Concurrent DDL safety:** Skips immediately when [`KvistStore::is_in_recovery`]
//!   is true (`Standby` or `Fenced`), verifies each table's exact catalog bytes atomically at
//!   commit time, and ignores concurrent `BranchNotFound` / `TableNotFound` / `ReadOnly` /
//!   `Fenced` / `MergeConflict` / cancellation errors cleanly.

use std::collections::{HashMap, HashSet, VecDeque};
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};
use std::time::{Duration, Instant};

use kvist_sql::catalog::{
    DbScopedView, KvView, db_namespace_prefix, is_default_database, list_databases, list_tables,
    row_prefix,
};
use kvist_sql::stats::{TableStats, load_table_stats};
use kvist_sql::{Interrupt, Session, SqlError};
use kvist_store::{CommitId, KvistStore, StoreError, next_prefix};
use parking_lot::Mutex;
use tokio::runtime::Handle;
use tokio::sync::Notify;
use tokio::task::JoinHandle;

/// Environment variable controlling background lazy auto-`ANALYZE` (`1`/`true`/`on` vs
/// `0`/`false`/`off`; enabled by default).
pub const AUTO_ANALYZE_ENV_VAR: &str = "KVIST_AUTO_ANALYZE";

/// Internal staging branch prefix used by archive restores (never auto-analyzed).
const RESTORE_STAGE_PREFIX: &str = "_restore_stage_";

/// Maximum recent non-live commit heads retained in `WorkerTracker::known_heads` to recognize
/// unmodified CoW forks while keeping memory strictly bounded over long uptime.
const MAX_KNOWN_HEADS: usize = 4_096;

/// Configuration for [`AutoAnalyzer`].
#[derive(Debug, Clone)]
pub struct AutoAnalyzeConfig {
    /// Master switch. When `false`, [`AutoAnalyzer::spawn`] registers nothing and spawns no task.
    pub enabled: bool,
    /// Minimum estimated rows before auto-analyzing a table with no existing [`TableStats`].
    pub min_rows: u64,
    /// PostgreSQL-style row-count drift scale factor (default `0.2` = 20% of `old_row_count`).
    pub scale_factor: f64,
    /// PostgreSQL-style base row-count drift threshold (default `50` rows).
    pub threshold: u64,
    /// Interval between lightweight `list_branches()` head checks (default `10s`).
    pub check_interval: Duration,
    /// Minimum time between consecutive auto-analyzes of the same `(branch, database, table)`
    /// (default `30s`).
    pub table_cooldown: Duration,
    /// Maximum number of tables sampled per branch per pass (default `16`).
    pub max_tables_per_pass: usize,
    /// Defer background analysis when [`kvist_store::busy_cores`] reports active foreground scans
    /// (default `true`).
    pub defer_when_busy: bool,
}

impl Default for AutoAnalyzeConfig {
    fn default() -> Self {
        Self {
            enabled: true,
            min_rows: 100,
            scale_factor: 0.2,
            threshold: 50,
            check_interval: Duration::from_secs(10),
            table_cooldown: Duration::from_secs(30),
            max_tables_per_pass: 16,
            defer_when_busy: true,
        }
    }
}

impl AutoAnalyzeConfig {
    /// Build a default configuration with `enabled` overridden by `KVIST_AUTO_ANALYZE` when set.
    pub fn from_env() -> Self {
        Self::from_env_lookup(|k| std::env::var(k).ok())
    }

    /// Parse `KVIST_AUTO_ANALYZE` using a custom env lookup (useful for deterministic unit tests).
    pub fn from_env_lookup(lookup: impl Fn(&str) -> Option<String>) -> Self {
        let mut cfg = Self::default();
        if let Some(raw) = lookup(AUTO_ANALYZE_ENV_VAR) {
            cfg.enabled = parse_bool_flag(&raw);
        }
        cfg
    }
}

fn parse_bool_flag(raw: &str) -> bool {
    !matches!(
        raw.trim().to_ascii_lowercase().as_str(),
        "0" | "false" | "off" | "no"
    )
}

/// Lightweight lock-free observability counters for [`AutoAnalyzer`].
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub struct AutoAnalyzeStats {
    /// Total tables successfully analyzed and persisted by background passes.
    pub tables_analyzed: u64,
    /// Total background commits written (`AUTO ANALYZE` batches).
    pub commits_written: u64,
    /// Total branch check passes completed.
    pub passes_completed: u64,
    /// Total ticks skipped because the store was in recovery (`Standby` / `Fenced`).
    pub skipped_recovery: u64,
    /// Total passes or tables deferred because foreground scans had `busy_cores() > 0`.
    pub deferred_busy: u64,
}

struct SharedState {
    shutdown: AtomicBool,
    wake: Notify,
    active_interrupt: Mutex<Option<Arc<Interrupt>>>,
    tables_analyzed: AtomicU64,
    commits_written: AtomicU64,
    passes_completed: AtomicU64,
    skipped_recovery: AtomicU64,
    deferred_busy: AtomicU64,
}

impl SharedState {
    fn new() -> Self {
        Self {
            shutdown: AtomicBool::new(false),
            wake: Notify::new(),
            active_interrupt: Mutex::new(None),
            tables_analyzed: AtomicU64::new(0),
            commits_written: AtomicU64::new(0),
            passes_completed: AtomicU64::new(0),
            skipped_recovery: AtomicU64::new(0),
            deferred_busy: AtomicU64::new(0),
        }
    }

    fn signal_stop(&self) {
        self.shutdown.store(true, Ordering::Release);
        if let Some(intr) = self.active_interrupt.lock().clone() {
            intr.terminate();
        }
        self.wake.notify_one();
    }

    fn snapshot_stats(&self) -> AutoAnalyzeStats {
        AutoAnalyzeStats {
            tables_analyzed: self.tables_analyzed.load(Ordering::Relaxed),
            commits_written: self.commits_written.load(Ordering::Relaxed),
            passes_completed: self.passes_completed.load(Ordering::Relaxed),
            skipped_recovery: self.skipped_recovery.load(Ordering::Relaxed),
            deferred_busy: self.deferred_busy.load(Ordering::Relaxed),
        }
    }
}

/// Handle to a running (or disabled/inert) background lazy auto-`ANALYZE` worker for one
/// [`KvistStore`].
///
/// Stopping or dropping this handle terminates any in-progress sampling scan and exits the
/// background task promptly.
pub struct AutoAnalyzer {
    state: Arc<SharedState>,
    task: Option<JoinHandle<()>>,
}

impl AutoAnalyzer {
    /// Spawn a background auto-analyzer on the current Tokio runtime.
    ///
    /// If `config.enabled` is `false`, returns an inert handle without spawning any task or
    /// touching the store.
    pub fn spawn(store: KvistStore, config: AutoAnalyzeConfig) -> Self {
        Self::spawn_on(&Handle::current(), store, config)
    }

    /// Spawn a background auto-analyzer if a Tokio runtime is active on the current thread;
    /// otherwise returns an inert handle without panicking (safe for synchronous tests).
    pub fn try_spawn(store: KvistStore, config: AutoAnalyzeConfig) -> Self {
        match Handle::try_current() {
            Ok(handle) => Self::spawn_on(&handle, store, config),
            Err(_) => Self::disabled(),
        }
    }

    /// Spawn a background auto-analyzer on an explicit Tokio runtime [`Handle`].
    pub fn spawn_on(handle: &Handle, store: KvistStore, config: AutoAnalyzeConfig) -> Self {
        let state = Arc::new(SharedState::new());
        if !config.enabled {
            return Self { state, task: None };
        }
        let tracker = WorkerTracker::new(&store);
        let worker_state = Arc::clone(&state);
        let task = handle.spawn(run_worker(store, config, worker_state, tracker));
        Self {
            state,
            task: Some(task),
        }
    }

    /// Construct an inert handle (no background task).
    pub fn disabled() -> Self {
        Self {
            state: Arc::new(SharedState::new()),
            task: None,
        }
    }

    /// Whether a background worker task is active.
    pub fn is_enabled(&self) -> bool {
        self.task.is_some()
    }

    /// Snapshot lock-free observability counters.
    pub fn stats(&self) -> AutoAnalyzeStats {
        self.state.snapshot_stats()
    }

    /// Signal the background worker to stop and wait for it to finish cleanly.
    pub async fn stop(mut self) {
        self.state.signal_stop();
        if let Some(task) = self.task.take() {
            let _ = task.await;
        }
    }
}

impl Drop for AutoAnalyzer {
    fn drop(&mut self) {
        self.state.signal_stop();
        if let Some(task) = self.task.take() {
            task.abort();
        }
    }
}

#[derive(Debug, Clone, PartialEq, Eq, Hash)]
struct TableKey {
    branch_id: u64,
    database: String,
    table_id: u32,
}

#[derive(Debug, Clone, Copy)]
struct TableAnalyzeState {
    last_analyzed_at: Instant,
    post_est_rows: u64,
    stats_row_count: u64,
    stats_analyzed_at_ms: i64,
}

struct SampledTable {
    table_id: u32,
    cat_key: Vec<u8>,
    raw_cat: Vec<u8>,
    expected_stat: Option<Vec<u8>>,
    sample_est_rows: u64,
    stats: TableStats,
}

#[derive(Debug, Clone)]
struct CandidateTable {
    database: String,
    schema: String,
    name: String,
    table_id: u32,
}

struct DiscoverResult {
    candidates: Vec<CandidateTable>,
    /// Earliest instant when a cooldown-blocked or pass-capped table should be re-checked.
    followup_at: Option<Instant>,
    /// Complete set of live `(database, table_id)` pairs on the branch when discovery finished
    /// scanning every database/table (used to prune dropped tables from `table_states`).
    live_tables: Option<HashSet<(String, u32)>>,
}

struct WorkerTracker {
    /// Last processed (or baseline) commit head per immutable `branch_id`.
    seen_heads: HashMap<u64, CommitId>,
    /// Bounded recent commit heads observed at startup or produced by existing branches/our own
    /// passes, so freshly forked zero-write branches inheriting an existing head are never woken.
    known_heads: HashSet<CommitId>,
    known_heads_order: VecDeque<CommitId>,
    /// Per-table cooldown and sampled `rough_range_size` baseline (prevents B+Tree fan-out
    /// estimation noise from causing spurious repeated analyzes).
    table_states: HashMap<TableKey, TableAnalyzeState>,
    /// Branches that had a due table blocked by `table_cooldown`, `max_tables_per_pass`, or a
    /// transient failure and must be re-checked once `Instant >= value` even with no new commits.
    pending_recheck: HashMap<u64, Instant>,
}

impl WorkerTracker {
    fn new(store: &KvistStore) -> Self {
        let mut tracker = Self {
            seen_heads: HashMap::new(),
            known_heads: HashSet::new(),
            known_heads_order: VecDeque::new(),
            table_states: HashMap::new(),
            pending_recheck: HashMap::new(),
        };
        tracker.record_known_head(CommitId(0));
        for branch in store.list_branches() {
            tracker.seen_heads.insert(branch.id, branch.head);
            tracker.record_known_head(branch.head);
        }
        tracker
    }

    fn record_known_head(&mut self, cid: CommitId) {
        if cid == CommitId(0) {
            self.known_heads.insert(cid);
            return;
        }
        if self.known_heads.insert(cid) {
            self.known_heads_order.push_back(cid);
            while self.known_heads_order.len() > MAX_KNOWN_HEADS {
                if let Some(evicted) = self.known_heads_order.pop_front() {
                    // Never evict a commit that is currently a live branch head.
                    if !self.seen_heads.values().any(|&h| h == evicted) {
                        self.known_heads.remove(&evicted);
                    }
                }
            }
        }
    }

    fn prune_deleted(&mut self, live_ids: &HashSet<u64>) {
        self.seen_heads.retain(|id, _| live_ids.contains(id));
        self.pending_recheck.retain(|id, _| live_ids.contains(id));
        self.table_states
            .retain(|k, _| live_ids.contains(&k.branch_id));
    }

    fn prune_dropped_tables(&mut self, branch_id: u64, live_tables: &HashSet<(String, u32)>) {
        self.table_states.retain(|k, _| {
            k.branch_id != branch_id || live_tables.contains(&(k.database.clone(), k.table_id))
        });
    }
}

async fn run_worker(
    store: KvistStore,
    config: AutoAnalyzeConfig,
    state: Arc<SharedState>,
    mut tracker: WorkerTracker,
) {
    let check_interval = config.check_interval.max(Duration::from_millis(1));

    loop {
        if state.shutdown.load(Ordering::Acquire) {
            break;
        }

        // Wait until `check_interval` elapses, or wake immediately on shutdown.
        let notified = state.wake.notified();
        tokio::pin!(notified);
        notified.as_mut().enable();
        if state.shutdown.load(Ordering::Acquire) {
            break;
        }
        tokio::select! {
            biased;
            _ = &mut notified => {
                if state.shutdown.load(Ordering::Acquire) {
                    break;
                }
            }
            _ = tokio::time::sleep(check_interval) => {}
        }

        if state.shutdown.load(Ordering::Acquire) {
            break;
        }

        if store.is_in_recovery() {
            state.skipped_recovery.fetch_add(1, Ordering::Relaxed);
            continue;
        }

        if config.defer_when_busy && kvist_store::busy_cores() > 0 {
            state.deferred_busy.fetch_add(1, Ordering::Relaxed);
            continue;
        }

        let branches = store.list_branches();
        let live_ids: HashSet<u64> = branches.iter().map(|b| b.id).collect();
        tracker.prune_deleted(&live_ids);

        // Pre-collect heads of already-tracked branches, snapshots, and the lowest `branch.id`
        // among brand-new branches sharing a head so an unmodified CoW fork (even forked right
        // after a parent write in the same poll interval, or from a historical snapshot) is
        // never treated as modified or mutated.
        let mut existing_heads: HashSet<CommitId> = HashSet::new();
        let mut min_new_id_for_head: HashMap<CommitId, u64> = HashMap::new();
        let mut has_new_branch = false;
        for b in &branches {
            if tracker.seen_heads.contains_key(&b.id) {
                existing_heads.insert(b.head);
            } else {
                has_new_branch = true;
                min_new_id_for_head
                    .entry(b.head)
                    .and_modify(|min_id| *min_id = (*min_id).min(b.id))
                    .or_insert(b.id);
            }
        }
        let snapshot_heads: HashSet<CommitId> = if has_new_branch {
            store
                .list_snapshots()
                .into_iter()
                .map(|s| s.commit)
                .collect()
        } else {
            HashSet::new()
        };

        let now = Instant::now();
        let mut due_branches = Vec::new();
        for branch in branches {
            if branch.name.starts_with(RESTORE_STAGE_PREFIX) {
                tracker.seen_heads.insert(branch.id, branch.head);
                tracker.record_known_head(branch.head);
                continue;
            }
            let head_changed = match tracker.seen_heads.get(&branch.id).copied() {
                Some(prev) => prev != branch.head,
                None => {
                    let is_unmodified_fork = tracker.known_heads.contains(&branch.head)
                        || existing_heads.contains(&branch.head)
                        || snapshot_heads.contains(&branch.head)
                        || min_new_id_for_head
                            .get(&branch.head)
                            .is_some_and(|&min_id| branch.id > min_id);
                    tracker.seen_heads.insert(branch.id, branch.head);
                    tracker.record_known_head(branch.head);
                    !is_unmodified_fork
                }
            };
            let recheck_due = tracker
                .pending_recheck
                .get(&branch.id)
                .is_some_and(|&at| now >= at);
            if head_changed || recheck_due {
                due_branches.push(branch);
            }
        }

        for branch in due_branches {
            if state.shutdown.load(Ordering::Acquire) {
                break;
            }
            if store.is_in_recovery() {
                state.skipped_recovery.fetch_add(1, Ordering::Relaxed);
                break;
            }
            if config.defer_when_busy && kvist_store::busy_cores() > 0 {
                state.deferred_busy.fetch_add(1, Ordering::Relaxed);
                break;
            }

            process_branch(&store, &config, &state, &mut tracker, &branch).await;
            tokio::task::yield_now().await;
        }
    }
}

async fn process_branch(
    store: &KvistStore,
    config: &AutoAnalyzeConfig,
    state: &Arc<SharedState>,
    tracker: &mut WorkerTracker,
    branch: &kvist_store::BranchInfo,
) {
    let branch_name = branch.name.clone();
    let branch_id = branch.id;
    let observed_head = branch.head;

    // 1. Discover due tables in a short blocking task (catalog + O(log N) rough_range_size).
    let discover_store = store.clone();
    let discover_branch = branch_name.clone();
    let discover_cfg = config.clone();
    let discover_state = Arc::clone(state);
    let existing_states: HashMap<(String, u32), TableAnalyzeState> = tracker
        .table_states
        .iter()
        .filter(|(k, _)| k.branch_id == branch_id)
        .map(|(k, &v)| ((k.database.clone(), k.table_id), v))
        .collect();

    let discovered = match tokio::task::spawn_blocking(move || {
        discover_due_tables(
            &discover_store,
            &discover_branch,
            branch_id,
            &discover_cfg,
            &discover_state,
            &existing_states,
        )
    })
    .await
    {
        Ok(Some(res)) => res,
        Ok(None) | Err(_) => return,
    };

    if let Some(live_tables) = &discovered.live_tables {
        tracker.prune_dropped_tables(branch_id, live_tables);
    }

    state.passes_completed.fetch_add(1, Ordering::Relaxed);

    if discovered.candidates.is_empty() {
        tracker.seen_heads.insert(branch_id, observed_head);
        tracker.record_known_head(observed_head);
        match discovered.followup_at {
            Some(at) => {
                tracker.pending_recheck.insert(branch_id, at);
            }
            None => {
                tracker.pending_recheck.remove(&branch_id);
            }
        }
        return;
    }

    // 2. Sample tables one at a time, yielding between tables and checking shutdown / recovery /
    //    busy_cores before every table. Group sampled results by database so each database gets at
    //    most ONE batched `AUTO ANALYZE` commit per pass!
    let mut sampled_by_db: HashMap<String, Vec<SampledTable>> = HashMap::new();
    let mut needs_retry = false;

    for cand in discovered.candidates {
        if state.shutdown.load(Ordering::Acquire) {
            return;
        }
        if store.is_in_recovery() {
            state.skipped_recovery.fetch_add(1, Ordering::Relaxed);
            return;
        }
        if config.defer_when_busy && kvist_store::busy_cores() > 0 {
            state.deferred_busy.fetch_add(1, Ordering::Relaxed);
            needs_retry = true;
            break;
        }

        let s_store = store.clone();
        let s_branch = branch_name.clone();
        let s_cand = cand.clone();
        let s_state = Arc::clone(state);
        let sample_res = tokio::task::spawn_blocking(move || {
            if s_store.is_in_recovery() {
                return Ok(None);
            }
            let mut sess = Session::new_for_database(s_store, &s_branch, &s_cand.database);
            let _guard = ActiveInterruptGuard::register(&s_state, sess.interrupt());
            if s_state.shutdown.load(Ordering::Acquire) {
                return Ok(None);
            }
            sess.sample_table_stats_by_id(
                &s_cand.schema,
                &s_cand.name,
                s_cand.table_id,
                Some(branch_id),
            )
        })
        .await;

        match sample_res {
            Ok(Ok(Some((cat_key, raw_cat, expected_stat, sample_est_rows, stats)))) => {
                sampled_by_db
                    .entry(cand.database.clone())
                    .or_default()
                    .push(SampledTable {
                        table_id: cand.table_id,
                        cat_key,
                        raw_cat,
                        expected_stat,
                        sample_est_rows,
                        stats,
                    });
            }
            Ok(Ok(None)) => {}
            Ok(Err(err)) => {
                if is_transient_retryable_error(&err) {
                    needs_retry = true;
                }
                if is_benign_background_error(&err) {
                    tracing::debug!(
                        branch = %branch_name,
                        table = %cand.name,
                        error = %err,
                        "auto-analyze skipped table after concurrent change"
                    );
                } else {
                    tracing::warn!(
                        branch = %branch_name,
                        table = %cand.name,
                        error = %err,
                        "auto-analyze sampling failed"
                    );
                }
            }
            Err(_) => return,
        }

        tokio::task::yield_now().await;
    }

    // 3. Commit all sampled tables for each database in ONE batched commit.
    let mut followup_at = discovered.followup_at;
    let mut latest_committed_head: Option<CommitId> = None;

    let mut db_names: Vec<String> = sampled_by_db.keys().cloned().collect();
    db_names.sort();

    for db_name in db_names {
        if state.shutdown.load(Ordering::Acquire) {
            return;
        }
        if store.is_in_recovery() {
            state.skipped_recovery.fetch_add(1, Ordering::Relaxed);
            return;
        }
        let Some(items) = sampled_by_db.remove(&db_name) else {
            continue;
        };
        if items.is_empty() {
            continue;
        }

        let stats_meta: HashMap<u32, (u64, i64, u64)> = items
            .iter()
            .map(|s| {
                (
                    s.table_id,
                    (s.stats.row_count, s.stats.analyzed_at_ms, s.sample_est_rows),
                )
            })
            .collect();
        let entries: Vec<_> = items
            .into_iter()
            .map(|s| (s.table_id, s.cat_key, s.raw_cat, s.expected_stat, s.stats))
            .collect();

        let c_store = store.clone();
        let c_branch = branch_name.clone();
        let c_db = db_name.clone();
        let c_state = Arc::clone(state);
        let commit_res = tokio::task::spawn_blocking(move || {
            if c_store.is_in_recovery() {
                return Ok(None);
            }
            let mut sess = Session::new_for_database(c_store.clone(), &c_branch, &c_db);
            let _guard = ActiveInterruptGuard::register(&c_state, sess.interrupt());
            if c_state.shutdown.load(Ordering::Acquire) {
                return Ok(None);
            }
            let Some((commit_id, committed_ids)) =
                sess.commit_auto_analyze_stats(entries, Some(branch_id))?
            else {
                return Ok(None);
            };
            // Check post-commit rough_range_size purely to detect if heavy concurrent DML already
            // drifted a table while we were sampling (so we schedule a cooldown recheck), while
            // keeping the sampled snapshot's `sample_est_rows` as `TableAnalyzeState::post_est_rows`
            // so stale stats can never be permanently stranded.
            let mut post_commit_estimates = Vec::with_capacity(committed_ids.len());
            if let Ok(snap) = c_store.read_commit(commit_id) {
                let db_prefix = db_namespace_prefix(&c_db);
                let view = DbScopedView {
                    inner: &snap,
                    prefix: &db_prefix,
                };
                for tid in &committed_ids {
                    let prefix = row_prefix(*tid);
                    let end = next_prefix(&prefix);
                    if let Ok(est) = view.kv_rough_size(Some(&prefix), end.as_deref()) {
                        post_commit_estimates.push((*tid, est));
                    }
                }
            }
            Ok(Some((commit_id, committed_ids, post_commit_estimates)))
        })
        .await;

        match commit_res {
            Ok(Ok(Some((commit_id, committed_ids, post_commit_estimates)))) => {
                let now = Instant::now();
                let post_map: HashMap<u32, u64> = post_commit_estimates.into_iter().collect();
                for tid in &committed_ids {
                    if let Some(&(row_count, analyzed_at_ms, sample_est_rows)) = stats_meta.get(tid)
                    {
                        let new_state = TableAnalyzeState {
                            last_analyzed_at: now,
                            post_est_rows: sample_est_rows,
                            stats_row_count: row_count,
                            stats_analyzed_at_ms: analyzed_at_ms,
                        };
                        tracker.table_states.insert(
                            TableKey {
                                branch_id,
                                database: db_name.clone(),
                                table_id: *tid,
                            },
                            new_state,
                        );
                        if let Some(&post_est) = post_map.get(tid) {
                            let scale_rows =
                                ((row_count as f64) * config.scale_factor.max(0.0)).ceil() as u64;
                            let needed = config.threshold.saturating_add(scale_rows).max(1);
                            if post_est.abs_diff(sample_est_rows) >= needed {
                                let after_cooldown = now + config.table_cooldown;
                                followup_at = Some(
                                    followup_at.map_or(after_cooldown, |t| t.min(after_cooldown)),
                                );
                            }
                        }
                    }
                }
                state
                    .tables_analyzed
                    .fetch_add(committed_ids.len() as u64, Ordering::Relaxed);
                state.commits_written.fetch_add(1, Ordering::Relaxed);
                latest_committed_head = Some(commit_id);
                tracker.record_known_head(commit_id);
            }
            Ok(Ok(None)) => {}
            Ok(Err(err)) => {
                if is_transient_retryable_error(&err) {
                    needs_retry = true;
                }
                if is_benign_background_error(&err) {
                    tracing::debug!(
                        branch = %branch_name,
                        database = %db_name,
                        error = %err,
                        "auto-analyze commit skipped after concurrent change"
                    );
                } else {
                    tracing::warn!(
                        branch = %branch_name,
                        database = %db_name,
                        error = %err,
                        "auto-analyze commit failed"
                    );
                }
            }
            Err(_) => return,
        }
    }

    // Only advance `seen_heads` once the pass finishes without shutdown/recovery abort.
    // Recording our own `AUTO ANALYZE` commit (when made) prevents self-triggering on the next
    // poll while ensuring any concurrent user commit landing afterwards still triggers a check.
    let final_head = latest_committed_head.unwrap_or(observed_head);
    tracker.seen_heads.insert(branch_id, final_head);
    tracker.record_known_head(observed_head);
    tracker.record_known_head(final_head);

    if needs_retry {
        let soon = Instant::now() + config.check_interval;
        followup_at = Some(followup_at.map_or(soon, |t| t.min(soon)));
    }
    match followup_at {
        Some(at) => {
            tracker.pending_recheck.insert(branch_id, at);
        }
        None => {
            tracker.pending_recheck.remove(&branch_id);
        }
    }
}

fn discover_due_tables(
    store: &KvistStore,
    branch_name: &str,
    expected_branch_id: u64,
    config: &AutoAnalyzeConfig,
    state: &SharedState,
    existing_states: &HashMap<(String, u32), TableAnalyzeState>,
) -> Option<DiscoverResult> {
    if state.shutdown.load(Ordering::Relaxed)
        || store.is_in_recovery()
        || store.branch_id(branch_name) != Some(expected_branch_id)
    {
        return None;
    }
    let snap = store.read_branch(branch_name).ok()?;
    let now = Instant::now();

    let mut databases = vec!["postgres".to_string()];
    if let Ok(extra_dbs) = list_databases(&snap) {
        for db in extra_dbs {
            if !is_default_database(&db.name)
                && !databases.iter().any(|d| d.eq_ignore_ascii_case(&db.name))
            {
                databases.push(db.name);
            }
        }
    }

    let max_per_pass = config.max_tables_per_pass.max(1);
    let mut candidates = Vec::new();
    let mut followup_at: Option<Instant> = None;
    let mut live_tables: HashSet<(String, u32)> = HashSet::new();
    let mut complete_scan = true;

    'dbs: for db_name in databases {
        if state.shutdown.load(Ordering::Relaxed) {
            return None;
        }
        let db_prefix = db_namespace_prefix(&db_name);
        let view = DbScopedView {
            inner: &snap,
            prefix: &db_prefix,
        };
        let Ok(tables) = list_tables(&view) else {
            complete_scan = false;
            continue;
        };

        for table in tables {
            if state.shutdown.load(Ordering::Relaxed) {
                return None;
            }
            live_tables.insert((db_name.clone(), table.id));
            if table.is_matview() && !table.matview_populated {
                continue;
            }
            let prefix = row_prefix(table.id);
            let end = next_prefix(&prefix);
            let Ok(est_rows) = view.kv_rough_size(Some(&prefix), end.as_deref()) else {
                continue;
            };
            let existing_stats = match load_table_stats(&view, table.id) {
                Ok(s) => s,
                Err(_) => continue,
            };
            let prev_state = existing_states.get(&(db_name.clone(), table.id)).copied();

            if !table_needs_analyze(est_rows, existing_stats.as_ref(), prev_state, config) {
                continue;
            }

            if let Some(prev) = prev_state {
                let elapsed = now.saturating_duration_since(prev.last_analyzed_at);
                if elapsed < config.table_cooldown {
                    let ready = prev.last_analyzed_at + config.table_cooldown;
                    followup_at = Some(followup_at.map_or(ready, |t| t.min(ready)));
                    continue;
                }
            }

            if candidates.len() >= max_per_pass {
                let next_pass = now + config.check_interval;
                followup_at = Some(followup_at.map_or(next_pass, |t| t.min(next_pass)));
                complete_scan = false;
                break 'dbs;
            }

            candidates.push(CandidateTable {
                database: db_name.clone(),
                schema: table.schema,
                name: table.name,
                table_id: table.id,
            });
        }
    }

    Some(DiscoverResult {
        candidates,
        followup_at,
        live_tables: complete_scan.then_some(live_tables),
    })
}

fn table_needs_analyze(
    est_rows: u64,
    stats: Option<&TableStats>,
    prev_state: Option<TableAnalyzeState>,
    config: &AutoAnalyzeConfig,
) -> bool {
    match stats {
        None => est_rows >= config.min_rows.max(1),
        Some(stats) => {
            let scale_rows =
                ((stats.row_count as f64) * config.scale_factor.max(0.0)).ceil() as u64;
            let needed = config.threshold.saturating_add(scale_rows).max(1);
            let baseline = match prev_state {
                Some(prev)
                    if prev.stats_row_count == stats.row_count
                        && prev.stats_analyzed_at_ms == stats.analyzed_at_ms =>
                {
                    prev.post_est_rows
                }
                _ => stats.row_count,
            };
            est_rows.abs_diff(baseline) >= needed
        }
    }
}

fn is_benign_background_error(err: &SqlError) -> bool {
    match err {
        SqlError::Store(
            StoreError::BranchNotFound(_)
            | StoreError::ReadOnly
            | StoreError::Fenced { .. }
            | StoreError::MergeConflict { .. }
            | StoreError::CommitNotFound(_)
            | StoreError::Stopped
            | StoreError::QuotaExceeded { .. },
        ) => true,
        SqlError::Pg { code, .. } => {
            matches!(*code, "42P01" | "40001" | "57014" | "57P01" | "25006")
        }
        _ => false,
    }
}

fn is_transient_retryable_error(err: &SqlError) -> bool {
    match err {
        SqlError::Store(StoreError::MergeConflict { .. }) => true,
        SqlError::Pg { code, .. } => matches!(*code, "40001" | "57014"),
        _ => false,
    }
}

struct ActiveInterruptGuard<'a> {
    state: &'a SharedState,
}

impl<'a> ActiveInterruptGuard<'a> {
    fn register(state: &'a SharedState, interrupt: Arc<Interrupt>) -> Self {
        let mut slot = state.active_interrupt.lock();
        if state.shutdown.load(Ordering::Acquire) {
            interrupt.terminate();
        }
        *slot = Some(interrupt);
        Self { state }
    }
}

impl Drop for ActiveInterruptGuard<'_> {
    fn drop(&mut self) {
        *self.state.active_interrupt.lock() = None;
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn env_flag_parsing_matches_conventions() {
        assert!(AutoAnalyzeConfig::from_env_lookup(|_| None).enabled);
        for truthy in ["1", "true", "TRUE", "on", "yes", "  true "] {
            assert!(
                AutoAnalyzeConfig::from_env_lookup(|_| Some(truthy.into())).enabled,
                "{truthy}"
            );
        }
        for falsy in ["0", "false", "FALSE", "off", "OFF", "no", " 0 "] {
            assert!(
                !AutoAnalyzeConfig::from_env_lookup(|_| Some(falsy.into())).enabled,
                "{falsy}"
            );
        }
    }

    #[test]
    fn drift_threshold_and_baseline_prevent_oscillation() {
        let cfg = AutoAnalyzeConfig::default();

        // Unanalyzed table: triggers at >= min_rows (100).
        assert!(!table_needs_analyze(99, None, None, &cfg));
        assert!(table_needs_analyze(100, None, None, &cfg));

        // Analyzed 500-row table: threshold = 50 + ceil(0.2 * 500) = 150.
        let stats = TableStats {
            row_count: 500,
            analyzed_at_ms: 1234,
            ..TableStats::default()
        };
        assert!(!table_needs_analyze(649, Some(&stats), None, &cfg));
        assert!(table_needs_analyze(650, Some(&stats), None, &cfg));
        assert!(!table_needs_analyze(351, Some(&stats), None, &cfg));
        assert!(table_needs_analyze(350, Some(&stats), None, &cfg));

        // B+Tree rough_range_size fan-out offset (post_est_rows = 680 vs exact 500) does NOT
        // re-trigger while rough size stays steady at 680, but DOES trigger after +150 more rows.
        let prev = TableAnalyzeState {
            last_analyzed_at: Instant::now(),
            post_est_rows: 680,
            stats_row_count: 500,
            stats_analyzed_at_ms: 1234,
        };
        assert!(!table_needs_analyze(680, Some(&stats), Some(prev), &cfg));
        assert!(!table_needs_analyze(829, Some(&stats), Some(prev), &cfg));
        assert!(table_needs_analyze(830, Some(&stats), Some(prev), &cfg));
        assert!(table_needs_analyze(0, Some(&stats), Some(prev), &cfg));
    }

    #[test]
    fn worker_tracker_bounds_known_heads_and_prunes_dropped_tables() {
        let mut tracker = WorkerTracker {
            seen_heads: HashMap::from([(1, CommitId(10))]),
            known_heads: HashSet::from([CommitId(0), CommitId(10)]),
            known_heads_order: VecDeque::from([CommitId(10)]),
            table_states: HashMap::from([
                (
                    TableKey {
                        branch_id: 1,
                        database: "postgres".into(),
                        table_id: 1,
                    },
                    TableAnalyzeState {
                        last_analyzed_at: Instant::now(),
                        post_est_rows: 100,
                        stats_row_count: 100,
                        stats_analyzed_at_ms: 1,
                    },
                ),
                (
                    TableKey {
                        branch_id: 1,
                        database: "postgres".into(),
                        table_id: 2,
                    },
                    TableAnalyzeState {
                        last_analyzed_at: Instant::now(),
                        post_est_rows: 200,
                        stats_row_count: 200,
                        stats_analyzed_at_ms: 1,
                    },
                ),
            ]),
            pending_recheck: HashMap::new(),
        };

        for cid in 11..(11 + MAX_KNOWN_HEADS as u64 + 500) {
            tracker.record_known_head(CommitId(cid));
        }
        assert!(tracker.known_heads.len() <= MAX_KNOWN_HEADS + 2);
        assert!(tracker.known_heads.contains(&CommitId(0)));
        assert!(tracker.known_heads.contains(&CommitId(10)));

        let live = HashSet::from([("postgres".to_string(), 1)]);
        tracker.prune_dropped_tables(1, &live);
        assert_eq!(tracker.table_states.len(), 1);
        assert!(tracker.table_states.contains_key(&TableKey {
            branch_id: 1,
            database: "postgres".into(),
            table_id: 1,
        }));
    }
}
