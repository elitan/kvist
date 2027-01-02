use std::borrow::Cow;
use std::cell::{Cell, OnceCell, RefCell};
use std::cmp::Ordering;
use std::collections::hash_map::Entry;
use std::collections::{BTreeMap, BTreeSet, HashMap, HashSet};
use std::sync::{Arc, OnceLock};
use std::time::{Instant, SystemTime, UNIX_EPOCH};

use kvist_store::{
    AdvisoryKey, CatalogVersion, CommitId, DiffEntry, KeyRange, KvOp, KvistStore, PagesAhead,
    ReadSet, ReadSnapshot, Shorten, StoreError, ValueReader, WalSyncFuture, WriteBatch,
    next_prefix,
};

use crate::ast::*;
use crate::builtins::{is_builtin, is_volatile_builtin};
use crate::catalog::*;
use crate::catalog_lookup::{CatalogLookup, Directory};
use crate::columns::{LazyFilter, RowColumnsView, UsedNames};
use crate::commit::{
    Effects, EmptyChildRef, LockSet, MAX_LOCKS, RangeSurvivors, ValidCheck, WriteSet, diff_key,
    merge_counters, preserve_survivors,
};
use crate::compiled::{CompiledExpr, compile_expr, split_and_conjuncts};
use crate::composite::{RowType, eval_field};
use crate::ctid::{CtidUse, expr_uses_ctid, query_uses_ctid, statement_uses_ctid};
use crate::error::{ErrorFields, SqlError, SqlResult, describe_key};
use crate::eval::{OuterRow, RowEnv, WasRead, count_volatile_call, eval_expr, pin_now_us};
use crate::foreign_keys::{
    Cascade, ChildKeyMatcher, ChildMatch, ChildRow, DeferredFkCheck, DeferredFkOutcome,
    ParentChange, check_references, validate_deferred_fks,
};
use crate::interrupt::{
    self, BranchTier, ClientWait, Interrupt, Locker, SessionLimits, format_duration_ms,
    instant_to_epoch_ms, limits_scans, now_instant, parse_duration_ms, spend_scan,
    transaction_timeout_error,
};
use crate::interval::MICROS_PER_DAY;
use crate::key_filter::{KeyFilter, KeyProbe};
use crate::key_lookup::{
    FEW_LOOKUPS, FEW_PENDING_WRITES, KnownRows, SCANNED_ROWS_PER_LOOKUP, estimate_cost,
    index_scan_prefix, is_rounded, rough_size,
};
use crate::memory::{
    self, GlobalMemoryBudget, MemoryReservation, QueryMemoryBudget, estimate_group_key_bytes,
    estimate_row_bytes, estimate_value_bytes,
};
#[cfg(test)]
use crate::multimodal::record_hnsw_batch_spill;
use crate::multimodal::{
    GinCursor, HnswBatch, HnswBuilder, HnswSearch, VectorMetric, add_fts_changes_from,
    fts_bm25_search, fts_delete_doc, fts_docs_of_totals, fts_index_prefix, fts_insert_doc,
    gin_delete_doc, gin_delete_lexemes, gin_entry_row_key, gin_index_prefix, gin_insert_doc,
    gin_insert_lexemes, gin_search_contains_ranked_with_interrupt,
    gin_search_contains_small_tokens, gin_search_contains_small_with_interrupt,
    gin_search_contains_with_interrupt, gin_search_trigrams,
    gin_search_tsquery_with_estimates_with_interrupt, hnsw_delete, hnsw_force_graph_insert,
    hnsw_force_row_by_row, hnsw_index_prefix, hnsw_insert, hnsw_search_width, trigram_keys,
};
use crate::numeric::PgNumeric;
use crate::old_keys::{
    OddKeys, has_odd_keys, is_other_type, may_be_left_over, odd_entries, odd_keys,
};
use crate::parser::{NAMED_ARG, VARIADIC_ARG, argument_value, base_name, call, parse_sql};
use crate::planner::{
    BoundExpr, ExplainTables, KeyValue, Planning, ScanPlan, extract_col_for_scan,
    format_explain_query, gives_text_vector, is_const_or_param, known_index_columns,
    plan_table_scan, same_index_expr,
};
use crate::plpgsql::{Budget, TriggerEvent};
use crate::range_scan::plan_primary_key_range;
use crate::read_ahead::{ReadAhead, read_rows};
use crate::same_names::without_marks;
use crate::stats::TableStats;
use crate::thread_state;
use crate::time_zone;
use crate::trgm;
use crate::tsearch;
use crate::types::{
    Columns, DataType, Value, encode_row, encode_sort_key, parse_as_of_timestamp_ms,
    row_has_floats, row_not_loaded,
};
use crate::typing::{
    check_assignable, common_type, comparable, series_type, static_type, undefined_operator,
    unify_or_fail,
};
use crate::vectorized::{
    AggState, GroupKey, HashableValue, JoinKeys, joined_row, kinds, vectorized_hash_join_multi,
};

#[cfg(test)]
mod add_column_tests;
mod analyze;
mod anti_join;
#[cfg(test)]
mod anti_join_tests;
mod any_of;
mod as_of;
#[cfg(test)]
mod catalog_filter_tests;
#[cfg(test)]
mod catalog_index_tests;
mod catalog_tables;
#[cfg(test)]
mod catalog_tests;
mod columns;
mod comments;
mod composites;
mod computed_keys;
mod constants;
mod copy;
mod ddl;
#[cfg(test)]
mod ddl_validation_tests;
#[cfg(test)]
mod deferrable_tests;
#[cfg(test)]
mod delete_range_tests;
#[cfg(test)]
mod fk_scan_tests;
#[cfg(test)]
mod index_build_tests;
mod overlay;
mod system_columns;
#[cfg(test)]
mod update_skip_tests;
use overlay::{FunctionChanges, Overlay, OverlayLookup, OverlayUndo, UndoLog};

#[cfg(test)]
type BeforeAutocommitStageHook = Box<dyn FnMut(bool)>;

#[cfg(test)]
thread_local! {
    /// Oracle test switch: turns every `delete_prefix` / `rekey_primary_key` range delete into
    /// per-key deletes so both paths can be compared end-to-end.
    pub(crate) static FORCE_PER_KEY_DELETE_RANGE: Cell<bool> = const { Cell::new(false) };
    /// Lowers the minimum row count for `try_delete_all_range` in tests.
    pub(crate) static DELETE_ALL_RANGE_MIN_ROWS: Cell<Option<u64>> = const { Cell::new(None) };
    /// Deterministic concurrency test hook invoked in `write_inner` right before `stage_commit`
    /// with `true` when the batch contains `DeleteRange` ops.
    pub(crate) static ON_BEFORE_AUTOCOMMIT_STAGE: RefCell<Option<BeforeAutocommitStageHook>> =
        const { RefCell::new(None) };
}

fn delete_all_range_min_rows() -> u64 {
    #[cfg(test)]
    if let Some(min) = DELETE_ALL_RANGE_MIN_ROWS.get() {
        return min;
    }
    MAX_LOCKS as u64
}

pub(crate) fn force_per_key_delete_range() -> bool {
    #[cfg(test)]
    {
        FORCE_PER_KEY_DELETE_RANGE.get()
    }
    #[cfg(not(test))]
    {
        false
    }
}

/// Delete every key with `prefix` via O(height) `DeleteRange` (or per-key deletes when the oracle
/// test switch `FORCE_PER_KEY_DELETE_RANGE` is active).
pub(crate) fn delete_prefix(
    view: &dyn KvView,
    wb: &mut WriteBatch,
    prefix: &[u8],
) -> SqlResult<()> {
    if !force_per_key_delete_range()
        && let Some(end) = next_prefix(prefix)
    {
        wb.delete_range(prefix.to_vec(), end);
        return Ok(());
    }
    for (k, _) in view.kv_scan_prefix(prefix)? {
        wb.delete(k);
    }
    Ok(())
}
#[cfg(test)]
mod dependent_tests;
mod dependents;
mod derived;
mod describe;
mod distinct_on;
mod domains;
mod ends;
mod enums;
mod exists;
mod extensions;
mod fast;
mod fast_multi;
mod filtered_first;
mod first_table;
mod functions;
mod group_skip;
mod group_topk;
mod hashed_rows;
mod in_lookup;
#[cfg(test)]
mod in_subquery_tests;
mod index_count;
mod index_entries;
mod join_groups;
mod joined_predicates;
mod joined_table;
mod joins;
mod known_keys;
mod known_sets;
mod known_values;
mod levels;
mod merge;
#[cfg(test)]
mod netting_tests;
mod next_table;
mod ordered;
mod ordered_join;
#[cfg(test)]
mod outer_join_tests;
mod outer_joins;
mod own_names;
mod parallel_filter;
mod prepared;
mod procedures;
#[cfg(test)]
mod relation_name_tests;
#[cfg(test)]
mod right_join_tests;
mod right_joins;
mod rls;
#[cfg(test)]
mod savepoint_tests;
mod select;
mod sequences;
mod set_ops;
#[cfg(test)]
mod set_ops_tests;
mod settings;
mod shown_types;
mod sliding;
mod srf;
mod stream;
mod stream_join;
#[cfg(test)]
mod streaming_agg_tests;
mod streaming_grouping_sets;
mod subquery;
mod table_locks;
mod topk;
mod trigger_ddl;
mod triggers;
mod type_names;
mod union_limit;
#[cfg(test)]
mod union_limit_tests;
mod used_once;
mod view_binding;
mod view_deps;
mod window_limit;
mod window_order_limit;
mod window_topn;
mod windows;
mod writes;

pub use any_of::AnyOf;
pub(crate) use any_of::find_any_of;
use catalog_tables::{ReadBefore, is_system_name};
use columns::compute_generated;
pub use columns::find_mutable_call;
use computed_keys::WhereOfJoin;
pub(crate) use constants::is_never_true;
pub use copy::{CopyIn, CopyOut};
use derived::Derived;
pub use describe::StatementCheckCache;
use describe::{series_name, settle_types, values_types};
use enums::{EnumType, label_position};
pub(crate) use enums::{enum_call_argument, row_exprs};
pub use fast::{CompiledFor, PkUpdate, RowLockWait};
pub use fast_multi::{FastMultiPlan, FastParams};
pub(crate) use first_table::and;
use functions::{FunctionsCache, Notices};
pub(crate) use functions::{definition as function_definition, has_user_call};
pub use hashed_rows::JOIN_MEMORY;
pub(crate) use joins::on_one_table;
use joins::{
    EarlyFilter, EarlyWhere, JoinKey, Joined, RowIndex, connected, equal_columns, is_constant_cast,
    may_go_first,
};
use known_keys::OtherRows;
use known_values::Target;
pub(crate) use levels::{for_each_column, for_each_name};
use next_table::NextJoin;
pub(crate) use ordered::{OrderedScan, alternatives, plan_ordered_scan};
use ordered_join::{FirstTable, Tried};
use own_names::as_written;
pub(crate) use select::explain_hints;
use select::{
    ExpandedGroupingSets, Grouping, JoinLimit, OutputPlan, SortKey, active_columns_for_set,
    canonical, check_unambiguous, collect_aggregates, collect_groupings, collect_windows,
    column_of, expand_grouping_sets, has_aggregates, has_grouping_funcs, is_grouping_call,
    merge_using_columns, merge_using_columns_for, natural_common_columns, placeholder,
    resolve_group_by, rewrite_aggregates, rewrite_grouping_exprs, rewrite_groupings,
    rewrite_srfs_at, rewrite_windows, rows_limit, scan_limit, star_columns,
};
pub(crate) use select::{
    contains_aggregate, contains_grouping, contains_srf, contains_window, for_each_child,
    for_each_child_mut, is_aggregate_call,
};
use sequences::{UsedSequences, save_sequence, sequence_columns};
pub(crate) use sequences::{for_each_sequence_name, is_sequence_function};
use settings::Settings;
pub(crate) use srf::{
    builtin_srf_columns, builtin_unnest_out_name, expr_is_tsvector, is_builtin_srf,
    is_populate_record_srf, tsvector_unnest_row_type, unnest_ambiguous_unknown,
};
use stream::Offer;
pub(crate) use stream::only_needs_row;
pub use stream::{PART_BYTES, RowStream, is_pure_stream_function};
use subquery::{IndexUse, OuterReads, Subquery};
pub(crate) use topk::MAX_TOPK_CAP;
pub(crate) use trigger_ddl::definition as trigger_definition;
use triggers::{Event, assigned_columns, is_view};
use windows::InputRows;
use writes::{DoUpdate, Upsert, Writes};

/// Results of `WITH` queries by lower-case name.
type CteMap = HashMap<String, CteResult>;

/// What a `WITH` query returned.
#[derive(Clone)]
struct CteResult {
    columns: Vec<ColumnInfo>,
    rows: Arc<Vec<Vec<Value>>>,
    /// The enums of the columns. Empty if there are none.
    enums: Vec<Option<EnumType>>,
    /// It changes data and has no `RETURNING`, so nothing can be read from it.
    is_unreadable: bool,
    /// RAII memory reservation covering `rows` for the lifetime of this CTE in `CteMap`.
    _mem: Option<Arc<MemoryReservation>>,
}

impl CteResult {
    fn new(columns: Vec<ColumnInfo>, rows: Vec<Vec<Value>>) -> Self {
        Self {
            columns,
            rows: Arc::new(rows),
            enums: Vec::new(),
            is_unreadable: false,
            _mem: None,
        }
    }
}

/// What a query wants to know from the scan of the table in its `FROM`. It goes to nothing else, so
/// what other scans do, like those of a view or a joined table, never counts for that query.
struct Asked<'a> {
    offer: Option<&'a Offer>,
    /// Set if the scan has checked all of the `WHERE` that it got.
    where_done: Cell<bool>,
    /// Set if the scan already ran `resolve_condition` on the whole `WHERE`.
    where_resolved: Cell<bool>,
    /// True when the query reads zero columns from this table outside `WHERE` (e.g. `SELECT 1`).
    skip_row_fetch: bool,
    /// The select list, if there is nothing left to do but this.
    select: Option<&'a [SelectItem]>,
    /// Set if that is done as well: the rows only have the columns that it selects.
    is_selected: Cell<bool>,
}

/// What a table scan returns besides the rows that match.
#[derive(Clone, Copy, Default, PartialEq)]
enum ScanMode {
    #[default]
    Any,
    /// They come in the order of the table, whichever way they were found.
    TableOrder,
    /// Only the first ones for `ORDER BY` and `LIMIT`, in the order of the table. If that takes
    /// reading more than this many others, there are none, and [`Asked::where_done`] is not set.
    FirstRows(usize),
}

/// Column names with their qualifiers, column types and rows.
type Relation = (
    Vec<(Option<String>, String)>,
    Vec<DataType>,
    Vec<Vec<Value>>,
);

/// Output of executing a single SQL statement.
#[derive(Debug, Clone)]
pub struct QueryResult {
    pub columns: Vec<ColumnInfo>,
    pub rows: Vec<Vec<Value>>,
    pub command_tag: String,
    pub rows_affected: u64,
}

impl QueryResult {
    pub fn empty(tag: impl Into<String>) -> Self {
        Self {
            columns: Vec::new(),
            rows: Vec::new(),
            command_tag: tag.into(),
            rows_affected: 0,
        }
    }

    pub fn rows(columns: Vec<ColumnInfo>, rows: Vec<Vec<Value>>) -> Self {
        let n = rows.len() as u64;
        Self {
            columns,
            rows,
            command_tag: format!("SELECT {n}"),
            rows_affected: n,
        }
    }
}

/// Encoded `[start, end)`.
pub(crate) type EncodedRange = (Option<Vec<u8>>, Option<Vec<u8>>);
type ReadRangeList = Vec<EncodedRange>;

/// A deferred unique or primary key check waiting for end-of-statement, `SET CONSTRAINTS`, or `COMMIT`.
#[derive(Clone, Debug, PartialEq, Eq, Hash)]
pub(super) struct DeferredUniqueCheck {
    pub table_id: u32,
    /// Where the catalog had the table when the row was written.
    pub table_key: Arc<[u8]>,
    pub index_id: u32,
    /// `PREFIX_IDX | table_id | index_id | sort_key(values)` (without db_prefix).
    pub prefix: Vec<u8>,
}

#[derive(Clone, Debug, PartialEq, Eq, Hash)]
pub(super) enum ConstraintTarget {
    Unique(u32, u32),
    ForeignKey(u32, String),
}

/// Snapshot of transaction-local deferrable constraint state for statement retry rollback.
struct ConstraintSnapshot {
    all: Option<bool>,
    modes: Vec<(ConstraintTarget, bool)>,
    deferred: Vec<DeferredUniqueCheck>,
    deferred_fks: Vec<DeferredFkCheck>,
}

/// Snapshot, catalog version, and matching `concurrent_survivors` set for a transaction.
/// Bundled together so saving and restoring a transaction's view can never desynchronize them.
#[derive(Clone)]
pub(super) struct TxSnapshotState {
    pub(super) snapshot: Arc<ReadSnapshot>,
    pub(super) cat_ver: u64,
    pub(super) concurrent_survivors: BTreeSet<Vec<u8>>,
}

/// Range deletes inherited by a function/DO fork from its enclosing transaction.
#[derive(Clone)]
struct StagedRangeDelete {
    snapshot: Arc<ReadSnapshot>,
    preserve_concurrent_inserts: bool,
    ranges: Vec<(Vec<u8>, Vec<u8>)>,
}

/// Active MVCC explicit transaction state with read-your-own-writes overlay, savepoints,
/// per-row locks for `READ COMMITTED` EvalPlanQual concurrency, and read-set / range-set
/// tracking for full Serializable Snapshot Isolation (SSI) & Convex-style reactive queries!
///
/// All keys are complete, that is, they include the prefix of the session's database.
struct TxState {
    /// Microseconds since 1970.
    started_us: i64,
    /// Monotonic wall-clock start of the transaction (for PG 17 `transaction_timeout`).
    started_at: Instant,
    isolation: IsolationLevel,
    read_only: bool,
    /// A statement other than `SET` or `SHOW` has run, so the isolation level is fixed.
    used: bool,
    snapshot: Arc<ReadSnapshot>,
    /// Catalog version `snapshot` belongs to.
    cat_ver: u64,
    /// Optional transaction-local override for `kvist.as_of_commit`:
    /// `None` = inherit session setting, `Some(None)` = explicit `latest`, `Some(Some(cid))` = pinned commit.
    as_of_commit: Option<Option<CommitId>>,
    /// When true, records ALL touched keys & ranges (`PREFIX_ROW`, `PREFIX_IDX`, `PREFIX_CAT_*`, etc.)
    /// for Convex-style reactive invalidation.
    track_reads: bool,
    /// Settings changed by `SET LOCAL` with their previous values (undone on COMMIT).
    local_settings: Vec<(String, Option<String>)>,
    /// All settings changed in this transaction (both `SET` and `SET LOCAL`) with previous values (undone on ROLLBACK).
    rollback_settings: Vec<(String, Option<String>)>,
    /// Uncommitted point writes and range deletes (`Overlay` keeps both fields private).
    overlay: Overlay,
    /// One entry per writing statement, re-checked against the branch head at `COMMIT`.
    staged: Vec<WriteSet>,
    /// Range deletes staged in an outer transaction before a function/DO fork was created.
    /// Needed so a fork's `refresh_snapshot` and `rollback_subtransaction` compute exact
    /// concurrent survivors.
    parent_deleted_ranges: Vec<StagedRangeDelete>,
    /// Raw catalog entries of the tables written to, as first seen.
    schema_deps: BTreeMap<Vec<u8>, Option<Vec<u8>>>,
    savepoints: Vec<Savepoint>,
    /// Per-row exclusive locks held until `COMMIT` / `ROLLBACK` in `READ COMMITTED` mode.
    held_locks: LockSet,
    /// True once this transaction acquired a transaction-scoped advisory lock (`pg_advisory_xact_lock`).
    has_xact_advisory_locks: Cell<bool>,
    /// Exact keys read during this transaction (SSI anti-dependency + reactive ReadSet).
    read_keys: RefCell<HashSet<Vec<u8>>>,
    /// Keys newly inserted into `read_keys` during an inline attempt, removed if the attempt
    /// unwinds with `NeedsOffload` so earlier SSI notes are preserved and partial ones are dropped.
    inline_added_read_keys: RefCell<Vec<Vec<u8>>>,
    /// Key ranges `[start, end)` scanned during this transaction (SSI predicate + reactive ReadSet).
    read_ranges: RefCell<ReadRangeList>,
    /// Tables scanned via unindexed full-table `SeqScan` during this transaction.
    full_table_scans: RefCell<Vec<String>>,
    /// `LISTEN`, `UNLISTEN` and `NOTIFY` take effect at `COMMIT`.
    channel_actions: Vec<ChannelAction>,
    /// `SET CONSTRAINTS ALL { DEFERRED | IMMEDIATE }` override for this transaction.
    constraints_all: Option<bool>,
    /// Per-constraint `SET CONSTRAINTS name { DEFERRED | IMMEDIATE }` overrides in chronological
    /// order.
    constraint_modes: Vec<(ConstraintTarget, bool)>,
    /// Deferred unique/PK checks validated at `COMMIT` or `SET CONSTRAINTS ... IMMEDIATE`.
    deferred_unique: Vec<DeferredUniqueCheck>,
    /// Deferred foreign key checks validated at `COMMIT` or `SET CONSTRAINTS ... IMMEDIATE`.
    deferred_fks: Vec<DeferredFkCheck>,
    aborted: bool,
    /// Begun by `begin_implicit`, and no `BEGIN` has followed.
    implicit: bool,
    /// Internal single-statement autocommit transaction created by `run_in_own_tx`.
    own_statement: bool,
    /// Runs one statement of a session whose isolation level is higher than `isolation`.
    one_snapshot: bool,
}

/// What a committed `LISTEN`, `UNLISTEN` or `NOTIFY` asks for.
#[derive(Clone, Debug, PartialEq)]
pub enum ChannelAction {
    Listen(String),
    /// Of all channels if there is none.
    Unlisten(Option<String>),
    Notify {
        channel: String,
        payload: String,
    },
}

struct Savepoint {
    name: String,
    /// Covers the statements up to the next savepoint, which has its own log.
    undo: UndoLog,
    staged: usize,
    /// Mark in `held_locks`.
    locks: usize,
    advisory_locks: Vec<(AdvisoryKey, u32)>,
    local_settings: Vec<(String, Option<String>)>,
    rollback_settings_len: usize,
    as_of_commit: Option<Option<CommitId>>,
    track_reads: bool,
    read_only: bool,
    channel_actions: usize,
    constraints_all: Option<bool>,
    constraint_modes: Vec<(ConstraintTarget, bool)>,
    deferred_unique: Vec<DeferredUniqueCheck>,
    deferred_fks: Vec<DeferredFkCheck>,
}

impl TxState {
    fn new(
        isolation: IsolationLevel,
        read_only: bool,
        (snapshot, cat_ver): (Arc<ReadSnapshot>, u64),
        track_reads: bool,
    ) -> Self {
        Self {
            started_us: chrono::Utc::now().timestamp_micros(),
            started_at: now_instant(),
            isolation,
            read_only,
            used: false,
            snapshot,
            cat_ver,
            as_of_commit: None,
            track_reads,
            local_settings: Vec::new(),
            rollback_settings: Vec::new(),
            overlay: Overlay::new(),
            staged: Vec::new(),
            parent_deleted_ranges: Vec::new(),
            schema_deps: BTreeMap::new(),
            savepoints: Vec::new(),
            held_locks: LockSet::default(),
            has_xact_advisory_locks: Cell::new(false),
            read_keys: RefCell::default(),
            inline_added_read_keys: RefCell::default(),
            read_ranges: RefCell::default(),
            full_table_scans: RefCell::default(),
            channel_actions: Vec::new(),
            constraints_all: None,
            constraint_modes: Vec::new(),
            deferred_unique: Vec::new(),
            deferred_fks: Vec::new(),
            aborted: false,
            implicit: false,
            own_statement: false,
            one_snapshot: false,
        }
    }

    /// Whether the next statement sees what others have committed until then.
    fn sees_new_commits(&self) -> bool {
        // The queries behind one ReadSet must all see the same commit.
        !self.track_reads
            && !self.one_snapshot
            // The other levels keep the snapshot of their first statement.
            && (self.isolation == IsolationLevel::ReadCommitted || !self.used)
    }

    /// Fails if what the transaction has written does not fit `head` with catalog version `ver`.
    fn check_fits(
        &self,
        store: &KvistStore,
        head: &ReadSnapshot,
        ver: u64,
        interrupt: &Interrupt,
    ) -> SqlResult<()> {
        if ver == self.cat_ver {
            return Ok(());
        }
        for (key, seen) in &self.schema_deps {
            // Our own rows are still laid out for the old schema.
            if is_outdated(key, seen.as_deref(), head.kv_get(key)?.as_deref()) {
                return Err(SqlError::serialization_failure());
            }
        }
        // Our row locks do not stop the branch from being reset or merged into, which changes the
        // version too. Our writes may not fit the new rows.
        for ws in &self.staged {
            if !ws.still_valid(store, head, ver, interrupt)? {
                return Err(SqlError::serialization_failure());
            }
        }
        Ok(())
    }

    /// Drop all but the first `keep` write sets, whose writes were taken back already. The
    /// transaction may keep the locks on their rows, but others need not wait for a change.
    fn forget_staged(&mut self, keep: usize, store: &KvistStore, branch_id: u64, owner: u64) {
        for ws in self.staged.drain(keep.min(self.staged.len())..) {
            for key in ws.changed_rows() {
                if !self.overlay.contains_key(key) {
                    store.set_row_changing(branch_id, key, owner, false);
                }
            }
        }
    }

    /// Snapshot of all staged range deletes (parent + own) for a forked function/DO session.
    fn all_range_deletes(&self) -> Vec<StagedRangeDelete> {
        let mut out = self.parent_deleted_ranges.clone();
        for ws in &self.staged {
            if !ws.deleted_ranges().is_empty() {
                out.push(StagedRangeDelete {
                    snapshot: Arc::clone(ws.snapshot()),
                    preserve_concurrent_inserts: ws.preserves_concurrent_inserts(),
                    ranges: ws.deleted_ranges().to_vec(),
                });
            }
        }
        out
    }

    /// Compute keys inside `DeleteRange`s that were inserted concurrently after each `DELETE`'s
    /// snapshot and are still live at `head` (read-only so `NeedsOffload` mutates nothing).
    /// Streams differences without reading overflow values and tracks key memory in `work_mem`.
    fn compute_concurrent_survivors(
        &self,
        store: &KvistStore,
        head: &ReadSnapshot,
        interrupt: &Interrupt,
    ) -> SqlResult<BTreeSet<Vec<u8>>> {
        if !self.overlay.has_deleted_ranges() {
            return Ok(BTreeSet::new());
        }
        let mut total_range_sets = self.parent_deleted_ranges.len();
        let mut any_preserves = self
            .parent_deleted_ranges
            .iter()
            .any(|p| p.preserve_concurrent_inserts);
        for ws in &self.staged {
            if !ws.deleted_ranges().is_empty() {
                total_range_sets += 1;
                any_preserves |= ws.preserves_concurrent_inserts();
            }
        }
        if total_range_sets == 0 || !any_preserves {
            return Ok(BTreeSet::new());
        }
        let head_cid = head.commit_id();
        let mut mem = MemoryReservation::new();
        let mut seen = 0usize;
        let mut candidates = BTreeSet::new();
        let mut collect_from =
            |snap: &ReadSnapshot, ranges: &[(Vec<u8>, Vec<u8>)]| -> SqlResult<()> {
                if snap.commit_id() == head_cid {
                    return Ok(());
                }
                for (start, end) in ranges {
                    let range = kvist_store::DiffRange {
                        start: Some(start.as_slice()),
                        end: Some(end.as_slice()),
                    };
                    store.for_each_difference::<SqlError>(snap, head, range, |d| {
                        seen += 1;
                        if seen.is_multiple_of(1024) {
                            interrupt.tick()?;
                        }
                        if d.old.is_none() && !candidates.contains(d.key) {
                            mem.try_grow_with(|| d.key.len() + 48)?;
                            candidates.insert(d.key.to_vec());
                        }
                        Ok(true)
                    })?;
                }
                Ok(())
            };
        for parent in &self.parent_deleted_ranges {
            if parent.preserve_concurrent_inserts {
                collect_from(&parent.snapshot, &parent.ranges)?;
            }
        }
        for ws in &self.staged {
            if ws.preserves_concurrent_inserts() {
                collect_from(ws.snapshot(), ws.deleted_ranges())?;
            }
        }
        if candidates.is_empty() || total_range_sets == 1 {
            return Ok(candidates);
        }
        let mut keep = BTreeSet::new();
        for key in candidates {
            seen += 1;
            if seen.is_multiple_of(1024) {
                interrupt.tick()?;
            }
            let mut deleted_by_any = false;
            for parent in &self.parent_deleted_ranges {
                let after = parent
                    .ranges
                    .partition_point(|(s, _)| s.as_slice() <= key.as_slice());
                let covers = after > 0 && key.as_slice() < parent.ranges[after - 1].1.as_slice();
                if covers
                    && (!parent.preserve_concurrent_inserts
                        || parent.snapshot.contains_key(&key)?)
                {
                    deleted_by_any = true;
                    break;
                }
            }
            if !deleted_by_any {
                for ws in &self.staged {
                    if ws.deleted_ranges_contain(&key)
                        && (!ws.preserves_concurrent_inserts()
                            || ws.snapshot().contains_key(&key)?)
                    {
                        deleted_by_any = true;
                        break;
                    }
                }
            }
            if !deleted_by_any {
                keep.insert(key);
            }
        }
        Ok(keep)
    }

    pub(super) fn save_snapshot_state(&self) -> TxSnapshotState {
        TxSnapshotState {
            snapshot: Arc::clone(&self.snapshot),
            cat_ver: self.cat_ver,
            concurrent_survivors: self.overlay.concurrent_survivors().clone(),
        }
    }

    pub(super) fn restore_snapshot_state(&mut self, state: TxSnapshotState) {
        self.snapshot = state.snapshot;
        self.cat_ver = state.cat_ver;
        self.overlay
            .set_concurrent_survivors(state.concurrent_survivors);
    }

    fn sync_concurrent_survivors(
        &mut self,
        store: &KvistStore,
        interrupt: &Interrupt,
    ) -> SqlResult<()> {
        let survivors = self.compute_concurrent_survivors(store, &self.snapshot, interrupt)?;
        self.overlay.set_concurrent_survivors(survivors);
        Ok(())
    }

    /// Serializable transactions track every row and index read. Catalog entries are covered by
    /// `schema_deps`.
    fn tracks_reads_of(&self, key: &[u8]) -> bool {
        self.isolation == IsolationLevel::Serializable
            && strip_db_namespace(key).first() != Some(&0x01)
    }

    /// Remember a read of `key`, if this transaction tracks it.
    fn record_key(&self, key: &[u8]) {
        if (self.track_reads || self.tracks_reads_of(key))
            && self.read_keys.borrow_mut().insert(key.to_vec())
            && kvist_store::is_inline_attempt()
        {
            self.inline_added_read_keys.borrow_mut().push(key.to_vec());
        }
    }

    /// Remember a scan of `[start, end)`, if this transaction tracks it.
    fn record_range(&self, start: Option<&[u8]>, end: Option<&[u8]>) {
        if self.track_reads
            || (self.isolation == IsolationLevel::Serializable
                && start.is_none_or(|k| self.tracks_reads_of(k)))
        {
            self.read_ranges
                .borrow_mut()
                .push((start.map(Vec::from), end.map(Vec::from)));
        }
    }

    /// The ranges a serializable transaction has read, merged. Leaves none behind.
    fn take_read_ranges(&self) -> Vec<KeyRange> {
        if self.isolation != IsolationLevel::Serializable {
            return Vec::new();
        }
        let ranges = self.read_ranges.take().into_iter();
        let mut ranges = ranges
            .map(|(start, end)| KeyRange::new(start, end))
            .collect();
        KeyRange::merge(&mut ranges);
        ranges
    }

    /// A row or index entry read by this transaction was changed by someone else. `ranges` are
    /// those of [`Self::take_read_ranges`].
    fn read_conflict(
        &self,
        store: &KvistStore,
        head: &ReadSnapshot,
        ranges: &[KeyRange],
    ) -> SqlResult<bool> {
        if self.isolation != IsolationLevel::Serializable
            || head.commit_id() == self.snapshot.commit_id()
        {
            return Ok(false);
        }
        let (diffs, _) = store.diff_commits(self.snapshot.commit_id(), head.commit_id())?;
        let keys = self.read_keys.borrow();
        Ok(diffs.iter().map(diff_key).any(|k| {
            self.tracks_reads_of(k) && (keys.contains(k) || KeyRange::any_contains(ranges, k))
        }))
    }
}

/// The part of `[start, end)` that a scan has seen if it stopped at `last`. The rest had no
/// influence on its result.
pub(super) fn scanned_span(
    start: Option<&[u8]>,
    end: Option<&[u8]>,
    last: Option<&[u8]>,
    rev: bool,
) -> (Option<Vec<u8>>, Option<Vec<u8>>) {
    let (start, end) = (start.map(Vec::from), end.map(Vec::from));
    match last {
        None => (start, end),
        Some(k) if rev => (Some(k.to_vec()), end),
        Some(k) => (start, Some([k, &[0]].concat())),
    }
}

/// The key a scan stopped at because of its limit.
fn stopped_at(rows: &[(Vec<u8>, Vec<u8>)], limit: Option<usize>) -> Option<&[u8]> {
    rows.last()
        .filter(|_| limit == Some(rows.len()))
        .map(|(k, _)| k.as_slice())
}

impl TxState {
    /// Remember for conflict checks and live queries what a scan has read.
    fn record_scan(
        &self,
        start: Option<&[u8]>,
        end: Option<&[u8]>,
        last: Option<&[u8]>,
        rev: bool,
    ) {
        let (start, end) = scanned_span(start, end, last, rev);
        self.record_range(start.as_deref(), end.as_deref());
    }
}

impl TxState {
    fn view(&self) -> TxView<'_> {
        TxView {
            tx: self,
            overlay: &self.overlay,
        }
    }
}

/// What a transaction reads if `overlay` is all that it has written.
#[derive(Clone, Copy)]
struct TxView<'a> {
    tx: &'a TxState,
    overlay: &'a Overlay,
}

impl KvView for TxView<'_> {
    fn kv_get(&self, key: &[u8]) -> SqlResult<Option<Vec<u8>>> {
        self.tx.record_key(key);
        if let Some(docs) = fts_docs_of_totals(key) {
            // Totals are only written on commit. Count what this transaction changed so far.
            let end = next_prefix(&docs);
            let (cleared, changes) = self.overlay.fts_changes(key, &docs, end.as_deref());
            return add_fts_changes_from(&*self.tx.snapshot, key, cleared, changes);
        }
        match self.overlay.lookup(key) {
            OverlayLookup::Put(v) => Ok(Some(v.to_vec())),
            OverlayLookup::Deleted => Ok(None),
            OverlayLookup::Unchanged => self.tx.snapshot.kv_get(key),
        }
    }

    fn kv_get_with(
        &self,
        key: &[u8],
        f: &mut dyn FnMut(&[u8]) -> SqlResult<()>,
    ) -> SqlResult<bool> {
        self.tx.record_key(key);
        if let Some(docs) = fts_docs_of_totals(key) {
            let end = next_prefix(&docs);
            let (cleared, changes) = self.overlay.fts_changes(key, &docs, end.as_deref());
            return match add_fts_changes_from(&*self.tx.snapshot, key, cleared, changes)? {
                Some(v) => f(&v).map(|()| true),
                None => Ok(false),
            };
        }
        match self.overlay.lookup(key) {
            OverlayLookup::Put(v) => f(v).map(|()| true),
            OverlayLookup::Deleted => Ok(false),
            OverlayLookup::Unchanged => self.tx.snapshot.kv_get_with(key, f),
        }
    }

    fn kv_scan_prefix(&self, prefix: &[u8]) -> SqlResult<Vec<(Vec<u8>, Vec<u8>)>> {
        if prefix.is_empty() {
            return self.kv_range(None, None);
        }
        let end = next_prefix(prefix);
        self.kv_range(Some(prefix), end.as_deref())
    }

    fn kv_range(
        &self,
        start: Option<&[u8]>,
        end: Option<&[u8]>,
    ) -> SqlResult<Vec<(Vec<u8>, Vec<u8>)>> {
        self.kv_range_limit(start, end, None)
    }

    fn kv_range_limit(
        &self,
        start: Option<&[u8]>,
        end: Option<&[u8]>,
        limit: Option<usize>,
    ) -> SqlResult<Vec<(Vec<u8>, Vec<u8>)>> {
        let rows = self
            .overlay
            .scan_with(&*self.tx.snapshot, start, end, limit, false, None)?;
        (self.tx).record_scan(start, end, stopped_at(&rows, limit), false);
        Ok(rows)
    }

    fn kv_range_rev_limit(
        &self,
        start: Option<&[u8]>,
        end: Option<&[u8]>,
        limit: usize,
    ) -> SqlResult<Vec<(Vec<u8>, Vec<u8>)>> {
        let limit = Some(limit);
        let rows = self
            .overlay
            .scan_with(&*self.tx.snapshot, start, end, limit, true, None)?;
        (self.tx).record_scan(start, end, stopped_at(&rows, limit), true);
        Ok(rows)
    }

    fn kv_get_columns(&self, key: &[u8], columns: &Columns<'_>) -> SqlResult<Option<Vec<u8>>> {
        self.tx.record_key(key);
        match self.overlay.lookup(key) {
            OverlayLookup::Put(v) => Ok(Some(v.to_vec())),
            OverlayLookup::Deleted => Ok(None),
            OverlayLookup::Unchanged => self.tx.snapshot.kv_get_columns(key, columns),
        }
    }

    fn kv_range_columns(
        &self,
        start: Option<&[u8]>,
        end: Option<&[u8]>,
        limit: Option<usize>,
        columns: &Columns<'_>,
    ) -> SqlResult<Vec<(Vec<u8>, Vec<u8>)>> {
        let rows =
            self.overlay
                .scan_with(&*self.tx.snapshot, start, end, limit, false, Some(columns))?;
        (self.tx).record_scan(start, end, stopped_at(&rows, limit), false);
        Ok(rows)
    }

    fn kv_range_rev_columns(
        &self,
        start: Option<&[u8]>,
        end: Option<&[u8]>,
        limit: usize,
        columns: &Columns<'_>,
    ) -> SqlResult<Vec<(Vec<u8>, Vec<u8>)>> {
        let limit = Some(limit);
        let rows =
            self.overlay
                .scan_with(&*self.tx.snapshot, start, end, limit, true, Some(columns))?;
        (self.tx).record_scan(start, end, stopped_at(&rows, limit), true);
        Ok(rows)
    }

    fn kv_estimate_range(&self, start: Option<&[u8]>, end: Option<&[u8]>) -> SqlResult<u64> {
        self.tx.record_range(start, end);
        self.overlay.estimate_with(&*self.tx.snapshot, start, end)
    }

    fn tracks_reads(&self) -> bool {
        self.tx.track_reads || self.tx.isolation == IsolationLevel::Serializable
    }

    fn kv_read_ahead(&self, keys: Vec<&[u8]>) -> PagesAhead {
        self.tx.snapshot.kv_read_ahead(keys)
    }

    fn kv_rough_size(&self, start: Option<&[u8]>, end: Option<&[u8]>) -> SqlResult<u64> {
        self.tx.snapshot.kv_rough_size(start, end)
    }

    fn kv_pending_writes(&self, start: Option<&[u8]>, end: Option<&[u8]>, far: usize) -> usize {
        self.overlay.pending_writes(start, end, far)
    }
}

/// Lightweight `KvView` wrapper recording all keys & ranges touched by a standalone tracked query.
struct TrackingSnapshotView<'a> {
    snap: &'a ReadSnapshot,
    read_set: &'a RefCell<Option<ReadSet>>,
}

impl KvView for TrackingSnapshotView<'_> {
    fn kv_get(&self, key: &[u8]) -> SqlResult<Option<Vec<u8>>> {
        if let Some(rs) = self.read_set.borrow_mut().as_mut() {
            rs.record_key(key.to_vec());
        }
        self.snap.kv_get(key)
    }

    fn kv_get_with(
        &self,
        key: &[u8],
        f: &mut dyn FnMut(&[u8]) -> SqlResult<()>,
    ) -> SqlResult<bool> {
        if let Some(rs) = self.read_set.borrow_mut().as_mut() {
            rs.record_key(key.to_vec());
        }
        self.snap.kv_get_with(key, f)
    }

    fn kv_scan_prefix(&self, prefix: &[u8]) -> SqlResult<Vec<(Vec<u8>, Vec<u8>)>> {
        if prefix.is_empty() {
            return self.kv_range(None, None);
        }
        let end = next_prefix(prefix);
        self.kv_range(Some(prefix), end.as_deref())
    }

    fn kv_range(
        &self,
        start: Option<&[u8]>,
        end: Option<&[u8]>,
    ) -> SqlResult<Vec<(Vec<u8>, Vec<u8>)>> {
        if let Some(rs) = self.read_set.borrow_mut().as_mut() {
            rs.record_range(start.map(Vec::from), end.map(Vec::from));
        }
        self.snap.kv_range(start, end)
    }

    fn kv_range_limit(
        &self,
        start: Option<&[u8]>,
        end: Option<&[u8]>,
        limit: Option<usize>,
    ) -> SqlResult<Vec<(Vec<u8>, Vec<u8>)>> {
        let rows = self.snap.kv_range_limit(start, end, limit)?;
        if let Some(rs) = self.read_set.borrow_mut().as_mut() {
            let (lo, hi) = scanned_span(start, end, stopped_at(&rows, limit), false);
            rs.record_range(lo, hi);
        }
        Ok(rows)
    }

    fn kv_range_rev_limit(
        &self,
        start: Option<&[u8]>,
        end: Option<&[u8]>,
        limit: usize,
    ) -> SqlResult<Vec<(Vec<u8>, Vec<u8>)>> {
        let rows = self.snap.kv_range_rev_limit(start, end, limit)?;
        if let Some(rs) = self.read_set.borrow_mut().as_mut() {
            let (lo, hi) = scanned_span(start, end, stopped_at(&rows, Some(limit)), true);
            rs.record_range(lo, hi);
        }
        Ok(rows)
    }

    fn kv_estimate_range(&self, start: Option<&[u8]>, end: Option<&[u8]>) -> SqlResult<u64> {
        if let Some(rs) = self.read_set.borrow_mut().as_mut() {
            rs.record_range(start.map(Vec::from), end.map(Vec::from));
        }
        self.snap.kv_estimate_range(start, end)
    }

    fn tracks_reads(&self) -> bool {
        self.read_set.borrow().is_some()
    }

    fn kv_read_ahead(&self, keys: Vec<&[u8]>) -> PagesAhead {
        self.snap.kv_read_ahead(keys)
    }

    fn kv_rough_size(&self, start: Option<&[u8]>, end: Option<&[u8]>) -> SqlResult<u64> {
        self.snap.kv_rough_size(start, end)
    }

    fn kv_get_columns(&self, key: &[u8], columns: &Columns<'_>) -> SqlResult<Option<Vec<u8>>> {
        if let Some(rs) = self.read_set.borrow_mut().as_mut() {
            rs.record_key(key.to_vec());
        }
        self.snap.kv_get_columns(key, columns)
    }

    fn kv_range_columns(
        &self,
        start: Option<&[u8]>,
        end: Option<&[u8]>,
        limit: Option<usize>,
        columns: &Columns<'_>,
    ) -> SqlResult<Vec<(Vec<u8>, Vec<u8>)>> {
        let rows = self.snap.kv_range_columns(start, end, limit, columns)?;
        if let Some(rs) = self.read_set.borrow_mut().as_mut() {
            let (lo, hi) = scanned_span(start, end, stopped_at(&rows, limit), false);
            rs.record_range(lo, hi);
        }
        Ok(rows)
    }

    fn kv_range_rev_columns(
        &self,
        start: Option<&[u8]>,
        end: Option<&[u8]>,
        limit: usize,
        columns: &Columns<'_>,
    ) -> SqlResult<Vec<(Vec<u8>, Vec<u8>)>> {
        let rows = (self.snap).kv_range_rev_columns(start, end, limit, columns)?;
        if let Some(rs) = self.read_set.borrow_mut().as_mut() {
            let (lo, hi) = scanned_span(start, end, stopped_at(&rows, Some(limit)), true);
            rs.record_range(lo, hi);
        }
        Ok(rows)
    }
}

/// Read-write view that applies uncommitted `WriteBatch` ops immediately for intra-statement visibility.
pub(crate) struct OverlayView<'a> {
    base: &'a dyn KvView,
    pending: Overlay,
}

impl<'a> OverlayView<'a> {
    pub(crate) fn new(base: &'a dyn KvView) -> Self {
        Self {
            base,
            pending: Overlay::new(),
        }
    }

    pub(crate) fn apply_batch(&mut self, batch: &WriteBatch) {
        self.pending.apply_batch_ref(batch);
    }
}

impl KvView for OverlayView<'_> {
    fn kv_get(&self, key: &[u8]) -> SqlResult<Option<Vec<u8>>> {
        match self.pending.lookup(key) {
            OverlayLookup::Put(v) => Ok(Some(v.to_vec())),
            OverlayLookup::Deleted => Ok(None),
            OverlayLookup::Unchanged => self.base.kv_get(key),
        }
    }

    fn kv_get_with(
        &self,
        key: &[u8],
        f: &mut dyn FnMut(&[u8]) -> SqlResult<()>,
    ) -> SqlResult<bool> {
        match self.pending.lookup(key) {
            OverlayLookup::Put(v) => f(v).map(|()| true),
            OverlayLookup::Deleted => Ok(false),
            OverlayLookup::Unchanged => self.base.kv_get_with(key, f),
        }
    }

    fn kv_scan_prefix(&self, prefix: &[u8]) -> SqlResult<Vec<(Vec<u8>, Vec<u8>)>> {
        if prefix.is_empty() {
            return self.kv_range(None, None);
        }
        let end = next_prefix(prefix);
        self.kv_range(Some(prefix), end.as_deref())
    }

    fn kv_range(
        &self,
        start: Option<&[u8]>,
        end: Option<&[u8]>,
    ) -> SqlResult<Vec<(Vec<u8>, Vec<u8>)>> {
        self.kv_range_limit(start, end, None)
    }

    fn kv_range_limit(
        &self,
        start: Option<&[u8]>,
        end: Option<&[u8]>,
        limit: Option<usize>,
    ) -> SqlResult<Vec<(Vec<u8>, Vec<u8>)>> {
        self.pending
            .scan_with(self.base, start, end, limit, false, None)
    }

    fn kv_estimate_range(&self, start: Option<&[u8]>, end: Option<&[u8]>) -> SqlResult<u64> {
        self.pending.estimate_with(self.base, start, end)
    }

    fn tracks_reads(&self) -> bool {
        self.base.tracks_reads()
    }

    fn kv_read_ahead(&self, keys: Vec<&[u8]>) -> PagesAhead {
        self.base.kv_read_ahead(keys)
    }

    fn kv_rough_size(&self, start: Option<&[u8]>, end: Option<&[u8]>) -> SqlResult<u64> {
        self.base.kv_rough_size(start, end)
    }

    fn kv_pending_writes(&self, start: Option<&[u8]>, end: Option<&[u8]>, far: usize) -> usize {
        self.base
            .kv_pending_writes(start, end, far)
            .saturating_add(self.pending.pending_writes(start, end, far))
    }
}

/// What a statement reads: the open transaction or one snapshot, narrowed to one database.
struct BaseView<'a> {
    source: BaseSource<'a>,
    prefix: &'a [u8],
}

enum BaseSource<'a> {
    Tx(TxView<'a>),
    Snapshot(Arc<ReadSnapshot>),
}

impl BaseView<'_> {
    fn scoped(&self) -> DbScopedView<'_, dyn KvView + '_> {
        DbScopedView {
            inner: match &self.source {
                BaseSource::Tx(tx) => tx,
                BaseSource::Snapshot(s) => &**s,
            },
            prefix: self.prefix,
        }
    }
}

impl KvView for BaseView<'_> {
    fn kv_get(&self, key: &[u8]) -> SqlResult<Option<Vec<u8>>> {
        self.scoped().kv_get(key)
    }

    fn kv_get_with(
        &self,
        key: &[u8],
        f: &mut dyn FnMut(&[u8]) -> SqlResult<()>,
    ) -> SqlResult<bool> {
        self.scoped().kv_get_with(key, f)
    }

    fn kv_scan_prefix(&self, prefix: &[u8]) -> SqlResult<Vec<(Vec<u8>, Vec<u8>)>> {
        self.scoped().kv_scan_prefix(prefix)
    }

    fn kv_range(
        &self,
        start: Option<&[u8]>,
        end: Option<&[u8]>,
    ) -> SqlResult<Vec<(Vec<u8>, Vec<u8>)>> {
        self.scoped().kv_range(start, end)
    }

    fn kv_range_limit(
        &self,
        start: Option<&[u8]>,
        end: Option<&[u8]>,
        limit: Option<usize>,
    ) -> SqlResult<Vec<(Vec<u8>, Vec<u8>)>> {
        self.scoped().kv_range_limit(start, end, limit)
    }

    fn kv_range_rev_limit(
        &self,
        start: Option<&[u8]>,
        end: Option<&[u8]>,
        limit: usize,
    ) -> SqlResult<Vec<(Vec<u8>, Vec<u8>)>> {
        self.scoped().kv_range_rev_limit(start, end, limit)
    }

    fn kv_range_rev_columns(
        &self,
        start: Option<&[u8]>,
        end: Option<&[u8]>,
        limit: usize,
        columns: &Columns<'_>,
    ) -> SqlResult<Vec<(Vec<u8>, Vec<u8>)>> {
        self.scoped()
            .kv_range_rev_columns(start, end, limit, columns)
    }

    fn kv_estimate_range(&self, start: Option<&[u8]>, end: Option<&[u8]>) -> SqlResult<u64> {
        self.scoped().kv_estimate_range(start, end)
    }

    fn tracks_reads(&self) -> bool {
        self.scoped().tracks_reads()
    }

    fn kv_read_ahead(&self, keys: Vec<&[u8]>) -> PagesAhead {
        self.scoped().kv_read_ahead(keys)
    }

    fn kv_rough_size(&self, start: Option<&[u8]>, end: Option<&[u8]>) -> SqlResult<u64> {
        self.scoped().kv_rough_size(start, end)
    }

    fn kv_pending_writes(&self, start: Option<&[u8]>, end: Option<&[u8]>, far: usize) -> usize {
        self.scoped().kv_pending_writes(start, end, far)
    }
}

/// Snapshot shared by everything one autocommit statement does.
#[derive(Default)]
struct StatementState {
    snapshot: Option<(Arc<ReadSnapshot>, u64)>,
    /// Scoped historical snapshot for a uniform inline `AS OF` query. While `Some`, reads
    /// inside this query see this commit without altering `kvist.as_of_commit` or `now()`.
    as_of_snap: Option<Arc<ReadSnapshot>>,
    /// Wall-clock timestamp (ms) captured once per statement for relative `AS OF` durations.
    as_of_now_ms: Option<u64>,
    /// Per-statement cache of HEAD table RLS lookups keyed by historical `(id, schema, name)`.
    head_rls_cache: Option<Box<HeadRlsCache>>,
    /// Catalog version of a cached schema used before `snapshot` was taken.
    cat_ver: Option<u64>,
    /// What the statement replaced in the overlay of the open transaction, in this order.
    replaced: Vec<OverlayUndo>,
    /// What the transaction had written before the statement, if that is what queries read.
    before: Option<Arc<Overlay>>,
    /// What it added to `schema_deps` of the open transaction.
    new_deps: Vec<Vec<u8>>,
    before_functions: Option<functions::BeforeFunctions>,
    /// The decoded catalog, and what the statement read it from.
    catalog: Option<(CatalogSource, Arc<CatalogLookup>)>,
    /// `AFTER` triggers to fire once all rows are written.
    waiting: triggers::Queue,
}

/// Changes whenever the running statement starts to see another catalog.
#[derive(Clone, Copy, PartialEq)]
enum CatalogSource {
    Version(u64),
    /// Without a version (see `has_catalog_version`): the snapshot, and how many writes this
    /// statement has staged on top of it.
    Unversioned(CommitId, usize),
}

/// Columns by schema, if a query names one, and table.
type ColumnsByTable = HashMap<(Option<String>, String), Vec<ColumnInfo>>;

/// Versioned per-session `\x01cat/stat/<table_id>` cache (sorted by `table_id` for O(log N)
/// hash-free lookups and minimal `Session` footprint).
type StatsCache = (u64, Vec<(u32, Option<Arc<TableStats>>)>);

/// Versioned per-session HEAD `table.id -> (schema, name)` map for `with_head_rls`.
type HeadTableIds = (u64, HashMap<u32, (String, String)>);

/// Per-statement cache of HEAD table RLS lookups keyed by historical `(id, schema, name)`.
type HeadRlsCache = HashMap<(u32, String, String), Option<TableSchema>>;

/// Stands for the schemas of any pinned commit. The versions of a store start at 1.
const NO_CATALOG_VERSION: u64 = 0;

/// Interactive SQL session bound to one branch of a `KvistStore` and an isolated database.
pub struct Session {
    store: KvistStore,
    branch: String,
    branch_arc: Arc<str>,
    /// The exact branch this session belongs to, not a later one with the same name.
    branch_id: Option<u64>,
    /// Schema version of that branch. `None` like `branch_id`.
    catalog: Option<CatalogVersion>,
    /// `store.branch_deletes()` when `branch_id` was last known to be current.
    checked_deletes: Cell<u64>,
    database: String,
    database_arc: Arc<str>,
    db_prefix: Vec<u8>,
    tx: Option<TxState>,
    /// Session-level historical commit pin (`SET kvist.as_of_commit = <id>`).
    as_of_commit: Option<CommitId>,
    /// Session-level reactive read-set tracking toggle (`SET kvist.track_reads = on`).
    track_reads: bool,
    /// Last CommitId produced by a write committed through this session (powers `kvist_last_commit()`).
    last_commit_id: Option<CommitId>,
    channel_actions: Vec<ChannelAction>,
    /// Last accumulated `ReadSet` for standalone auto-commit tracked queries.
    last_read_set: RefCell<Option<ReadSet>>,
    settings: Settings,
    /// Server-enforced branch tier & timeout limits (default: unlimited).
    limits: SessionLimits,
    /// Optional process-wide query memory budget shared across branches/projects.
    memory_budget: Option<Arc<GlobalMemoryBudget>>,
    /// Per-session cached unshared `QueryMemoryBudget` reused across OLTP statements to avoid
    /// heap allocation and global `Arc` refcount atomics when queries stay under one batch.
    reusable_budget: Option<Arc<QueryMemoryBudget>>,
    /// What `RESET` goes back to, where that is not the default of the server.
    startup_settings: HashMap<String, String>,
    /// Custom settings (names with a dot) that have ever been set in this session.
    /// PostgreSQL keeps their placeholder for the rest of the session even after RESET/ROLLBACK/DISCARD ALL.
    known_custom_settings: RefCell<HashSet<String>>,
    /// Deferred `set_config(name, val, is_local)` updates collected while evaluating expressions.
    /// `None` means reset to default (NULL passed to `set_config`); `Some(v)` stores `v` literally.
    pending_settings: RefCell<Vec<(String, Option<String>, bool)>>,
    /// Deferred `pg_notify(channel, payload)` notifications collected while evaluating expressions.
    pending_notifications: RefCell<Vec<ChannelAction>>,
    /// 1-nanosecond per-session schema cache invalidated automatically on DDL (`catalog`).
    schema_cache: RefCell<(u64, HashMap<String, Arc<TableSchema>>)>,
    /// O(1) per-session `\x01cat/stat/<table_id>` cache (`(cat_ver, table_id -> Option<Arc<TableStats>>)`),
    /// invalidated automatically whenever `ANALYZE`, `TRUNCATE`, `ALTER TABLE`, or `DROP TABLE`
    /// commits stats/DDL and advances `catalog`.
    stats_cache: RefCell<StatsCache>,
    /// Columns of the virtual tables that queries named so far. They never change.
    virtual_columns: RefCell<ColumnsByTable>,
    /// Names and ids of everything in a `catalog_version`, for the tables of `pg_catalog`.
    directory: RefCell<Option<(u64, Arc<Directory>)>>,
    /// Which tables reference which in a `catalog_version`.
    references_cache: RefCell<Option<(u64, Arc<References>)>>,
    /// Lazily populated HEAD `table.id -> (schema, name)` map keyed by HEAD catalog version,
    /// avoiding repeated full-catalog scans in `with_head_rls` for renamed or dropped tables.
    head_table_ids: RefCell<HeadTableIds>,
    /// Outer row bindings stack for correlated subqueries & LATERAL joins (`WHERE x.b < t1.b`).
    outer_scope: RefCell<Arc<Vec<OuterRow>>>,
    /// Set while `run_statement` is active; reads outside of it always see the newest commit.
    in_statement: bool,
    statement: RefCell<StatementState>,
    /// Types of the parameters of the running statement.
    param_types: RefCell<Vec<Option<DataType>>>,
    /// Session-scoped prepared statements (`PREPARE` and named wire `Parse`).
    prepared_statements: HashMap<String, Arc<prepared::PreparedEntry>>,
    /// Row locks of the running autocommit statement, kept across retries.
    statement_locks: LockSet,
    /// The same for `run_atomic_stmt`, see [`Locker::earlier`].
    earlier_locks: RefCell<LockSet>,
    /// The running statement lost a race and must be run again on a newer snapshot.
    retry: Cell<bool>,
    /// How often the running statement has started, with this time.
    attempt: usize,
    /// Nothing in the open transaction has read rows before the running statement.
    is_first_in_tx: bool,
    /// Views currently being expanded.
    view_depth: Cell<usize>,
    /// Table IDs whose RLS policies are currently being evaluated (cycle detection -> `42P17`).
    rls_active_tables: RefCell<Vec<u32>>,
    /// The catalog keys of the views whose columns are being looked up, see `visit_view`.
    visited_views: RefCell<HashSet<Vec<u8>>>,
    /// Views and subqueries in `FROM` run as they are written, see `derived.rs`.
    as_written: Cell<bool>,
    /// The joins in the view or subquery that runs next must keep the order of their first table.
    keep_table_order: Cell<bool>,
    /// The joins of the next `SELECT` are known to be right, see `outer_joins.rs`.
    joins_are_known: Cell<bool>,
    /// Those that the running search for enums has seen. Without this, views that name each other
    /// several times would take exponential time.
    enums_of_views: RefCell<Option<enums::EnumsOfViews>>,
    /// Of the running subquery, not counting those inside of it.
    index_use: Cell<IndexUse>,
    /// The running statement was checked, and all of its names exist.
    names_exist: Cell<bool>,
    /// Subqueries of the running statement, with the results that do not depend on an outer row.
    subqueries: RefCell<HashMap<QueryId, Subquery>>,
    /// Rows locked by `SELECT ... FOR UPDATE` in the running statement.
    pending_locks: RefCell<PendingLocks>,
    transaction_id: OnceCell<u32>,
    /// The running query needs system columns to lock rows or because it names them.
    needs_ctid: Cell<bool>,
    /// Where the running query uses the column.
    ctid_use: RefCell<CtidUse>,
    /// What the next table scan has to return.
    scan_mode: Cell<ScanMode>,
    /// The result of the next query becomes a set, see [`Session::for_a_set`].
    makes_set: Cell<bool>,
    /// How many rows the last scan for [`ScanMode::FirstRows`] read.
    first_rows_read: Cell<usize>,
    /// The running statement reads all columns, because it used one that was left out.
    pub(crate) read_all_columns: Cell<bool>,
    /// The running autocommit `DELETE FROM t` exceeded the hole-punch survivor cap and fell back
    /// to per-key deletes for the rest of this statement.
    skip_delete_all_range: Cell<bool>,
    /// The running statement took or released a lock that it does not give back if it runs again.
    changed_session_locks: Cell<bool>,
    /// Re-entrant count of session-scoped advisory locks currently held by this session.
    session_advisory_locks: Cell<usize>,
    /// A column that scans leave out even though it is used, or `*`.
    #[cfg(test)]
    pub(crate) forget_column: Option<String>,
    /// The last column that was missed because of it.
    #[cfg(test)]
    pub(crate) missed_column: RefCell<String>,
    /// Owner of this session's row locks and advisory locks.
    lock_owner: u64,
    /// Unique per-session backend PID (`pg_backend_pid()`, `BackendKeyData`, `pg_locks.pid`, `pg_stat_activity.pid`).
    backend_pid: i32,
    /// RAII registration in `store`'s branch-scoped session registry (`None` for forked sessions or unknown branches).
    registration: Option<kvist_store::SessionRegistration>,
    /// True while an outer caller (`kvist-wire` or `execute_sql`) manages the active/idle query window.
    activity_managed_externally: bool,
    used_sequences: RefCell<UsedSequences>,
    /// Position of the row that `insert_rows` is at, for errors of `COPY`.
    inserting: Cell<Option<usize>>,
    interrupt: Arc<Interrupt>,
    /// The transition tables of the running trigger, which its queries see like those in `WITH`.
    transitions: RefCell<Arc<CteMap>>,
    /// How many triggers are running, each because of the one before.
    trigger_depth: Cell<i64>,
    /// Current recursion depth while evaluating domain `CHECK` constraints.
    domain_check_depth: Cell<usize>,
    functions_cache: RefCell<FunctionsCache>,
    /// What is left for the functions of the running statement.
    function_budget: RefCell<Option<Budget>>,
    /// The running statement calls a function that may write, so it needs a transaction.
    function_may_write: Cell<bool>,
    /// True unless `check_statement` proved this statement cannot change session settings.
    settings_may_change: Cell<bool>,
    /// Validate enum/composite cast values inside `eval_apart` without adding per-row catalog
    /// lookups to plain SQL queries (which already run `with_enum_order`).
    check_enum_casts: Cell<bool>,
    /// Per-session heuristic predicting whether a query mentioning a user function will call it.
    udf_inline_guess: RefCell<UdfInlineGuess>,
    has_udf_inline_hints: Cell<bool>,
    udf_guess_active: Cell<bool>,
    /// Stable per-statement `QueryId` per `(policy_query_id, table_alias)` so distinct aliases
    /// never collide in `subqueries` while repeated checks of the same alias reuse entries.
    rls_query_ids: RefCell<HashMap<(QueryId, String), QueryId>>,
    /// Where the stack was when the running statement began.
    stack_start: Cell<usize>,
    /// Another session in the same transaction, for functions that write. See `functions.rs`.
    fork: RefCell<Option<Box<Session>>>,
    /// The next fork works in UTC. See `with_functions_in_utc`.
    functions_in_utc: Cell<bool>,
    is_fork: bool,
    notices: Notices,
    /// When true, autocommit writes store their `WalSyncFuture` in `pending_wal_sync` instead of
    /// blocking synchronously on `fsync`, so async wire callers can release admission slots and
    /// leave `block_in_place` before awaiting durability.
    defer_wal_sync: bool,
    pending_wal_sync: Option<kvist_store::WalSyncFuture>,
    fast_multi_enabled: bool,
}

#[derive(Default)]
struct PendingLocks {
    guards: LockSet,
    /// Snapshot the rows were read from, and their keys.
    rows: Option<(Arc<ReadSnapshot>, BTreeSet<Vec<u8>>)>,
}

const MAX_UDF_INLINE_HINTS: usize = 16;

/// Per-session guess of which user functions were actually called by the last query that
/// mentioned them. A wrong guess only affects inline vs offload routing, never query results.
#[derive(Default)]
struct UdfInlineGuess {
    bloom: u128,
    offload: Vec<String>,
    predicted: Vec<String>,
    called: Vec<String>,
}

impl UdfInlineGuess {
    #[inline]
    fn bloom_mask(name: &str) -> u128 {
        let mut h: u64 = 0xcbf2_9ce4_8422_2325;
        for b in name.bytes() {
            h = (h ^ u64::from(b.to_ascii_lowercase())).wrapping_mul(0x0100_0000_01b3);
        }
        (1u128 << (h & 127)) | (1u128 << ((h >> 7) & 127))
    }

    #[inline]
    fn contains(&self, name: &str) -> bool {
        let mask = Self::bloom_mask(name);
        (self.bloom & mask) == mask && self.offload.iter().any(|s| s.eq_ignore_ascii_case(name))
    }

    fn finish_statement(&mut self, predicted: Vec<String>) -> bool {
        let mut rebuild = false;
        for name in predicted {
            if !self.called.iter().any(|c| c == &name)
                && let Some(pos) = self.offload.iter().position(|s| s == &name)
            {
                self.offload.remove(pos);
                rebuild = true;
            }
        }
        for name in self.called.drain(..) {
            if !self.offload.iter().any(|s| s == &name) {
                if self.offload.len() >= MAX_UDF_INLINE_HINTS {
                    self.offload.remove(0);
                    rebuild = true;
                }
                if !rebuild {
                    self.bloom |= Self::bloom_mask(&name);
                }
                self.offload.push(name);
            }
        }
        if rebuild {
            self.bloom = self.offload.iter().fold(0, |b, n| b | Self::bloom_mask(n));
        }
        !self.offload.is_empty()
    }
}

/// Bounded AST complexity checker rejecting queries whose planning or expression evaluation
/// could exceed the inline Tokio-worker budget (large join graphs, huge `IN` lists, large literal
/// payloads, or giant expression trees).
struct InlineAstBudget<'a> {
    tables_left: usize,
    nodes_left: usize,
    udf_hints: Option<(&'a UdfInlineGuess, &'a mut Vec<String>)>,
}

impl InlineAstBudget<'_> {
    const MAX_IN_LIST: usize = 64;
    const MAX_VALUES_ROWS: usize = 64;
    const MAX_LITERAL_BYTES: usize = 32 * 1024;

    fn spend_node(&mut self) -> bool {
        let Some(left) = self.nodes_left.checked_sub(1) else {
            return false;
        };
        self.nodes_left = left;
        true
    }

    fn spend_table(&mut self) -> bool {
        let Some(left) = self.tables_left.checked_sub(1) else {
            return false;
        };
        self.tables_left = left;
        true
    }

    fn check_query(&mut self, q: &Query) -> bool {
        if !self.spend_node() || q.locking.is_some() {
            return false;
        }
        for cte in &q.with {
            match &cte.body {
                CteBody::Query(cq) => {
                    if !self.check_query(cq) {
                        return false;
                    }
                }
                _ => return false,
            }
        }
        if !self.check_set_expr(&q.body) {
            return false;
        }
        for ob in &q.order_by {
            if !self.check_expr(&ob.expr) {
                return false;
            }
        }
        if let Some(e) = &q.limit
            && !self.check_expr(e)
        {
            return false;
        }
        if let Some(e) = &q.offset
            && !self.check_expr(e)
        {
            return false;
        }
        true
    }

    fn check_set_expr(&mut self, body: &SetExpr) -> bool {
        if !self.spend_node() {
            return false;
        }
        match body {
            SetExpr::Select(sel) => self.check_select(sel),
            SetExpr::Query(q) => self.check_query(q),
            SetExpr::Union { left, right, .. }
            | SetExpr::Intersect { left, right, .. }
            | SetExpr::Except { left, right, .. } => {
                self.check_set_expr(left) && self.check_set_expr(right)
            }
            SetExpr::Values(rows) => {
                rows.len() <= Self::MAX_VALUES_ROWS
                    && rows.iter().all(|r| r.iter().all(|e| self.check_expr(e)))
            }
        }
    }

    fn check_select(&mut self, sel: &SelectStmt) -> bool {
        for item in &sel.projection {
            if let SelectItem::Expr { expr, .. } = item
                && !self.check_expr(expr)
            {
                return false;
            }
        }
        for tf in &sel.from {
            if !self.check_table_factor(tf) {
                return false;
            }
        }
        for j in &sel.joins {
            if !self.check_table_factor(&j.right) {
                return false;
            }
            if let Some(on) = &j.on
                && !self.check_expr(on)
            {
                return false;
            }
        }
        if let Some(w) = &sel.where_clause
            && !self.check_expr(w)
        {
            return false;
        }
        let mut ok = true;
        sel.for_each_group_expr(&mut |e| {
            if ok && !self.check_expr(e) {
                ok = false;
            }
        });
        if !ok {
            return false;
        }
        for e in &sel.distinct_on {
            if !self.check_expr(e) {
                return false;
            }
        }
        if let Some(h) = &sel.having
            && !self.check_expr(h)
        {
            return false;
        }
        true
    }

    fn check_table_factor(&mut self, tf: &TableFactor) -> bool {
        if !self.spend_table() {
            return false;
        }
        match tf {
            TableFactor::Table { .. } => true,
            TableFactor::Subquery { query, .. } => self.check_query(query),
            TableFactor::GenerateSeries {
                start, stop, step, ..
            } => {
                self.check_expr(start)
                    && self.check_expr(stop)
                    && step.as_ref().is_none_or(|e| self.check_expr(e))
            }
            TableFactor::Unnest { exprs, .. } => exprs.iter().all(|e| self.check_expr(e)),
        }
    }

    fn check_expr(&mut self, expr: &Expr) -> bool {
        if !self.spend_node() {
            return false;
        }
        match expr {
            Expr::Function { name, .. } => {
                if let Some((guess, matched)) = &mut self.udf_hints
                    && guess.contains(name)
                    && !matched.iter().any(|s| s.eq_ignore_ascii_case(name))
                {
                    matched.push(name.to_ascii_lowercase());
                }
            }
            Expr::InList { list, .. } if list.len() > Self::MAX_IN_LIST => return false,
            Expr::Literal(Value::Text(s)) if s.len() > Self::MAX_LITERAL_BYTES => return false,
            Expr::Literal(Value::Bytea(b)) if b.len() > Self::MAX_LITERAL_BYTES => return false,
            Expr::Subquery(q) | Expr::Exists { subquery: q, .. } => return self.check_query(q),
            Expr::InSubquery { expr, subquery, .. } => {
                return self.check_expr(expr) && self.check_query(subquery);
            }
            _ => {}
        }
        let mut ok = true;
        select::for_each_child(expr, &mut |child| {
            if ok && !self.check_expr(child) {
                ok = false;
            }
        });
        ok
    }
}

/// Fast AST predicate checking that `q` contains no row locking, no write CTEs, and no call to
/// any user-defined function or side-effecting builtin (advisory locks, sequences, `set_config`,
/// `set_limit`, `pg_notify`, `pg_sleep`, `kvist_*register_*`, `txid_current`, `random`).
fn query_is_demotable_read(q: &Query) -> bool {
    if q.locking.is_some() {
        return false;
    }
    for cte in &q.with {
        match &cte.body {
            CteBody::Query(cq) if query_is_demotable_read(cq) => {}
            _ => return false,
        }
    }
    set_expr_is_demotable_read(&q.body)
        && q.order_by.iter().all(|ob| expr_is_demotable_read(&ob.expr))
        && q.limit.as_ref().is_none_or(expr_is_demotable_read)
        && q.offset.as_ref().is_none_or(expr_is_demotable_read)
}

fn set_expr_is_demotable_read(body: &SetExpr) -> bool {
    match body {
        SetExpr::Select(sel) => select_is_demotable_read(sel),
        SetExpr::Query(q) => query_is_demotable_read(q),
        SetExpr::Union { left, right, .. }
        | SetExpr::Intersect { left, right, .. }
        | SetExpr::Except { left, right, .. } => {
            set_expr_is_demotable_read(left) && set_expr_is_demotable_read(right)
        }
        SetExpr::Values(rows) => rows.iter().all(|r| r.iter().all(expr_is_demotable_read)),
    }
}

fn select_is_demotable_read(sel: &SelectStmt) -> bool {
    let proj_ok = sel.projection.iter().all(|item| match item {
        SelectItem::Expr { expr, .. } => expr_is_demotable_read(expr),
        _ => true,
    });
    if !proj_ok
        || !sel.from.iter().all(table_factor_is_demotable_read)
        || !sel.joins.iter().all(|j| {
            table_factor_is_demotable_read(&j.right)
                && j.on.as_ref().is_none_or(expr_is_demotable_read)
        })
        || !sel.where_clause.as_ref().is_none_or(expr_is_demotable_read)
        || !sel.distinct_on.iter().all(expr_is_demotable_read)
        || !sel.having.as_ref().is_none_or(expr_is_demotable_read)
    {
        return false;
    }
    let mut group_ok = true;
    sel.for_each_group_expr(&mut |e| {
        if group_ok && !expr_is_demotable_read(e) {
            group_ok = false;
        }
    });
    group_ok
}

fn table_factor_is_demotable_read(tf: &TableFactor) -> bool {
    match tf {
        TableFactor::Table { .. } => true,
        TableFactor::Subquery { query, .. } => query_is_demotable_read(query),
        TableFactor::GenerateSeries {
            start, stop, step, ..
        } => {
            expr_is_demotable_read(start)
                && expr_is_demotable_read(stop)
                && step.as_ref().is_none_or(expr_is_demotable_read)
        }
        TableFactor::Unnest { exprs, is_call, .. } => {
            // `is_call == true` denotes a catalog (user-defined) set-returning function.
            !*is_call && exprs.iter().all(expr_is_demotable_read)
        }
    }
}

fn function_is_demotable_read(name: &str) -> bool {
    let lower = name.to_ascii_lowercase();
    let bare = match lower.split_once('.') {
        Some(("pg_catalog", bare)) => bare,
        Some(_) => return false, // Schema-qualified user function.
        None => lower.as_str(),
    };
    if !crate::builtins::is_builtin(bare) {
        return false;
    }
    !(bare.contains("advisory_")
        || bare.starts_with("kvist_register_")
        || bare.starts_with("kvist_unregister_")
        || matches!(
            bare,
            "nextval"
                | "setval"
                | "set_config"
                | "set_limit"
                | "pg_notify"
                | "pg_blocking_pids"
                | "pg_control_system"
                | "pg_sleep"
                | "txid_current"
                | "pg_current_xact_id"
                | "random"
        ))
}

fn expr_is_demotable_read(expr: &Expr) -> bool {
    match expr {
        Expr::Function {
            name, function_id, ..
        } if function_id.is_some() || !function_is_demotable_read(name) => return false,
        Expr::Subquery(q) | Expr::Exists { subquery: q, .. } => {
            return query_is_demotable_read(q);
        }
        Expr::InSubquery { expr, subquery, .. } => {
            return expr_is_demotable_read(expr) && query_is_demotable_read(subquery);
        }
        _ => {}
    }
    let mut ok = true;
    select::for_each_child(expr, &mut |child| {
        if ok && !expr_is_demotable_read(child) {
            ok = false;
        }
    });
    ok
}

/// Retries of a statement that keeps losing races before it fails with SQLSTATE `40001`.
/// Every lost race means another writer committed.
const MAX_ATTEMPTS: usize = 100;
const MAX_VIEW_DEPTH: usize = 16;

fn default_setting(name: &str) -> Option<&'static str> {
    Some(match name {
        "server_version" => "17.0 (KvistDB)",
        "client_encoding" => "UTF8",
        "standard_conforming_strings" => "on",
        "timezone" => "UTC",
        "search_path" => "public",
        "default_transaction_isolation" => "read committed",
        "default_transaction_read_only" => "off",
        "default_text_search_config" => "pg_catalog.english",
        "row_security" => "on",
        "role" => "none",
        _ => return None,
    })
}

/// Settings that clients ask for, but that do nothing here unless `default_setting` has them too.
fn fixed_setting(name: &str) -> Option<&'static str> {
    Some(match name {
        "server_version_num" => "170000",
        "server_encoding" => "UTF8",
        "datestyle" => "ISO, MDY",
        "intervalstyle" => "postgres",
        "integer_datetimes" | "is_superuser" | "synchronous_commit" => "on",
        "in_hot_standby" => "off",
        "max_identifier_length" => "63",
        "max_connections" => "100",
        "extra_float_digits" => "1",
        "bytea_output" => "hex",
        "block_size" => "8192",
        "wal_level" => "replica",
        "client_min_messages" => "notice",
        "lc_collate" | "lc_ctype" | "lc_messages" | "lc_monetary" | "lc_numeric" | "lc_time" => "C",
        "statement_timeout"
        | "lock_timeout"
        | "idle_in_transaction_session_timeout"
        | "transaction_timeout" => "0",
        "work_mem" => "64MB",
        "client_connection_check_interval" => "1s",
        "application_name" => "",
        trgm::SIMILARITY_THRESHOLD => "0.3",
        trgm::WORD_THRESHOLD => "0.6",
        trgm::STRICT_WORD_THRESHOLD => "0.5",
        _ => return default_setting(name),
    })
}

fn is_capped_timeout(name: &str) -> bool {
    matches!(
        name,
        "statement_timeout"
            | "lock_timeout"
            | "idle_in_transaction_session_timeout"
            | "transaction_timeout"
    )
}

fn is_duration(name: &str) -> bool {
    is_capped_timeout(name) || name == "client_connection_check_interval"
}

fn no_savepoint(name: &str) -> SqlError {
    SqlError::Pg {
        code: "3B001",
        message: format!("savepoint \"{name}\" does not exist"),
    }
}

fn isolation_name(iso: IsolationLevel) -> &'static str {
    match iso {
        IsolationLevel::ReadCommitted => "read committed",
        IsolationLevel::RepeatableRead => "repeatable read",
        IsolationLevel::Serializable => "serializable",
    }
}

fn parse_isolation_level(s: &str) -> Option<IsolationLevel> {
    let lower = s.trim().trim_matches('\'').to_ascii_lowercase();
    if lower.contains("serializable") {
        Some(IsolationLevel::Serializable)
    } else if lower.contains("repeatable read") {
        Some(IsolationLevel::RepeatableRead)
    } else if lower.contains("read committed") || lower.contains("read uncommitted") {
        Some(IsolationLevel::ReadCommitted)
    } else {
        None
    }
}

fn read_only_error() -> SqlError {
    SqlError::Pg {
        code: "25006",
        message: "cannot execute write statement in a read-only transaction".into(),
    }
}

fn pinned_error() -> SqlError {
    SqlError::Pg {
        code: "25006",
        message:
            "cannot execute write statement while kvist.as_of_commit is pinned (read-only snapshot)"
                .into(),
    }
}

impl Drop for Session {
    fn drop(&mut self) {
        if self.is_fork {
            return;
        }
        // Nobody is told that this worked, so nobody has to know if it did not.
        let _ = self.save_unsaved_sequences(false);
        self.store.advisory_unlock_xact(self.lock_owner, &[]);
        self.store.advisory_unlock_all(self.lock_owner);
    }
}

/// Compact snapshot of transaction state captured before an inline Tokio-worker execution attempt.
/// If an inline attempt hands off to the offload pool with a mutated mark, the wire server aborts
/// the transaction and returns an error rather than re-running the statement with altered state.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct SessionInlineMark {
    tx_open: bool,
    tx_aborted: bool,
    savepoint_count: usize,
    overlay_len: usize,
    staged_len: usize,
}

/// Restores a [`Cell`] to its previous value on drop (including early `?` / `NeedsOffload`).
pub(super) struct CellGuard<'a, T: Copy> {
    cell: &'a Cell<T>,
    prev: T,
}

impl<'a, T: Copy> CellGuard<'a, T> {
    pub(super) fn set(cell: &'a Cell<T>, value: T) -> Self {
        let prev = cell.replace(value);
        Self { cell, prev }
    }
}

impl<T: Copy> Drop for CellGuard<'_, T> {
    fn drop(&mut self) {
        self.cell.set(self.prev);
    }
}

impl Session {
    pub fn new(store: KvistStore, branch: impl Into<String>) -> Self {
        Self::new_for_database(store, branch, "postgres")
    }

    /// Whether the session's current transaction/sequence state permits an inline attempt.
    /// Inside an open transaction unsaved sequences are only persisted on `COMMIT`/`ROLLBACK` or
    /// timeout rollback, so regular in-tx reads/writes keep the fast path and inline execution.
    pub fn allows_inline_now(&self) -> bool {
        !(self.tx.is_none() && self.has_unsaved_sequences())
    }

    /// Snapshot transaction state before an inline attempt so the wire layer can verify no
    /// transaction mutation leaked across an inline-to-offload handover.
    #[inline]
    pub fn inline_mark(&self) -> SessionInlineMark {
        match &self.tx {
            Some(tx) => SessionInlineMark {
                tx_open: true,
                tx_aborted: tx.aborted,
                savepoint_count: tx.savepoints.len(),
                overlay_len: tx.overlay.len(),
                staged_len: tx.staged.len(),
            },
            None => SessionInlineMark {
                tx_open: false,
                tx_aborted: false,
                savepoint_count: 0,
                overlay_len: 0,
                staged_len: 0,
            },
        }
    }

    /// Apply server-enforced branch tier & timeout limits to this session.
    pub fn with_limits(mut self, limits: SessionLimits) -> Self {
        self.limits = limits;
        self
    }

    /// Attach a shared [`GlobalMemoryBudget`] to this session for tiered/global memory tracking
    /// and non-primary OOM shedding.
    pub fn with_memory_budget(mut self, budget: Arc<GlobalMemoryBudget>) -> Self {
        self.memory_budget = Some(budget);
        self
    }

    pub fn new_for_database(
        store: KvistStore,
        branch: impl Into<String>,
        database: impl Into<String>,
    ) -> Self {
        let settings = [
            "server_version",
            "client_encoding",
            "standard_conforming_strings",
            "timezone",
            "search_path",
            "default_transaction_isolation",
            "default_transaction_read_only",
            "default_text_search_config",
        ]
        .into_iter()
        .filter_map(|n| Some((n.to_string(), default_setting(n)?.to_string())))
        .collect();
        let branch: String = branch.into();
        let database: String = database.into();
        let branch_arc: Arc<str> = Arc::from(branch.as_str());
        let database_arc: Arc<str> = Arc::from(database.as_str());
        // Read the counter first: a branch deleted in between is then noticed later.
        let checked_deletes = Cell::new(store.branch_deletes());
        // Both at once, or they could belong to two branches with the same name.
        let info = store.branch_info(&branch);
        let branch_id = info.as_ref().map(|b| b.id);
        let lock_owner = KvistStore::new_lock_owner();
        let backend_pid = KvistStore::next_backend_pid();
        let registration = branch_id.map(|bid| {
            store.register_session(bid, backend_pid, lock_owner, &database, "postgres", "")
        });
        Self {
            branch_id,
            catalog: info.map(|b| b.catalog),
            schema_cache: RefCell::default(),
            stats_cache: RefCell::default(),
            checked_deletes,
            db_prefix: db_namespace_prefix(&database),
            virtual_columns: RefCell::default(),
            directory: RefCell::default(),
            references_cache: RefCell::new(None),
            head_table_ids: RefCell::new((NO_CATALOG_VERSION, HashMap::new())),
            store,
            branch,
            branch_arc,
            database,
            database_arc,
            tx: None,
            as_of_commit: None,
            track_reads: false,
            last_commit_id: None,
            channel_actions: Vec::new(),
            last_read_set: RefCell::new(None),
            settings,
            limits: SessionLimits::unlimited(),
            memory_budget: None,
            reusable_budget: None,
            startup_settings: HashMap::new(),
            known_custom_settings: RefCell::new(HashSet::new()),
            pending_settings: RefCell::new(Vec::new()),
            pending_notifications: RefCell::new(Vec::new()),
            outer_scope: RefCell::default(),
            in_statement: false,
            statement: RefCell::default(),
            param_types: RefCell::default(),
            prepared_statements: HashMap::new(),
            statement_locks: LockSet::default(),
            earlier_locks: RefCell::default(),
            retry: Cell::new(false),
            attempt: 1,
            is_first_in_tx: false,
            view_depth: Cell::new(0),
            rls_active_tables: RefCell::default(),
            visited_views: RefCell::default(),
            as_written: Cell::new(false),
            keep_table_order: Cell::new(false),
            joins_are_known: Cell::new(false),
            enums_of_views: RefCell::default(),
            index_use: Cell::default(),
            names_exist: Cell::default(),
            subqueries: RefCell::default(),
            pending_locks: RefCell::default(),
            needs_ctid: Cell::new(false),
            transaction_id: OnceCell::new(),
            ctid_use: RefCell::default(),
            scan_mode: Cell::default(),
            makes_set: Cell::default(),
            first_rows_read: Cell::default(),
            read_all_columns: Cell::new(false),
            skip_delete_all_range: Cell::new(false),
            changed_session_locks: Cell::new(false),
            session_advisory_locks: Cell::new(0),
            #[cfg(test)]
            forget_column: None,
            #[cfg(test)]
            missed_column: RefCell::default(),
            lock_owner,
            backend_pid,
            registration,
            activity_managed_externally: false,
            used_sequences: RefCell::default(),
            inserting: Cell::default(),
            interrupt: Arc::default(),
            transitions: RefCell::default(),
            trigger_depth: Cell::new(0),
            domain_check_depth: Cell::new(0),
            functions_cache: RefCell::default(),
            function_budget: RefCell::default(),
            function_may_write: Cell::new(false),
            settings_may_change: Cell::new(true),
            check_enum_casts: Cell::new(false),
            udf_inline_guess: RefCell::default(),
            has_udf_inline_hints: Cell::new(false),
            udf_guess_active: Cell::new(false),
            rls_query_ids: RefCell::default(),
            functions_in_utc: Cell::new(false),
            stack_start: Cell::new(0),
            fork: RefCell::default(),
            is_fork: false,
            notices: Notices::default(),
            defer_wal_sync: false,
            pending_wal_sync: None,
            fast_multi_enabled: true,
        }
    }

    /// Whether `stmt` is eligible for an inline attempt on a Tokio worker before falling back to
    /// the offload pool. Only read-only queries without write CTEs, row-locking clauses, large
    /// join graphs (> 4 tables), large `IN` lists (> 64 items), or large expression trees (> 256
    /// AST nodes / > 32 KB literals) are attempted inline; every side-effect or blocking site also
    /// enforces a runtime `NeedsOffload` barrier as defense-in-depth.
    pub fn can_try_inline(&self, stmt: &Statement) -> bool {
        if self.udf_guess_active.replace(false) {
            let mut g = self.udf_inline_guess.borrow_mut();
            g.predicted.clear();
            g.called.clear();
        }
        if self.tx.is_none() && self.has_unsaved_sequences() {
            return false;
        }
        if !self.has_udf_inline_hints.get() {
            return Self::stmt_can_try_inline(stmt);
        }
        let Statement::Query(q) = stmt else {
            return false;
        };
        let mut matched = Vec::new();
        let ok = InlineAstBudget {
            tables_left: 4,
            nodes_left: 256,
            udf_hints: Some((&self.udf_inline_guess.borrow(), &mut matched)),
        }
        .check_query(q);
        if ok && !matched.is_empty() {
            self.udf_inline_guess.borrow_mut().predicted = matched;
            self.udf_guess_active.set(true);
            return false;
        }
        ok
    }

    pub(super) fn record_udf_call(&self, name: &str) {
        if !self.is_fork {
            let mut g = self.udf_inline_guess.borrow_mut();
            if !g.called.iter().any(|s| s.eq_ignore_ascii_case(name)) {
                g.called.push(name.to_ascii_lowercase());
            }
            self.udf_guess_active.set(true);
        }
    }

    /// Stateless AST eligibility check for inline worker execution (also cacheable on
    /// `PreparedStmt` at `Parse` time).
    pub fn stmt_can_try_inline(stmt: &Statement) -> bool {
        let Statement::Query(q) = stmt else {
            return false;
        };
        let mut budget = InlineAstBudget {
            tables_left: 4,
            nodes_left: 256,
            udf_hints: None,
        };
        budget.check_query(q)
    }

    /// Whether `stmt` is a pure read-only query eligible for CPU-priority demotion (`nice +15`)
    /// or the bounded `Low` offload tier. Rejects any statement with row locking, write CTEs,
    /// user-defined functions, advisory locks, sequence mutations, `set_config`, `set_limit`,
    /// `pg_notify`, `kvist_*register_*`, `pg_sleep`, or other side-effecting calls so lock
    /// holders and writers always stay at normal priority (`nice 0`).
    pub fn stmt_is_demotable_read(stmt: &Statement) -> bool {
        let Statement::Query(q) = stmt else {
            return false;
        };
        query_is_demotable_read(q)
    }

    /// Whether `stmt` is verified safe for CPU-priority demotion (`nice +15`) or the bounded
    /// `Low` offload tier after inspecting all referenced views and RLS policies. Any view or RLS
    /// policy that contains `FOR UPDATE`, write CTEs, user-defined functions, advisory locks,
    /// sequences, `set_config`, `pg_notify`, `pg_sleep`, or unknown/cyclic relations returns
    /// `Ok(false)` (if in doubt, stay on `Normal`). Propagates `NeedsOffload` on cold catalog reads.
    pub fn stmt_is_verified_demotable(&self, stmt: &Statement) -> SqlResult<bool> {
        if !Self::stmt_is_demotable_read(stmt) || self.has_staged_ddl() || self.is_as_of_pinned() {
            return Ok(false);
        }
        let Statement::Query(q) = stmt else {
            return Ok(false);
        };
        let mut active_views = HashSet::new();
        let mut clean_views = HashSet::new();
        let mut active_rls = Vec::new();
        let ok = self.query_is_verified_demotable(
            q,
            0,
            &HashSet::new(),
            &mut active_views,
            &mut clean_views,
            &mut active_rls,
        )?;
        if kvist_store::offload_triggered() {
            return Err(SqlError::needs_offload());
        }
        Ok(ok)
    }

    /// Non-blocking wrapper around [`Self::stmt_is_verified_demotable`] for one-shot simple
    /// queries: returns `false` (`OffloadPriority::Normal`) on any error or cold catalog read.
    pub fn stmt_is_verified_demotable_nonblocking(&self, stmt: &Statement) -> bool {
        let inline = kvist_store::enter_inline_guard_no_clock();
        let res = self.stmt_is_verified_demotable(stmt);
        let triggered = inline.offload_triggered();
        drop(inline);
        !triggered && matches!(res, Ok(true))
    }

    fn query_is_verified_demotable(
        &self,
        q: &Query,
        depth: usize,
        outer_ctes: &HashSet<String>,
        active_views: &mut HashSet<(String, String)>,
        clean_views: &mut HashSet<(String, String)>,
        active_rls: &mut Vec<u32>,
    ) -> SqlResult<bool> {
        if depth > MAX_VIEW_DEPTH || !query_is_demotable_read(q) {
            return Ok(false);
        }
        let mut ctes = outer_ctes.clone();
        for cte in &q.with {
            ctes.insert(cte.name.to_ascii_lowercase());
            let CteBody::Query(cq) = &cte.body else {
                return Ok(false);
            };
            if !self.query_is_verified_demotable(
                cq,
                depth,
                &ctes,
                active_views,
                clean_views,
                active_rls,
            )? {
                return Ok(false);
            }
        }
        if !self.set_expr_is_verified_demotable(
            &q.body,
            depth,
            &ctes,
            active_views,
            clean_views,
            active_rls,
        )? {
            return Ok(false);
        }
        for o in &q.order_by {
            if !self.expr_is_verified_demotable(
                &o.expr,
                depth,
                &ctes,
                active_views,
                clean_views,
                active_rls,
            )? {
                return Ok(false);
            }
        }
        for e in [&q.limit, &q.offset].into_iter().flatten() {
            if !self.expr_is_verified_demotable(
                e,
                depth,
                &ctes,
                active_views,
                clean_views,
                active_rls,
            )? {
                return Ok(false);
            }
        }
        Ok(true)
    }

    fn set_expr_is_verified_demotable(
        &self,
        body: &SetExpr,
        depth: usize,
        ctes: &HashSet<String>,
        active_views: &mut HashSet<(String, String)>,
        clean_views: &mut HashSet<(String, String)>,
        active_rls: &mut Vec<u32>,
    ) -> SqlResult<bool> {
        match body {
            SetExpr::Select(sel) => {
                for item in &sel.projection {
                    if let SelectItem::Expr { expr, .. } = item
                        && !self.expr_is_verified_demotable(
                            expr,
                            depth,
                            ctes,
                            active_views,
                            clean_views,
                            active_rls,
                        )?
                    {
                        return Ok(false);
                    }
                }
                for tf in &sel.from {
                    if !self.table_factor_is_verified_demotable(
                        tf,
                        depth,
                        ctes,
                        active_views,
                        clean_views,
                        active_rls,
                    )? {
                        return Ok(false);
                    }
                }
                for j in &sel.joins {
                    if !self.table_factor_is_verified_demotable(
                        &j.right,
                        depth,
                        ctes,
                        active_views,
                        clean_views,
                        active_rls,
                    )? {
                        return Ok(false);
                    }
                    if let Some(on) = &j.on
                        && !self.expr_is_verified_demotable(
                            on,
                            depth,
                            ctes,
                            active_views,
                            clean_views,
                            active_rls,
                        )?
                    {
                        return Ok(false);
                    }
                }
                for e in sel
                    .where_clause
                    .iter()
                    .chain(sel.distinct_on.iter())
                    .chain(sel.having.iter())
                {
                    if !self.expr_is_verified_demotable(
                        e,
                        depth,
                        ctes,
                        active_views,
                        clean_views,
                        active_rls,
                    )? {
                        return Ok(false);
                    }
                }
                let mut group_res: SqlResult<bool> = Ok(true);
                sel.for_each_group_expr(&mut |e| {
                    if matches!(group_res, Ok(true)) {
                        group_res = self.expr_is_verified_demotable(
                            e,
                            depth,
                            ctes,
                            active_views,
                            clean_views,
                            active_rls,
                        );
                    }
                });
                group_res
            }
            SetExpr::Query(q) => self.query_is_verified_demotable(
                q,
                depth,
                ctes,
                active_views,
                clean_views,
                active_rls,
            ),
            SetExpr::Union { left, right, .. }
            | SetExpr::Intersect { left, right, .. }
            | SetExpr::Except { left, right, .. } => Ok(self.set_expr_is_verified_demotable(
                left,
                depth,
                ctes,
                active_views,
                clean_views,
                active_rls,
            )? && self
                .set_expr_is_verified_demotable(
                    right,
                    depth,
                    ctes,
                    active_views,
                    clean_views,
                    active_rls,
                )?),
            SetExpr::Values(rows) => {
                for row in rows {
                    for e in row {
                        if !self.expr_is_verified_demotable(
                            e,
                            depth,
                            ctes,
                            active_views,
                            clean_views,
                            active_rls,
                        )? {
                            return Ok(false);
                        }
                    }
                }
                Ok(true)
            }
        }
    }

    fn table_factor_is_verified_demotable(
        &self,
        tf: &TableFactor,
        depth: usize,
        ctes: &HashSet<String>,
        active_views: &mut HashSet<(String, String)>,
        clean_views: &mut HashSet<(String, String)>,
        active_rls: &mut Vec<u32>,
    ) -> SqlResult<bool> {
        match tf {
            TableFactor::Table {
                schema,
                name,
                as_of,
                ..
            } => {
                if as_of.is_some() {
                    return Ok(false);
                }
                // Check views even when a CTE has the same name (a CTE body can read a shadowed
                // view); if a matching view exists, verify its full definition.
                if let Some(view) = self.find_view(schema.as_deref(), name)? {
                    let key = (
                        view.schema.to_ascii_lowercase(),
                        view.name.to_ascii_lowercase(),
                    );
                    if clean_views.contains(&key) {
                        return Ok(true);
                    }
                    if depth >= MAX_VIEW_DEPTH || !active_views.insert(key.clone()) {
                        return Ok(false);
                    }
                    let ok = self.query_is_verified_demotable(
                        &view.query,
                        depth + 1,
                        &HashSet::new(),
                        active_views,
                        clean_views,
                        active_rls,
                    )?;
                    active_views.remove(&key);
                    if ok {
                        clean_views.insert(key);
                    }
                    return Ok(ok);
                }
                if schema.is_none() && ctes.contains(&name.to_ascii_lowercase()) {
                    return Ok(true);
                }
                if let Some(tbl) = self.resolve_table_cached(schema.as_deref(), name)? {
                    if !tbl.row_security_enabled {
                        return Ok(true);
                    }
                    if active_rls.contains(&tbl.id) {
                        return Ok(false);
                    }
                    active_rls.push(tbl.id);
                    let mut ok = true;
                    for policy in &tbl.policies {
                        for expr in [&policy.using_expr, &policy.with_check_expr]
                            .into_iter()
                            .flatten()
                        {
                            if !expr_is_demotable_read(expr)
                                || !self.expr_is_verified_demotable(
                                    expr,
                                    depth + 1,
                                    &HashSet::new(),
                                    active_views,
                                    clean_views,
                                    active_rls,
                                )?
                            {
                                ok = false;
                                break;
                            }
                        }
                        if !ok {
                            break;
                        }
                    }
                    active_rls.pop();
                    return Ok(ok);
                }
                if catalog_tables::is_system_name(schema.as_deref(), name) {
                    return Ok(true);
                }
                // Unknown relation (or sequence): if in doubt, stay on Normal.
                Ok(false)
            }
            TableFactor::Subquery { query, .. } => self.query_is_verified_demotable(
                query,
                depth,
                ctes,
                active_views,
                clean_views,
                active_rls,
            ),
            TableFactor::GenerateSeries {
                start, stop, step, ..
            } => {
                for e in [Some(start), Some(stop), step.as_ref()]
                    .into_iter()
                    .flatten()
                {
                    if !self.expr_is_verified_demotable(
                        e,
                        depth,
                        ctes,
                        active_views,
                        clean_views,
                        active_rls,
                    )? {
                        return Ok(false);
                    }
                }
                Ok(true)
            }
            TableFactor::Unnest { exprs, is_call, .. } => {
                if *is_call {
                    return Ok(false);
                }
                for e in exprs {
                    if !self.expr_is_verified_demotable(
                        e,
                        depth,
                        ctes,
                        active_views,
                        clean_views,
                        active_rls,
                    )? {
                        return Ok(false);
                    }
                }
                Ok(true)
            }
        }
    }

    fn expr_is_verified_demotable(
        &self,
        expr: &Expr,
        depth: usize,
        ctes: &HashSet<String>,
        active_views: &mut HashSet<(String, String)>,
        clean_views: &mut HashSet<(String, String)>,
        active_rls: &mut Vec<u32>,
    ) -> SqlResult<bool> {
        match expr {
            Expr::Function {
                name, function_id, ..
            } if function_id.is_some() || !function_is_demotable_read(name) => return Ok(false),
            Expr::Subquery(q) | Expr::Exists { subquery: q, .. } => {
                return self.query_is_verified_demotable(
                    q,
                    depth,
                    ctes,
                    active_views,
                    clean_views,
                    active_rls,
                );
            }
            Expr::InSubquery { expr, subquery, .. } => {
                return Ok(self.expr_is_verified_demotable(
                    expr,
                    depth,
                    ctes,
                    active_views,
                    clean_views,
                    active_rls,
                )? && self.query_is_verified_demotable(
                    subquery,
                    depth,
                    ctes,
                    active_views,
                    clean_views,
                    active_rls,
                )?);
            }
            Expr::Cast {
                type_name: Some(name),
                ..
            } => {
                // A cast to a domain with a CHECK constraint can run arbitrary functions or locks
                // inside `check_domain_value`; refuse demotion when any domain in its chain has
                // CHECK constraints.
                if let Some(domain) = self.find_domain_in_search_path(name)? {
                    for d in self.domain_chain(&domain)? {
                        if !d.constraints.is_empty() {
                            return Ok(false);
                        }
                    }
                }
            }
            _ => {}
        }
        let mut res: SqlResult<bool> = Ok(true);
        select::for_each_child(expr, &mut |child| {
            if matches!(res, Ok(true)) {
                res = self.expr_is_verified_demotable(
                    child,
                    depth,
                    ctes,
                    active_views,
                    clean_views,
                    active_rls,
                );
            }
        });
        res
    }

    /// Defer autocommit WAL `fsync` into [`Self::take_pending_wal_sync`] instead of blocking.
    /// Callers that enable this must drain and await the returned future before reporting success.
    pub fn set_defer_wal_sync(&mut self, defer: bool) {
        self.defer_wal_sync = defer;
    }

    /// Take any deferred autocommit WAL durability future produced while `defer_wal_sync` was set.
    pub fn take_pending_wal_sync(&mut self) -> Option<kvist_store::WalSyncFuture> {
        self.pending_wal_sync.take()
    }

    pub(super) fn wait_or_defer_wal_sync(
        &mut self,
        synced: kvist_store::WalSyncFuture,
    ) -> SqlResult<()> {
        if self.defer_wal_sync {
            if let Some(prev) = self.pending_wal_sync.replace(synced) {
                prev.wait()?;
            }
            Ok(())
        } else {
            Ok(synced.wait()?)
        }
    }

    pub fn database(&self) -> &str {
        &self.database
    }

    pub fn is_default_database(&self) -> bool {
        self.db_prefix.is_empty()
    }

    pub fn fast_multi_enabled(&self) -> bool {
        self.fast_multi_enabled
    }

    pub fn set_fast_multi_enabled(&mut self, enabled: bool) {
        self.fast_multi_enabled = enabled;
    }

    pub fn branch_id(&self) -> Option<u64> {
        self.branch_id
    }

    /// Current version of the schemas on the session's branch. Other branches never change it.
    fn catalog_version(&self) -> u64 {
        match &self.catalog {
            Some(v) => v.get(),
            // The branch did not exist when the session was made.
            None => (self.store.branch_info(&self.branch)).map_or(0, |b| b.catalog.get()),
        }
    }

    /// Catalog version currently visible to this statement (tx snapshot, open statement snapshot,
    /// pinned statement catalog version, or latest branch catalog version).
    pub(super) fn statement_catalog_version(&self) -> u64 {
        match &self.tx {
            Some(tx) => tx.cat_ver,
            None => {
                let st = self.statement.borrow();
                st.snapshot
                    .as_ref()
                    .map(|(_, v)| *v)
                    .or(st.cat_ver)
                    .unwrap_or_else(|| self.catalog_version())
            }
        }
    }

    /// False once the session's branch was deleted, even if a new one has the same name.
    ///
    /// Ids are never reused, so everything the session read before a `true` came from its own
    /// branch.
    pub fn is_branch_current(&self) -> bool {
        let deletes = self.store.branch_deletes();
        if self.branch_id.is_none() || deletes == self.checked_deletes.get() {
            return true;
        }
        let current = self.store.branch_id(&self.branch) == self.branch_id;
        if current {
            self.checked_deletes.set(deletes);
        }
        current
    }

    /// Fails if `res` may have come from another branch than the session's. An error may, too: rows
    /// of a new branch with the same name need not fit the schemas that the session knows.
    fn on_own_branch<T>(&self, res: SqlResult<T>) -> SqlResult<T> {
        if self.is_branch_current() {
            res
        } else {
            Err(StoreError::BranchNotFound(self.branch.clone()).into())
        }
    }

    pub fn is_as_of_pinned(&self) -> bool {
        self.effective_as_of_commit().is_some()
    }

    pub fn is_tracking_reads(&self) -> bool {
        self.tx
            .as_ref()
            .map_or(self.track_reads, |tx| tx.track_reads)
    }

    /// Run a plan that may give up, for another one to take over. What it has read is then
    /// forgotten: it had no influence on the result.
    fn try_plan<T>(&self, plan: impl FnOnce() -> SqlResult<Option<T>>) -> SqlResult<Option<T>> {
        let tx = self.tx.as_ref();
        let in_tx = tx.map(|tx| (tx.read_keys.take(), tx.read_ranges.take()));
        let own = (self.last_read_set.borrow().as_ref())
            .map(|rs| ReadSet::new(rs.branch.clone(), rs.commit_id));
        let own = self.last_read_set.replace(own);
        let res = plan();
        let gave_up = matches!(res, Ok(None));
        if let (Some(tx), Some((keys, ranges))) = (tx, in_tx) {
            let (new_keys, new_ranges) =
                (tx.read_keys.replace(keys), tx.read_ranges.replace(ranges));
            if !gave_up {
                tx.read_keys.borrow_mut().extend(new_keys);
                tx.read_ranges.borrow_mut().extend(new_ranges);
            }
        }
        let new = self.last_read_set.replace(own).filter(|_| !gave_up);
        if let (Some(rs), Some(new)) = (self.last_read_set.borrow_mut().as_mut(), new) {
            rs.keys.extend(new.keys);
            rs.ranges.extend(new.ranges);
        }
        res
    }

    pub fn effective_as_of_commit(&self) -> Option<CommitId> {
        if let Some(tx) = &self.tx {
            match tx.as_of_commit {
                Some(override_pin) => override_pin,
                None => self.as_of_commit,
            }
        } else {
            self.as_of_commit
        }
    }

    pub fn active_commit_id(&self) -> SqlResult<CommitId> {
        if let Some(tx) = &self.tx {
            Ok(tx.snapshot.commit_id())
        } else {
            Ok(self.statement_snapshot()?.0.commit_id())
        }
    }

    fn effective_pinned_now_us(&self) -> Option<i64> {
        let cid = self.effective_as_of_commit()?;
        let ts_ms = self.store.commit_timestamp_ms(cid)?;
        Some((ts_ms as i64).saturating_mul(1_000))
    }

    /// What `now()` returns. Time stands still for a transaction, at the commit when time-traveling.
    pub fn now_us(&self) -> i64 {
        (self.effective_pinned_now_us())
            .or(self.tx.as_ref().map(|tx| tx.started_us))
            .unwrap_or_else(|| chrono::Utc::now().timestamp_micros())
    }

    /// The snapshot (and its catalog version) reads see, honouring a pinned commit.
    fn open_read_snapshot(&self) -> SqlResult<(Arc<ReadSnapshot>, u64)> {
        if let Some(cid) = self.effective_as_of_commit() {
            // Pinned sessions never use the schema cache and cannot write.
            return Ok((Arc::new(self.store.read_commit(cid)?), NO_CATALOG_VERSION));
        }
        let (snap, ver) = self.store.read_branch_versioned(&self.branch)?;
        Ok((Arc::new(snap), ver))
    }

    /// Make reads see `target`, or the newest commit again for `None`.
    fn pin_commit(&mut self, target: Option<CommitId>, is_local: bool) -> SqlResult<()> {
        self.ensure_tx_can_move("kvist.as_of_commit")?;
        interrupt::before_side_effect("pin_commit")?;
        if !is_local {
            self.as_of_commit = target;
        }
        if let Some(tx) = self.tx.as_mut() {
            tx.as_of_commit = Some(target);
        }
        let (snap, ver) = self.open_read_snapshot()?;
        if let Some(tx) = self.tx.as_mut() {
            tx.restore_snapshot_state(TxSnapshotState {
                snapshot: snap,
                cat_ver: ver,
                concurrent_survivors: BTreeSet::new(),
            });
        }
        Ok(())
    }

    /// The pinned commit of a transaction is fixed once it has written something, or once it
    /// holds reads that `COMMIT` must validate against its snapshot.
    fn ensure_tx_can_move(&self, setting: &str) -> SqlResult<()> {
        if let Some(tx) = &self.tx
            && (!tx.overlay.is_empty()
                || !tx.held_locks.is_empty()
                || (tx.isolation == IsolationLevel::Serializable
                    && !(tx.read_keys.borrow().is_empty() && tx.read_ranges.borrow().is_empty())))
        {
            return Err(SqlError::Pg {
                code: "25001",
                message: format!(
                    "cannot change {setting} after writes or serializable reads in a transaction"
                ),
            });
        }
        Ok(())
    }

    fn record_tracked_key(&self, key: Vec<u8>) {
        if let Some(tx) = &self.tx {
            if tx.track_reads {
                tx.read_keys.borrow_mut().insert(key);
            }
        } else if self.track_reads
            && let Some(rs) = self.last_read_set.borrow_mut().as_mut()
        {
            rs.record_key(key);
        }
    }

    fn record_full_table_scan(&self, table_name: &str) {
        if let Some(tx) = &self.tx {
            if tx.track_reads {
                let mut fts = tx.full_table_scans.borrow_mut();
                if !fts.iter().any(|t| t == table_name) {
                    fts.push(table_name.to_string());
                }
            }
        } else if self.track_reads
            && let Some(rs) = self.last_read_set.borrow_mut().as_mut()
        {
            rs.record_full_table_scan(table_name);
        }
    }

    fn snapshot_current_read_set(&self) -> SqlResult<ReadSet> {
        if let Some(tx) = &self.tx {
            let mut rs = ReadSet::new(self.branch.clone(), tx.snapshot.commit_id());
            for k in tx.read_keys.borrow().iter() {
                rs.record_key(k.clone());
            }
            for (s, e) in tx.read_ranges.borrow().iter() {
                rs.record_range(s.clone(), e.clone());
            }
            for t in tx.full_table_scans.borrow().iter() {
                rs.record_full_table_scan(t.clone());
            }
            return Ok(rs);
        }
        if let Some(rs) = self.last_read_set.borrow().clone() {
            return Ok(rs);
        }
        let cid = self.active_commit_id()?;
        Ok(ReadSet::new(self.branch.clone(), cid))
    }

    /// The raw value of a setting.
    pub fn setting(&self, name: &str) -> Option<&str> {
        self.settings.get(name).map(String::as_str)
    }

    pub fn search_path(&self) -> Vec<String> {
        let raw = self
            .settings
            .get("search_path")
            .map(|s| s.as_str())
            .unwrap_or("public");
        let mut out = Vec::new();
        for part in raw.split(',') {
            let p = part
                .trim()
                .trim_matches('"')
                .trim_matches('\'')
                .trim()
                .to_ascii_lowercase();
            if p.is_empty() || p == "$user" {
                continue;
            }
            if !out.contains(&p) {
                out.push(p);
            }
        }
        if out.is_empty() {
            out.push("public".into());
        }
        out
    }

    /// The first schema of the search path that exists.
    fn default_create_schema(&self) -> String {
        let usable = |sp: &String| {
            sp != "pg_catalog"
                && sp != "information_schema"
                && self
                    .with_view(|v| Ok(load_schema(v, sp)?.is_some()))
                    .unwrap_or(false)
        };
        (self.search_path().into_iter().find(usable)).unwrap_or_else(|| "public".into())
    }

    /// The complete key of a key inside this session's database.
    fn scope_physical_key(&self, key: &[u8]) -> Vec<u8> {
        [&self.db_prefix, key].concat()
    }

    pub fn load_table_cached(&self, name: &str) -> SqlResult<Option<Arc<TableSchema>>> {
        self.resolve_table_cached(None, name)
    }

    pub fn list_tables_in_view(&self) -> SqlResult<Vec<TableSchema>> {
        self.with_view(|v| list_tables(v))
    }

    /// Look a table up in `schema`, or else in the search path.
    pub fn resolve_table_cached(
        &self,
        schema: Option<&str>,
        name: &str,
    ) -> SqlResult<Option<Arc<TableSchema>>> {
        let found = self.lookup_table_cached(schema, name)?;
        // Record table catalog dependency whenever reactive read tracking is active so DDL invalidates!
        if self.is_tracking_reads() {
            let path = match schema {
                Some(s) => vec![s.to_string()],
                None => self.search_path(),
            };
            for s in path {
                let key = table_catalog_key_in_schema(&s, name);
                self.record_tracked_key(self.scope_physical_key(&key));
                if (found.as_ref()).is_some_and(|t| t.schema.eq_ignore_ascii_case(&s)) {
                    break;
                }
            }
        }
        Ok(found)
    }

    /// Look up `tbl` on current branch HEAD (plus uncommitted DDL in the active transaction)
    /// to enforce today's RLS flags and policies during time-travel reads.
    ///
    /// Matches by `(schema, name)` first; if missing or the table id changed (renamed, moved
    /// schema, or dropped and recreated), searches by `tbl.id` first so `RENAME`/`SET SCHEMA`
    /// cannot bypass RLS, falling back to the same-name match if dropped and recreated.
    fn find_head_table_for_rls(
        &self,
        head_view: &dyn KvView,
        head_ver: u64,
        tbl: &TableSchema,
    ) -> SqlResult<Option<TableSchema>> {
        let fork = self.fork.borrow();
        let overlay = fork
            .as_deref()
            .and_then(|f| f.tx.as_ref())
            .or(self.tx.as_ref())
            .map(|tx| &tx.overlay);
        let name_key =
            self.scope_physical_key(&table_catalog_key_in_schema(&tbl.schema, &tbl.name));
        let by_name = match overlay.map(|ov| ov.lookup(&name_key)) {
            Some(OverlayLookup::Put(raw)) => Some(crate::catalog::read_table(raw)?),
            Some(OverlayLookup::Deleted) => None,
            Some(OverlayLookup::Unchanged) | None => {
                load_table_in_schema(head_view, &tbl.schema, &tbl.name)?
            }
        };
        if by_name.as_ref().is_some_and(|h| h.id == tbl.id) {
            return Ok(by_name);
        }
        if let Some(ov) = overlay
            && !ov.is_empty()
        {
            let start = self.scope_physical_key(PREFIX_CAT_TABLE);
            let end = next_prefix(&start);
            for (_, raw) in ov.pending_puts_in(&start, end.as_deref()) {
                let head = crate::catalog::read_table(raw)?;
                if head.id == tbl.id {
                    return Ok(Some(head));
                }
            }
        }
        let target = {
            let cached = {
                let ids = self.head_table_ids.borrow();
                (ids.0 == head_ver).then(|| ids.1.get(&tbl.id).cloned())
            };
            match cached {
                Some(entry) => entry,
                None => {
                    #[derive(serde::Deserialize)]
                    struct TableIdName {
                        id: u32,
                        #[serde(default)]
                        schema: String,
                        name: String,
                    }
                    let mut map = HashMap::new();
                    for (_, raw) in head_view.kv_scan_prefix(PREFIX_CAT_TABLE)? {
                        let meta: TableIdName = from_json(&raw)?;
                        let schema = if meta.schema.is_empty() {
                            "public".to_string()
                        } else {
                            meta.schema
                        };
                        map.insert(meta.id, (schema, meta.name));
                    }
                    let found = map.get(&tbl.id).cloned();
                    if head_ver != NO_CATALOG_VERSION && !kvist_store::offload_triggered() {
                        *self.head_table_ids.borrow_mut() = (head_ver, map);
                    }
                    found
                }
            }
        };
        if let Some((schema, name)) = target {
            let key = self.scope_physical_key(&table_catalog_key_in_schema(&schema, &name));
            let overwritten =
                overlay.is_some_and(|ov| !matches!(ov.lookup(&key), OverlayLookup::Unchanged));
            if !overwritten && let Some(head) = load_table_in_schema(head_view, &schema, &name)? {
                return Ok(Some(head));
            }
        }
        Ok(by_name)
    }

    /// Apply current branch HEAD's RLS flags and policies to a historical table schema so
    /// time-travel reads (`kvist.as_of_commit` or inline `AS OF`) cannot bypass RLS enabled,
    /// forced, or tightened after the historical snapshot.
    pub(super) fn with_head_rls(&self, tbl: Arc<TableSchema>) -> SqlResult<Arc<TableSchema>> {
        let use_cache = self.in_statement && !self.has_staged_ddl() && self.fork.borrow().is_none();
        let cache_key = use_cache.then(|| (tbl.id, tbl.schema.clone(), tbl.name.clone()));
        let head_tbl = if let Some(key) = &cache_key
            && let Some(cached) = self
                .statement
                .borrow()
                .head_rls_cache
                .as_deref()
                .and_then(|m| m.get(key))
        {
            cached.clone()
        } else {
            let (head_snap, head_ver) = self.store.read_branch_versioned(&self.branch)?;
            let head_view = DbScopedView {
                inner: &head_snap,
                prefix: &self.db_prefix,
            };
            let found = self.find_head_table_for_rls(&head_view, head_ver, &tbl)?;
            if let Some(key) = cache_key
                && !kvist_store::offload_triggered()
            {
                self.statement
                    .borrow_mut()
                    .head_rls_cache
                    .get_or_insert_with(Default::default)
                    .insert(key, found.clone());
            }
            found
        };
        if let Some(mut head_tbl) = head_tbl
            && head_tbl.row_security_enabled
        {
            if !head_tbl.name.eq_ignore_ascii_case(&tbl.name)
                || !head_tbl.schema.eq_ignore_ascii_case(&tbl.schema)
            {
                let mut policies = std::mem::take(&mut head_tbl.policies);
                for p in &mut policies {
                    if let Some(u) = &p.using_expr {
                        p.using_expr =
                            Some(rls::qualify_policy_expr(self, u, &head_tbl, &tbl.name));
                    }
                    if let Some(wc) = &p.with_check_expr {
                        p.with_check_expr =
                            Some(rls::qualify_policy_expr(self, wc, &head_tbl, &tbl.name));
                    }
                }
                head_tbl.policies = policies;
            }
            let mut merged = (*tbl).clone();
            merged.row_security_enabled = head_tbl.row_security_enabled;
            merged.row_security_forced = head_tbl.row_security_forced;
            merged.policies = head_tbl.policies;
            return Ok(Arc::new(merged));
        }
        Ok(tbl)
    }

    /// Does a catalog version describe the schemas that the session sees? If not, they must not be
    /// cached: they are historical, or this transaction has changed them.
    fn has_catalog_version(&self) -> bool {
        let historical = (self.tx.as_ref()).is_some_and(|tx| tx.cat_ver == NO_CATALOG_VERSION);
        !historical && !self.is_historical_read() && !self.has_staged_ddl()
    }

    /// Return the committed [`crate::catalog_index::CatalogIndex`] plus any uncommitted transaction
    /// overlay delta for `self`'s current database, or `None` when the full scan must run
    /// (historical `AS OF`, read-tracked live query, `NO_CATALOG_VERSION`, catalog `DeleteRange`
    /// in the transaction overlay, or test oracle switch).
    pub(super) fn catalog_index_read(
        &self,
        record_seqs: bool,
    ) -> SqlResult<
        Option<(
            Arc<crate::catalog_index::CatalogIndex>,
            crate::catalog_index::CatalogDelta,
        )>,
    > {
        #[cfg(test)]
        if crate::catalog_index::FORCE_FULL_CATALOG_SCAN.get() {
            return Ok(None);
        }
        if self.is_historical_read() || self.is_tracking_reads() {
            return Ok(None);
        }
        let tbl_start = self.scope_physical_key(PREFIX_CAT_TABLE);
        let tbl_end = next_prefix(&tbl_start);
        let seq_start = self.scope_physical_key(PREFIX_CAT_SEQUENCE);
        let seq_end = next_prefix(&seq_start);

        let (snap, cat_ver, delta) = match &self.tx {
            Some(tx) => {
                if tx.cat_ver == NO_CATALOG_VERSION {
                    return Ok(None);
                }
                let before = self.overlay_before();
                let overlay = before.as_deref().unwrap_or(&tx.overlay);
                if overlay.deleted_ranges_overlap(Some(&tbl_start), tbl_end.as_deref())
                    || overlay.deleted_ranges_overlap(Some(&seq_start), seq_end.as_deref())
                {
                    return Ok(None);
                }
                let mut delta = crate::catalog_index::CatalogDelta::default();
                let plen = self.db_prefix.len();
                for (k, v) in overlay.pending_range(Some(&tbl_start), tbl_end.as_deref()) {
                    let unscoped = k[plen..].to_vec();
                    let entry = match v {
                        Some(raw) => match crate::catalog_index::TableEntry::from_raw(raw) {
                            Ok(entry) => Some(entry),
                            Err(_) => return Ok(None),
                        },
                        None => None,
                    };
                    delta.tables.insert(unscoped, entry);
                }
                for (k, v) in overlay.pending_range(Some(&seq_start), seq_end.as_deref()) {
                    let unscoped = k[plen..].to_vec();
                    let owner = match v {
                        Some(raw) => match crate::catalog_index::seq_owner_from_raw(raw) {
                            Ok(owner) => Some(owner),
                            Err(_) => return Ok(None),
                        },
                        None => None,
                    };
                    delta.seqs.insert(unscoped, owner);
                }
                // Preserve exact SSI / repeatable-read range tracking that `kv_scan_prefix` records.
                tx.record_range(Some(&tbl_start), tbl_end.as_deref());
                if record_seqs {
                    tx.record_range(Some(&seq_start), seq_end.as_deref());
                }
                (Arc::clone(&tx.snapshot), tx.cat_ver, delta)
            }
            None => {
                let (snap, cat_ver) = self.statement_snapshot()?;
                if cat_ver == NO_CATALOG_VERSION {
                    return Ok(None);
                }
                (snap, cat_ver, crate::catalog_index::CatalogDelta::default())
            }
        };

        let store_id = self.store.store_id();
        let commit_id = snap.commit_id();
        let base_view = BaseView {
            source: BaseSource::Snapshot(snap),
            prefix: &self.db_prefix,
        };
        let Some(idx) = crate::catalog_index::get_or_load(
            cat_ver,
            store_id,
            commit_id,
            &self.db_prefix,
            || crate::catalog_index::CatalogIndex::load(&base_view),
        )?
        else {
            return Ok(None);
        };
        Ok(Some((idx, delta)))
    }

    /// O(1) version of [`crate::catalog::relation_kind`] backed by [`crate::catalog_index`].
    pub(super) fn relation_kind_indexed(
        &self,
        schema: &str,
        name: &str,
    ) -> SqlResult<Option<&'static str>> {
        if let Some(found) = self.with_view(|view| {
            if let Some(raw) = view.kv_get(&table_catalog_key_in_schema(schema, name))? {
                if let Ok(entry) = crate::catalog_index::TableEntry::from_raw(&raw) {
                    return Ok(Some(if entry.is_matview {
                        "materialized view"
                    } else {
                        "table"
                    }));
                }
                return relation_kind(view, schema, name);
            }
            for (kind, key) in [
                ("view", view_catalog_key_in_schema(schema, name)),
                ("sequence", sequence_catalog_key(schema, name)),
            ] {
                if view.kv_get(&key)?.is_some() {
                    return Ok(Some(kind));
                }
            }
            Ok(None)
        })? {
            return Ok(Some(found));
        }
        let Some((idx, delta)) = self.catalog_index_read(false)? else {
            return self.with_view(|v| relation_kind(v, schema, name));
        };
        if name.to_ascii_lowercase().ends_with("_seq")
            && idx.has_implicit_seq_in_schema(&delta, schema, name)
        {
            return Ok(Some("sequence"));
        }
        if idx.has_index_in_schema(&delta, schema, name) {
            return Ok(Some("index"));
        }
        self.with_view(|view| {
            let is_type = view.kv_get(&composite_catalog_key(schema, name))?.is_some();
            Ok(is_type.then_some("type"))
        })
    }

    /// O(1) version of [`crate::catalog::tables_with_index`] backed by [`crate::catalog_index`].
    pub(super) fn tables_with_index_indexed(&self, name: &str) -> SqlResult<Vec<TableSchema>> {
        let Some((idx, delta)) = self.catalog_index_read(false)? else {
            return self.with_view(|v| tables_with_index(v, name));
        };
        let keys = idx.table_keys_with_index(&delta, name);
        self.load_tables_by_keys(&keys)
    }

    /// O(1) version of [`crate::entry_search::sequences_owned_by`] backed by [`crate::catalog_index`].
    pub(super) fn sequences_owned_by_indexed(
        &self,
        owner_ids: &HashSet<u32>,
    ) -> SqlResult<Vec<SequenceSchema>> {
        let Some((idx, delta)) = self.catalog_index_read(true)? else {
            return self.with_view(|v| crate::entry_search::sequences_owned_by(v, owner_ids));
        };
        let seq_keys = idx.seq_keys_owned_by(&delta, owner_ids);
        let tbl_keys = idx.implicit_seq_table_keys_for_owners(&delta, owner_ids);
        let mut found = Vec::with_capacity(seq_keys.len() + tbl_keys.len());
        self.with_view(|v| {
            for k in &seq_keys {
                if let Some(raw) = v.kv_get(k)? {
                    let s: SequenceSchema = from_json(&raw)?;
                    if s.owner.as_ref().is_some_and(|(t, _)| owner_ids.contains(t)) {
                        found.push(s);
                    }
                }
            }
            for k in &tbl_keys {
                if let Some(raw) = v.kv_get(k)? {
                    let t = read_table(&raw)?;
                    if owner_ids.contains(&t.id) {
                        found.extend(implicit_sequences(&t));
                    }
                }
            }
            Ok(())
        })?;
        found.sort_by(|a, b| (&a.schema, &a.name).cmp(&(&b.schema, &b.name)));
        Ok(found)
    }

    /// O(1) candidate lookup for tables that may depend on `dropped` tables (via FKs) or on
    /// `sequences` (via column defaults), sorted by table id.
    pub(super) fn tables_dependent_on_drop_indexed(
        &self,
        dropped: &[TableSchema],
        sequences: &[SequenceSchema],
        ids: &HashSet<u32>,
    ) -> SqlResult<Vec<TableSchema>> {
        let Some((idx, delta)) = self.catalog_index_read(false)? else {
            let parents =
                crate::entry_search::Names::of_parents(dropped.iter().map(|t| t.name.as_str()))?;
            let defaults = crate::entry_search::Names::of_sequences(sequences)?;
            let mut others = self.with_view(|v| {
                crate::entry_search::tables_where(v, |raw| {
                    parents.are_in(raw) || defaults.are_in(raw)
                })
            })?;
            others.retain(|t| !ids.contains(&t.id));
            return Ok(others);
        };
        let dropped_names: HashSet<(String, String)> = dropped
            .iter()
            .map(|t| (t.schema.to_ascii_lowercase(), t.name.to_ascii_lowercase()))
            .collect();
        let dropped_seq_names: HashSet<String> = sequences
            .iter()
            .map(SequenceSchema::qualified_name)
            .collect();
        let keys =
            idx.table_keys_dependent_on_drop(&delta, &dropped_names, &dropped_seq_names, ids);
        self.load_tables_by_keys(&keys)
    }

    /// O(1) lookup of all materialized views in catalog-key order.
    pub(super) fn matviews_indexed(&self) -> SqlResult<Vec<TableSchema>> {
        let Some((idx, delta)) = self.catalog_index_read(false)? else {
            return self
                .with_view(|v| crate::entry_search::tables_where(v, view_deps::is_matview_raw));
        };
        let keys = idx.matview_keys(&delta);
        self.load_tables_by_keys(&keys)
    }

    /// O(1) version of [`crate::entry_search::tables_referencing`] backed by
    /// [`crate::catalog_index`].
    pub(super) fn tables_referencing_indexed(
        &self,
        parent: &TableSchema,
    ) -> SqlResult<Vec<TableSchema>> {
        let Some((idx, delta)) = self.catalog_index_read(false)? else {
            return self.with_view(|v| crate::entry_search::tables_referencing(v, parent));
        };
        let keys = idx.fk_child_table_keys(&delta, &parent.schema, &parent.name);
        let mut found = self.load_tables_by_keys(&keys)?;
        found.retain(|t| t.foreign_keys.iter().any(|fk| fk.references(parent)));
        Ok(found)
    }

    fn load_tables_by_keys(&self, keys: &[Vec<u8>]) -> SqlResult<Vec<TableSchema>> {
        if keys.is_empty() {
            return Ok(Vec::new());
        }
        let mut sorted: Vec<&[u8]> = keys.iter().map(Vec::as_slice).collect();
        sorted.sort_unstable();
        sorted.dedup();
        let mut out = Vec::with_capacity(sorted.len());
        self.with_view(|v| {
            for k in sorted {
                if let Some(raw) = v.kv_get(k)? {
                    out.push(read_table(&raw)?);
                }
            }
            Ok(())
        })?;
        Ok(out)
    }

    fn lookup_table_cached(
        &self,
        schema: Option<&str>,
        name: &str,
    ) -> SqlResult<Option<Arc<TableSchema>>> {
        let load = |v: &dyn KvView| {
            let path = if schema.is_none() {
                self.search_path()
            } else {
                Vec::new()
            };
            Ok(resolve_table_in_search_path(v, schema, name, &path)?.map(Arc::new))
        };
        if !self.has_catalog_version() {
            let found = self.with_view(load)?;
            return match found {
                Some(tbl) if self.is_historical_read() => Ok(Some(self.with_head_rls(tbl)?)),
                other => Ok(other),
            };
        }
        let key = table_cache_key(schema, name);
        kvist_store::maybe_inject_inline_offload()?;
        if let Some(found) = self.cached_table(&key) {
            return Ok(Some(found));
        }
        // Miss: load from the snapshot and cache under the version that snapshot belongs to.
        let ver = self.read_catalog_version()?;
        // `None` if the name stands for a view, so the cache never has a table that is hidden by one.
        let Some(schema) = load(&self.base_view()?)? else {
            return Ok(None);
        };
        if !kvist_store::offload_triggered() {
            let mut cache = self.schema_cache.borrow_mut();
            if cache.0 != ver {
                *cache = (ver, HashMap::new());
            }
            cache.1.insert(key, Arc::clone(&schema));
        }
        Ok(Some(schema))
    }

    /// A table that the session has looked up before, if the running statement still sees it like
    /// that. Requires `has_catalog_version`.
    fn cached_table(&self, key: &str) -> Option<Arc<TableSchema>> {
        let ver = match &self.tx {
            Some(tx) => tx.cat_ver,
            None => {
                let st = self.statement.borrow();
                st.snapshot
                    .as_ref()
                    .map(|(_, v)| *v)
                    .or(st.cat_ver)
                    .unwrap_or_else(|| self.catalog_version())
            }
        };
        let cache = self.schema_cache.borrow();
        let found = cache.1.get(key).filter(|_| cache.0 == ver)?;
        if self.in_statement && self.tx.is_none() {
            self.statement.borrow_mut().cat_ver = Some(ver);
        }
        Some(Arc::clone(found))
    }

    /// O(1) session-cached lookup of persisted `\x01cat/stat/<table_id>` statistics.
    ///
    /// - Caches both `Some(Arc<TableStats>)` and `None` (unanalyzed) per `(cat_ver, table_id)`.
    /// - Invalidated automatically when `ANALYZE`, `TRUNCATE`, `ALTER TABLE`, or `DROP TABLE`
    ///   commits stats/DDL and bumps `catalog_version`.
    /// - Inside an open transaction with staged writes, checks the active overlay first so
    ///   uncommitted `ANALYZE`/`TRUNCATE`/`ALTER TABLE` (and `SAVEPOINT` rollbacks) are
    ///   immediately reflected without polluting the committed versioned cache.
    /// - Bypasses the cache for historical / `as_of_commit` snapshots.
    pub fn load_table_stats_cached(&self, table_id: u32) -> SqlResult<Option<Arc<TableStats>>> {
        if self.tx.is_none() && !self.is_historical_read() {
            let (ver, needs_pin) = {
                let st = self.statement.borrow();
                if let Some((_, v)) = st.snapshot {
                    (v, false)
                } else if let Some(v) = st.cat_ver {
                    (v, false)
                } else {
                    (self.catalog_version(), self.in_statement)
                }
            };
            if ver != NO_CATALOG_VERSION {
                let cache = self.stats_cache.borrow();
                if cache.0 == ver
                    && let Ok(pos) = cache.1.binary_search_by_key(&table_id, |&(id, _)| id)
                {
                    let out = cache.1[pos].1.clone();
                    if needs_pin {
                        drop(cache);
                        self.statement.borrow_mut().cat_ver = Some(ver);
                    }
                    return Ok(out);
                }
            }
        }
        self.load_table_stats_cached_slow(table_id)
    }

    /// Zero-allocation, zero-`Arc::clone` fast check for 2-table inner joins: returns `true` if
    /// both tables hit `schema_cache` + `stats_cache` and either neither has stats OR table 0 is
    /// already at least as selective as table 1 (so `[0, 1]` stays `[0, 1]`).
    pub(super) fn fast_two_table_join_stays_in_order(
        &self,
        sel: &SelectStmt,
        (s0, n0, a0): (Option<&str>, &str, Option<&str>),
        (s1, n1, a1): (Option<&str>, &str, Option<&str>),
        params: &[Value],
    ) -> bool {
        if self.tx.is_some()
            || self.is_historical_read()
            || s0.is_some()
            || s1.is_some()
            || n0.bytes().any(|b| b.is_ascii_uppercase())
            || n1.bytes().any(|b| b.is_ascii_uppercase())
        {
            return false;
        }
        let (ver, needs_pin) = {
            let st = self.statement.borrow();
            if let Some((_, v)) = st.snapshot {
                (v, false)
            } else if let Some(v) = st.cat_ver {
                (v, false)
            } else {
                (self.catalog_version(), self.in_statement)
            }
        };
        if ver == NO_CATALOG_VERSION {
            return false;
        }
        let sc = self.schema_cache.borrow();
        if sc.0 != ver {
            return false;
        }
        let (Some(t0), Some(t1)) = (sc.1.get(n0), sc.1.get(n1)) else {
            return false;
        };
        if t0.is_unpopulated_matview() || t1.is_unpopulated_matview() {
            return true;
        }
        let stc = self.stats_cache.borrow();
        if stc.0 != ver {
            return false;
        }
        let (Ok(p0), Ok(p1)) = (
            stc.1.binary_search_by_key(&t0.id, |&(id, _)| id),
            stc.1.binary_search_by_key(&t1.id, |&(id, _)| id),
        ) else {
            return false;
        };
        let st0 = stc.1[p0].1.as_deref().filter(|s| s.row_count > 0);
        let st1 = stc.1[p1].1.as_deref().filter(|s| s.row_count > 0);
        let stays = match (st0, st1) {
            (None, None) => true,
            (Some(stats0), Some(stats1)) => {
                let q0 = a0.unwrap_or(n0);
                let q1 = a1.unwrap_or(n1);
                if q0.eq_ignore_ascii_case(q1) {
                    true
                } else {
                    let has_later_right_or_full = sel.joins[1..]
                        .iter()
                        .any(|j| matches!(j.join_type, JoinType::Right | JoinType::Full));
                    let on_is_plain_eq = !has_later_right_or_full
                        && sel.joins[0].on.as_ref().is_some_and(|e| {
                            matches!(
                                e,
                                Expr::Binary {
                                    left,
                                    op: BinaryOp::Eq,
                                    right,
                                } if matches!(left.as_ref(), Expr::Identifier(_) | Expr::CompoundIdent(_))
                                    && matches!(right.as_ref(), Expr::Identifier(_) | Expr::CompoundIdent(_))
                            )
                        });
                    if on_is_plain_eq && let Some(wc) = &sel.where_clause {
                        let pk_match = t0.primary_key.len() == 1
                            && match wc {
                                Expr::Binary {
                                    left,
                                    op: BinaryOp::Eq,
                                    right,
                                } => {
                                    let pk_col = &t0.columns[t0.primary_key[0]].name;
                                    let is_t0_pk = |side: &Expr| match side {
                                        Expr::CompoundIdent(p) if p.len() == 2 => {
                                            p[0].eq_ignore_ascii_case(q0)
                                                && p[1].eq_ignore_ascii_case(pk_col)
                                        }
                                        Expr::Identifier(c) => {
                                            c.eq_ignore_ascii_case(pk_col)
                                                && t1.col_index(pk_col).is_none()
                                        }
                                        _ => false,
                                    };
                                    let is_const = |side: &Expr| {
                                        matches!(side, Expr::Literal(_) | Expr::Param(_))
                                    };
                                    (is_t0_pk(left) && is_const(right))
                                        || (is_t0_pk(right) && is_const(left))
                                }
                                _ => false,
                            };
                        if pk_match {
                            true
                        } else {
                            let env = RowEnv::empty(params, &self.branch);
                            stats0
                                .estimate_schema_expr_selectivity(t0, Some(q0), wc, &env)
                                .is_some_and(|sel0| {
                                    (stats1.row_count as f64) >= stats0.estimate_rows(sel0) * 0.9
                                })
                        }
                    } else {
                        false
                    }
                }
            }
            _ => false,
        };
        drop(stc);
        drop(sc);
        if stays && needs_pin {
            self.statement.borrow_mut().cat_ver = Some(ver);
        }
        stays
    }

    /// Zero-allocation, zero-`Arc::clone` lookup of a plain table's cached analyzed row count from
    /// `schema_cache` + `stats_cache`. Returns `None` if unanalyzed, inside a transaction, or not
    /// cached (so the caller falls back to `plain_table` + `rough_rows`).
    fn fast_table_row_count(&self, tf: &TableFactor, ctes: &CteMap) -> Option<u64> {
        if self.tx.is_some() || self.is_historical_read() {
            return None;
        }
        let TableFactor::Table {
            schema: None,
            name,
            as_of: None,
            ..
        } = tf
        else {
            return None;
        };
        if name.bytes().any(|b| b.is_ascii_uppercase())
            || is_system_name(None, name)
            || ctes.contains_key(name)
        {
            return None;
        }
        let (ver, needs_pin) = {
            let st = self.statement.borrow();
            if let Some((_, v)) = st.snapshot {
                (v, false)
            } else if let Some(v) = st.cat_ver {
                (v, false)
            } else {
                (self.catalog_version(), self.in_statement)
            }
        };
        if ver == NO_CATALOG_VERSION {
            return None;
        }
        let sc = self.schema_cache.borrow();
        if sc.0 != ver {
            return None;
        }
        let table = sc.1.get(name)?;
        let stc = self.stats_cache.borrow();
        if stc.0 != ver {
            return None;
        }
        let pos = stc.1.binary_search_by_key(&table.id, |&(id, _)| id).ok()?;
        let row_count = stc.1[pos].1.as_deref().map(|s| s.row_count)?;
        drop(stc);
        drop(sc);
        if row_count == 0 {
            return None;
        }
        if needs_pin {
            self.statement.borrow_mut().cat_ver = Some(ver);
        }
        Some(row_count)
    }

    #[inline(never)]
    fn load_table_stats_cached_slow(&self, table_id: u32) -> SqlResult<Option<Arc<TableStats>>> {
        if self.has_as_of_override() {
            let base = self.base_view()?;
            return Ok(crate::stats::load_table_stats(&base, table_id)?.map(Arc::new));
        }
        if let Some(tx) = &self.tx {
            let before = self.overlay_before();
            let overlay = before.as_deref().unwrap_or(&tx.overlay);
            if !overlay.is_empty() {
                let phys_key = self.scope_physical_key(&table_stats_key(table_id));
                match overlay.lookup(&phys_key) {
                    OverlayLookup::Put(raw) => {
                        return Ok(Some(Arc::new(from_json::<TableStats>(raw)?)));
                    }
                    OverlayLookup::Deleted => return Ok(None),
                    OverlayLookup::Unchanged => {}
                }
            }
            if tx.cat_ver == NO_CATALOG_VERSION {
                let base = BaseView {
                    source: BaseSource::Snapshot(self.read_source()?.snapshot_arc()),
                    prefix: &self.db_prefix,
                };
                return Ok(crate::stats::load_table_stats(&base, table_id)?.map(Arc::new));
            }
        }
        if self.is_as_of_pinned() {
            let base = self.base_view()?;
            return Ok(crate::stats::load_table_stats(&base, table_id)?.map(Arc::new));
        }
        let ver = match &self.tx {
            Some(tx) => tx.cat_ver,
            None => {
                let st = self.statement.borrow();
                st.snapshot
                    .as_ref()
                    .map(|(_, v)| *v)
                    .or(st.cat_ver)
                    .unwrap_or_else(|| self.catalog_version())
            }
        };
        if ver == NO_CATALOG_VERSION {
            let base = self.base_view()?;
            return Ok(crate::stats::load_table_stats(&base, table_id)?.map(Arc::new));
        }
        {
            let cache = self.stats_cache.borrow();
            if cache.0 == ver
                && let Ok(pos) = cache.1.binary_search_by_key(&table_id, |&(id, _)| id)
            {
                let out = cache.1[pos].1.clone();
                if self.in_statement && self.tx.is_none() {
                    drop(cache);
                    self.statement.borrow_mut().cat_ver = Some(ver);
                }
                return Ok(out);
            }
        }
        let (snap, ver) = self.read_snapshot_and_version()?;
        let base = BaseView {
            source: BaseSource::Snapshot(snap),
            prefix: &self.db_prefix,
        };
        let stats = crate::stats::load_table_stats(&base, table_id)?.map(Arc::new);
        if ver != NO_CATALOG_VERSION && !kvist_store::offload_triggered() {
            let mut cache = self.stats_cache.borrow_mut();
            if cache.0 != ver {
                cache.0 = ver;
                cache.1.clear();
            }
            match cache.1.binary_search_by_key(&table_id, |&(id, _)| id) {
                Ok(pos) => cache.1[pos].1 = stats.clone(),
                Err(pos) => cache.1.insert(pos, (table_id, stats.clone())),
            }
        }
        Ok(stats)
    }

    /// O(1) stats lookup callback for [`Planning`].
    pub(super) fn stats_lookup(&self) -> impl Fn(u32) -> SqlResult<Option<Arc<TableStats>>> + '_ {
        move |table_id| self.load_table_stats_cached(table_id)
    }

    /// Which tables have foreign keys to which, as the running statement sees them.
    pub(crate) fn references(&self) -> SqlResult<Arc<References>> {
        let load = || Ok(Arc::new(References::load(&self.base_view()?)?));
        if !self.has_catalog_version() {
            return load();
        }
        let ver = self.read_catalog_version()?;
        if let Some((v, refs)) = &*self.references_cache.borrow()
            && *v == ver
        {
            return Ok(Arc::clone(refs));
        }
        let refs = load()?;
        if !kvist_store::offload_triggered() {
            *self.references_cache.borrow_mut() = Some((ver, Arc::clone(&refs)));
        }
        Ok(refs)
    }

    /// Finds the tables with a foreign key to a table, by id.
    fn referencing_tables(&self) -> impl Fn(&TableSchema) -> SqlResult<Vec<Arc<TableSchema>>> {
        let loaded: OnceCell<Arc<References>> = OnceCell::new();
        move |parent| {
            let refs = match loaded.get() {
                Some(refs) => Arc::clone(refs),
                None => {
                    let refs = self.references()?;
                    Arc::clone(loaded.get_or_init(|| refs))
                }
            };
            (refs.children(parent).iter())
                .map(|(_, schema, name)| {
                    self.lookup_table_cached(Some(schema), name)?
                        .ok_or_else(|| SqlError::undefined_table(name))
                })
                .collect()
        }
    }

    /// The open transaction has changed the schema.
    pub fn has_staged_ddl(&self) -> bool {
        let Some(tx) = &self.tx else { return false };
        if tx.overlay.is_empty() {
            return false;
        }
        let (start, end) = (
            self.scope_physical_key(&[0x01]),
            self.scope_physical_key(&[0x02]),
        );
        tx.overlay.has_non_counter_change_in(&start, &end, |k| {
            let stripped = strip_db_namespace(k);
            is_counter_key(stripped) || is_stats_key(stripped)
        })
    }

    /// The snapshot (and its catalog version) all reads of the current autocommit statement use.
    fn statement_snapshot(&self) -> SqlResult<(Arc<ReadSnapshot>, u64)> {
        let mut st = self.statement.borrow_mut();
        if let Some((snap, ver)) = &st.snapshot {
            return Ok((Arc::clone(snap), *ver));
        }
        let (snap, ver) = self.open_read_snapshot()?;
        if self.in_statement {
            if st.cat_ver.is_some_and(|v| v != ver) {
                // A schema this statement already used is out of date.
                self.retry.set(true);
                return Err(SqlError::serialization_failure());
            }
            st.snapshot = Some((Arc::clone(&snap), ver));
        }
        Ok((snap, ver))
    }

    /// Unique per-session PostgreSQL backend PID (`pg_backend_pid()`).
    pub fn backend_pid(&self) -> i32 {
        self.backend_pid
    }

    /// Override this session's backend PID (rekeying its live registry entry atomically).
    pub fn set_backend_pid(&mut self, pid: i32) {
        self.backend_pid = pid;
        if let Some(reg) = &mut self.registration {
            reg.rekey_pid(pid);
        }
    }

    /// Update wire-level client metadata (`usename`, `client_addr`, `client_port`, `application_name`).
    pub fn set_client_info(
        &mut self,
        usename: &str,
        client_addr: Option<String>,
        client_port: Option<i32>,
    ) {
        let app = self.cleaned_application_name();
        if let Some(reg) = &self.registration {
            reg.set_client_info(usename, client_addr, client_port, app);
        }
    }

    fn cleaned_application_name(&self) -> &str {
        self.setting("application_name")
            .unwrap_or_default()
            .trim_matches('\'')
    }

    fn current_activity_state(&self) -> kvist_store::SessionActivityState {
        match self.tx_status_byte() {
            b'I' => kvist_store::SessionActivityState::Idle,
            b'E' => kvist_store::SessionActivityState::IdleInTransactionAborted,
            _ => kvist_store::SessionActivityState::IdleInTransaction,
        }
    }

    fn current_backend_xmin(&self) -> Option<u32> {
        self.tx
            .as_ref()
            .map(|tx| tx.snapshot.commit_id().0 as u32)
            .filter(|&x| x > 0)
    }

    /// Mark this session as actively executing `sql` in `pg_stat_activity`.
    pub fn begin_wire_query(&mut self, sql: &str) {
        self.activity_managed_externally = true;
        let in_tx = self.tx.is_some();
        let xmin = self.current_backend_xmin();
        if let Some(reg) = &self.registration {
            reg.begin_query(sql, in_tx, xmin);
        }
    }

    /// Zero-allocation variant of [`Self::begin_wire_query`] for pre-truncated `Arc<str>` queries.
    pub fn begin_wire_query_arc(&mut self, sql: &Arc<str>) {
        self.activity_managed_externally = true;
        let in_tx = self.tx.is_some();
        let xmin = self.current_backend_xmin();
        if let Some(reg) = &self.registration {
            reg.begin_query_arc(sql, in_tx, xmin);
        }
    }

    /// Transition this session out of `active` back to `idle` / `idle in transaction` / aborted.
    pub fn finish_wire_query(&mut self) {
        self.activity_managed_externally = false;
        self.sync_activity_after_query();
    }

    fn sync_activity_after_query(&self) {
        if let Some(reg) = &self.registration {
            let state = self.current_activity_state();
            let xid = self.transaction_id.get().copied();
            let xmin = self.current_backend_xmin();
            let app = self.cleaned_application_name();
            reg.finish_query(state, xid, xmin, app);
        }
    }

    /// Return deduplicated, sorted backend PIDs on this branch blocking `target_pid`.
    fn blocking_pids_for(&self, target_pid: i32) -> Vec<i32> {
        let Some(branch_id) = self.branch_id else {
            return Vec::new();
        };
        let Some(target_owner) = self
            .store
            .session_lock_owner_on_branch(branch_id, target_pid)
        else {
            return Vec::new();
        };
        let blocking_owners = self.store.blocking_lock_owners(branch_id, target_owner);
        if blocking_owners.is_empty() {
            return Vec::new();
        }
        let sessions = self.store.branch_sessions(branch_id);
        let mut pids = Vec::new();
        for owner in blocking_owners {
            if let Some(s) = sessions.iter().find(|s| s.lock_owner == owner)
                && s.pid != target_pid
                && !pids.contains(&s.pid)
            {
                pids.push(s.pid);
            }
        }
        pids.sort_unstable();
        pids
    }

    /// Run one statement: fresh snapshot, automatic retry after lost races, and transaction abort
    /// on error. `f` must not have side effects before its final `commit_or_stage`.
    fn run_statement<T>(&mut self, mut f: impl FnMut(&mut Self) -> SqlResult<T>) -> SqlResult<T> {
        if self.tx.is_none()
            && self.transaction_id.take().is_some()
            && let Some(reg) = &self.registration
        {
            reg.set_backend_xid(None);
        }
        let mark_local_active = !self.activity_managed_externally && !self.is_fork;
        if mark_local_active && let Some(reg) = &self.registration {
            reg.mark_active(self.tx.is_some(), self.current_backend_xmin());
        }
        let predicted_udfs = if !self.is_fork && self.udf_guess_active.replace(false) {
            let g = self.udf_inline_guess.get_mut();
            g.called.clear();
            std::mem::take(&mut g.predicted)
        } else {
            Vec::new()
        };
        self.check_transaction_timeout()?;
        self.check_not_aborted()?;
        let enforced_work_mem = self.enforced_work_mem_bytes()?;
        let global_cap_active = self.memory_budget.as_ref().is_some_and(|g| {
            g.limit_bytes() > 0
                || (self.limits.tier == BranchTier::Standard && g.standard_tier().limit_bytes() > 0)
        });
        let tracking_active = enforced_work_mem > 0 || global_cap_active;
        let _now_guard = pin_now_us(Some(self.now_us()));
        let _zone_guard = self.use_time_zone();
        let _trgm_guard = trgm::use_session(
            trgm::Limits::from_settings(|n| self.setting(n)),
            self.interrupt.clone(),
        );
        let interrupt_gen = self.start_interrupt()?;
        interrupt::reset_work_for_statement();
        let inline_attempt = kvist_store::is_inline_attempt();
        let saved_tx_inline = if inline_attempt {
            self.tx.as_mut().map(|tx| {
                tx.inline_added_read_keys.get_mut().clear();
                (
                    tx.used,
                    tx.read_ranges.get_mut().len(),
                    tx.full_table_scans.get_mut().len(),
                )
            })
        } else {
            None
        };
        let saved_last_read_set = inline_attempt
            .then(|| self.last_read_set.borrow().clone())
            .flatten();
        let staged = self.tx.as_ref().map_or(0, |tx| tx.staged.len());
        let saved_constraints = self.tx.as_ref().map(|tx| ConstraintSnapshot {
            all: tx.constraints_all,
            modes: tx.constraint_modes.clone(),
            deferred: tx.deferred_unique.clone(),
            deferred_fks: tx.deferred_fks.clone(),
        });
        let mut attempt = 0;
        self.read_all_columns.set(false);
        self.skip_delete_all_range.set(false);
        self.function_may_write.set(false);
        self.settings_may_change.set(true);
        self.stack_start.set(functions::stack_position());
        let notices = self.notice_count();
        let res = loop {
            attempt += 1;
            self.attempt = attempt;
            if attempt > 1 {
                self.undo_statement(staged, saved_constraints.as_ref());
                self.forget_notices(notices);
                if self.udf_guess_active.replace(false) {
                    self.udf_inline_guess.get_mut().called.clear();
                }
            }
            self.function_budget.take();
            self.fork.take();
            self.subqueries.get_mut().clear();
            self.rls_query_ids.get_mut().clear();
            self.retry.set(false);
            self.changed_session_locks.set(false);
            self.set_ctid_use(CtidUse::default());
            self.outer_scope.take();
            self.index_use.take();
            self.names_exist.take();
            self.view_depth.set(0);
            self.joins_are_known.set(false);
            self.keep_table_order.set(false);
            self.makes_set.set(false);
            self.scan_mode.take();
            self.inserting.set(None);
            self.enums_of_views.take();
            self.rls_active_tables.borrow_mut().clear();
            *self.statement.get_mut() = StatementState::default();
            let mem_guard = if tracking_active {
                let query_budget = self.take_query_memory_budget(enforced_work_mem, interrupt_gen);
                Some(memory::enter_query(query_budget))
            } else if memory::is_tracking_active() {
                Some(memory::enter_inactive())
            } else {
                None
            };
            self.in_statement = true;
            let res = (self.interrupt.check())
                .and_then(|()| self.refresh_snapshot())
                .and_then(|()| f(self));
            let res = self.end_functions(res);
            self.in_statement = false;
            self.subqueries.get_mut().clear();
            if let Some(returned) = mem_guard.and_then(memory::MemoryScopeGuard::finish) {
                self.return_query_memory_budget(returned);
            }
            self.keep_pending_locks(res.is_ok());
            if res.as_ref().is_err_and(SqlError::is_needs_offload) {
                break res;
            }
            if let Err(SqlError::ColumnNotRead { table_id, column }) = res
                && !self.read_all_columns.replace(true)
            {
                self.report_missed_column(table_id, column);
                if !self.changed_session_locks.get() {
                    continue;
                }
            }
            let own = self.is_branch_current();
            // On another branch, trying again cannot help, neither here nor in the client.
            if res.is_ok() || !self.retry.get() || attempt >= MAX_ATTEMPTS || !own {
                break self.on_own_branch(res);
            }
            std::thread::yield_now();
        };
        let res = if inline_attempt
            && kvist_store::offload_triggered()
            && !res.as_ref().is_err_and(SqlError::is_needs_offload)
        {
            debug_assert!(
                false,
                "NeedsOffload was raised during inline attempt but swallowed (result: {:?})",
                res.as_ref().err()
            );
            tracing::warn!("NeedsOffload was swallowed inside run_statement; forcing offload");
            Err(SqlError::needs_offload())
        } else if inline_attempt
            && res.as_ref().is_err_and(|e| e.sqlstate() == "25P04")
            && self.has_unsaved_sequences()
        {
            // Rolling back on transaction_timeout persists unsaved sequences to WAL; bail before
            // taking `self.tx` so the offloaded retry runs the rollback off-worker cleanly.
            kvist_store::mark_offload_triggered();
            Err(SqlError::needs_offload())
        } else {
            res
        };
        self.settings_may_change.set(true);
        self.subqueries.get_mut().clear();
        self.rls_query_ids.get_mut().clear();
        self.function_budget.take();
        if res.as_ref().is_err_and(SqlError::is_needs_offload) {
            // Preserve `running`, `cancelled`, and `deadline` across the inline-to-offload
            // handoff so `statement_timeout` counts from the first start and cancels cannot race.
            self.interrupt.mark_handoff();
            // Unwind inline attempt cleanly: drop any partial overlay/deps, notices, or SSI/ReadSet
            // entries recorded during the attempt without aborting an open transaction.
            self.undo_statement(staged, saved_constraints.as_ref());
            self.forget_notices(notices);
            self.pending_settings.get_mut().clear();
            self.pending_notifications.get_mut().clear();
            self.rls_active_tables.get_mut().clear();
            self.first_rows_read.set(0);
            *self.statement.get_mut() = StatementState::default();
            self.statement_locks.clear();
            self.earlier_locks.get_mut().clear();
            if let (Some(tx), Some((prev_used, ranges_len, scans_len))) =
                (&mut self.tx, saved_tx_inline)
            {
                tx.used = prev_used;
                let rk = tx.read_keys.get_mut();
                for k in tx.inline_added_read_keys.get_mut().drain(..) {
                    rk.remove(&k);
                }
                tx.read_ranges.get_mut().truncate(ranges_len);
                tx.full_table_scans.get_mut().truncate(scans_len);
            }
            *self.last_read_set.get_mut() = saved_last_read_set;
            return res;
        }
        self.interrupt.finish();
        if !inline_attempt
            && !self.is_fork
            && (!predicted_udfs.is_empty() || self.udf_guess_active.replace(false))
        {
            let has_hints = self
                .udf_inline_guess
                .get_mut()
                .finish_statement(predicted_udfs);
            self.has_udf_inline_hints.set(has_hints);
        }
        if let Some(tx) = &mut self.tx {
            tx.inline_added_read_keys.get_mut().clear();
        }
        let done = std::mem::take(self.statement.get_mut());
        if let Some(sp) = self.tx.as_mut().and_then(|tx| tx.savepoints.last_mut()) {
            // Also after an error: an aborted transaction keeps what the statement wrote so far.
            sp.undo.record(done.replaced);
        }
        self.statement_locks.clear();
        self.earlier_locks.get_mut().clear();
        if self.tx.is_none() {
            // Without a transaction block, the statement is the transaction.
            self.store.advisory_unlock_xact(self.lock_owner, &[]);
        }
        if res.is_err() {
            if res.as_ref().is_err_and(|e| e.sqlstate() == "25P04") {
                self.rollback_for_transaction_timeout();
            } else {
                self.fail_transaction();
            }
        }
        if self.tx.is_none() && self.has_unsaved_sequences() {
            let saved = self.save_unsaved_sequences(res.is_ok());
            if res.is_ok() {
                saved?;
            }
        }
        if mark_local_active {
            self.sync_activity_after_query();
        }
        res
    }

    /// Tests fail here, so that no such bug stays unnoticed because the statement works anyway.
    fn report_missed_column(&self, table_id: u32, column: u16) {
        let tables = self.list_tables_in_view().unwrap_or_default();
        let table = tables.iter().find(|t| t.id == table_id);
        let column = table.and_then(|t| t.columns.get(usize::from(column)));
        let table = table.map_or("?", |t| &t.name);
        let column = column.map_or("?", |c| &c.name);
        #[cfg(test)]
        if self.forget_column.is_some() {
            self.missed_column.replace(format!("{table}.{column}"));
            return;
        }
        if cfg!(debug_assertions) {
            panic!("a scan left out {table}.{column}, which the statement uses");
        }
        tracing::warn!(
            table,
            column,
            "a scan left out a column that the statement uses, reading all columns now"
        );
    }

    /// Take back what the running statement added to the open transaction, except for row locks.
    /// There were `staged` write sets before it.
    fn undo_statement(&mut self, staged: usize, saved_constraints: Option<&ConstraintSnapshot>) {
        self.undo_functions();
        let Some(tx) = &mut self.tx else { return };
        let done = self.statement.get_mut();
        for op in done.replaced.drain(..).rev() {
            tx.overlay.undo_one(op);
        }
        for key in done.new_deps.drain(..) {
            tx.schema_deps.remove(&key);
        }
        let branch_id = self.branch_id.unwrap_or(0);
        tx.forget_staged(staged, &self.store, branch_id, self.lock_owner);
        if let Some(saved) = saved_constraints {
            tx.constraints_all = saved.all;
            tx.constraint_modes.clone_from(&saved.modes);
            tx.deferred_unique.clone_from(&saved.deferred);
            tx.deferred_fks.clone_from(&saved.deferred_fks);
        }
    }

    /// Reuse this session's unshared zero-charged `QueryMemoryBudget` when available so OLTP
    /// statements avoid heap allocation and global `Arc` refcount atomics.
    fn take_query_memory_budget(
        &mut self,
        work_mem_bytes: u64,
        interrupt_gen: u64,
    ) -> Arc<QueryMemoryBudget> {
        if let Some(mut cached) = self.reusable_budget.take()
            && let Some(inner) = Arc::get_mut(&mut cached)
            && inner.matches_global(self.memory_budget.as_ref())
            && inner.reset_for_query(self.limits.tier, work_mem_bytes, interrupt_gen)
        {
            return cached;
        }
        QueryMemoryBudget::new_with_generation(
            self.limits.tier,
            work_mem_bytes,
            self.memory_budget.clone(),
            Some(self.interrupt()),
            interrupt_gen,
        )
    }

    /// Run `f` inside an active [`QueryMemoryBudget`] scope if one is not already bound on this
    /// thread (reusing the session's cached budget when possible). Used by `stage_commit` and
    /// `ROLLBACK TO SAVEPOINT`, which bypass `run_statement`.
    pub(super) fn with_query_memory<T>(
        &mut self,
        interrupt_gen: u64,
        f: impl FnOnce(&mut Self) -> SqlResult<T>,
    ) -> SqlResult<T> {
        if memory::current_query().is_some() {
            return f(self);
        }
        let enforced_work_mem = self.enforced_work_mem_bytes()?;
        let global_cap_active = self.memory_budget.as_ref().is_some_and(|g| {
            g.limit_bytes() > 0
                || (self.limits.tier == BranchTier::Standard && g.standard_tier().limit_bytes() > 0)
        });
        let tracking_active = enforced_work_mem > 0 || global_cap_active;
        let mem_guard = if tracking_active {
            let query_budget = self.take_query_memory_budget(enforced_work_mem, interrupt_gen);
            Some(memory::enter_query(query_budget))
        } else if memory::is_tracking_active() {
            Some(memory::enter_inactive())
        } else {
            None
        };
        let res = f(self);
        if let Some(returned) = mem_guard.and_then(memory::MemoryScopeGuard::finish) {
            self.return_query_memory_budget(returned);
        }
        res
    }

    /// Cache an unshared zero-charged `QueryMemoryBudget` back onto the session for reuse.
    fn return_query_memory_budget(&mut self, budget: Arc<QueryMemoryBudget>) {
        if Arc::strong_count(&budget) == 1
            && Arc::weak_count(&budget) == 0
            && budget.used_bytes() == 0
        {
            self.reusable_budget = Some(budget);
        }
    }

    /// From now on, the running statement can be cancelled or time out.
    fn start_interrupt(&self) -> SqlResult<u64> {
        let client_interval =
            (self.settings.get("client_connection_check_interval")).map_or(Ok(1_000), |v| {
                parse_duration_ms(
                    "client_connection_check_interval",
                    v.trim().trim_matches('\''),
                )
            })?;
        let tx_deadline = self.transaction_deadline().map_or(0, instant_to_epoch_ms);
        Ok(self.interrupt.start(
            self.effective_timeout_ms("statement_timeout")?,
            tx_deadline,
            self.effective_timeout_ms("lock_timeout")?,
            client_interval,
        ))
    }

    /// Abort and roll back the open explicit transaction if `transaction_timeout` has elapsed.
    pub(super) fn check_transaction_timeout(&mut self) -> SqlResult<()> {
        if let Some(deadline) = self.transaction_deadline()
            && Instant::now() >= deadline
        {
            // Bail BEFORE `rollback_for_transaction_timeout()` calls `self.tx.take()` if unsaved
            // sequences must be persisted to WAL, so the retry stays inside the transaction and
            // reports `25P04` cleanly on the offload pool without executing the statement.
            if self.has_unsaved_sequences() {
                interrupt::before_side_effect("rollback_timeout_sequences")?;
            }
            self.rollback_for_transaction_timeout();
            return Err(transaction_timeout_error());
        }
        Ok(())
    }

    /// Cleanly roll back the open transaction after `transaction_timeout` (`25P04`), releasing
    /// all locks and restoring pre-transaction settings.
    pub(super) fn rollback_for_transaction_timeout(&mut self) {
        if let Some(tx) = self.tx.take() {
            self.restore_tx_settings(tx, true);
        }
        self.transaction_id.take();
        if let Some(reg) = &self.registration {
            reg.end_transaction();
        }
        self.statement_locks.clear();
        self.earlier_locks.get_mut().clear();
        self.store.advisory_unlock_xact(self.lock_owner, &[]);
        let _ = self.save_unsaved_sequences(false);
    }

    /// For `COPY ... FROM STDIN`: the statement is running until the result is dropped.
    pub fn wait_for_client(&self) -> SqlResult<ClientWait> {
        self.start_interrupt()?;
        Ok(ClientWait::new(self.interrupt()))
    }

    /// Cancels the running statement from another thread.
    pub fn interrupt(&self) -> Arc<Interrupt> {
        Arc::clone(&self.interrupt)
    }

    /// For [`WriteBatch::stop_if`]: whether the running statement has to stop, and `why`.
    fn must_stop(&self, why: &Arc<StopReason>) -> impl Fn() -> bool + Send + Sync + 'static {
        let (interrupt, why) = (self.interrupt(), Arc::clone(why));
        move || match interrupt.check_commit() {
            Ok(()) => false,
            Err(e) => {
                *why.lock().unwrap() = Some(e);
                true
            }
        }
    }

    /// Has an admin asked for the end of this session?
    pub fn is_terminated(&self) -> bool {
        self.interrupt.is_terminated()
    }

    fn locker(&self) -> Locker<'_> {
        Locker {
            store: &self.store,
            branch: &self.branch,
            branch_id: self.branch_id.unwrap_or(0),
            owner: self.lock_owner,
            interrupt: &self.interrupt,
            earlier: &self.earlier_locks,
        }
    }

    fn holds_lock(&self, key: &[u8]) -> bool {
        self.statement_locks.contains_key(key)
            || self.pending_locks.borrow().guards.contains_key(key)
            || (self.tx.as_ref()).is_some_and(|tx| tx.held_locks.contains_key(key))
            || self.fork_holds_lock(key)
    }

    /// Hand locks taken by `FOR UPDATE` to the transaction, or to the statement if there is none.
    fn keep_pending_locks(&mut self, read_ok: bool) {
        let pending = self.pending_locks.take();
        let Some(tx) = &mut self.tx else {
            self.statement_locks.extend(pending.guards);
            return;
        };
        tx.held_locks.extend(pending.guards);
        // Bulk writes ignore row locks, so check at COMMIT that the rows did not change.
        if read_ok && let Some((snap, keys)) = pending.rows {
            tx.staged.push(WriteSet::locked_rows(snap, keys));
        }
    }

    /// Whether this session currently holds row/table/advisory locks or has staged uncommitted
    /// writes in an open transaction. Used for CockroachDB-style lock-holder priority bypass so
    /// lock-holders finish and release locks immediately without priority inversion.
    pub fn holds_locks(&self) -> bool {
        if !self.statement_locks.is_empty() || self.session_advisory_locks.get() > 0 {
            return true;
        }
        let Some(tx) = &self.tx else {
            return false;
        };
        !tx.held_locks.is_empty()
            || !tx.staged.is_empty()
            || !tx.overlay.is_empty()
            || tx.has_xact_advisory_locks.get()
    }

    /// Whether this session is inside an open transaction with staged writes or held locks.
    pub fn in_write_transaction(&self) -> bool {
        self.tx.as_ref().is_some_and(|tx| {
            !tx.staged.is_empty()
                || !tx.overlay.is_empty()
                || !tx.held_locks.is_empty()
                || tx.has_xact_advisory_locks.get()
        })
    }

    /// After an error, a transaction accepts nothing but its end.
    pub fn check_not_aborted(&self) -> SqlResult<()> {
        if self.tx.as_ref().is_some_and(|tx| tx.aborted) {
            return Err(SqlError::Pg {
                code: "25P02",
                message:
                    "current transaction is aborted, commands ignored until end of transaction block"
                        .into(),
            });
        }
        Ok(())
    }

    /// Mark the open transaction, if any, as aborted, for errors raised outside the executor
    /// (e.g. a syntax error or a cancelled COPY).
    pub fn fail_transaction(&mut self) {
        let Some(tx) = self.tx.as_mut() else {
            self.statement_locks.clear();
            return;
        };
        tx.aborted = true;
        // Others need not wait until the client says `ROLLBACK`. What was locked before the last
        // savepoint may still be needed.
        match tx.savepoints.last() {
            Some(sp) => {
                tx.held_locks.release_since(sp.locks);
                (self.store).advisory_unlock_xact(self.lock_owner, &sp.advisory_locks);
                tx.has_xact_advisory_locks
                    .set(!sp.advisory_locks.is_empty());
            }
            None => {
                tx.held_locks.clear();
                self.store.advisory_unlock_xact(self.lock_owner, &[]);
                tx.has_xact_advisory_locks.set(false);
                self.transaction_id.take();
                if let Some(reg) = &self.registration {
                    reg.set_backend_xid(None);
                }
            }
        }
    }

    /// PostgreSQL `READ COMMITTED`: each statement sees the latest committed snapshot! At the other
    /// levels, only the first one does.
    fn refresh_snapshot(&mut self) -> SqlResult<()> {
        let pinned = self.is_as_of_pinned();
        if let Some(tx) = &mut self.tx
            && tx.sees_new_commits()
            && !pinned
        {
            let (snap, ver) = self.store.read_branch_versioned(&self.branch)?;
            tx.check_fits(&self.store, &snap, ver, &self.interrupt)?;
            let survivors = tx.compute_concurrent_survivors(&self.store, &snap, &self.interrupt)?;
            tx.restore_snapshot_state(TxSnapshotState {
                snapshot: Arc::new(snap),
                cat_ver: ver,
                concurrent_survivors: survivors,
            });
        }
        Ok(())
    }

    pub fn store(&self) -> &KvistStore {
        &self.store
    }

    pub fn branch(&self) -> &str {
        &self.branch
    }

    pub fn tx_status_byte(&self) -> u8 {
        match &self.tx {
            None => b'I',                   // Idle
            Some(tx) if tx.aborted => b'E', // In failed transaction block
            Some(_) => b'T',                // In transaction block
        }
    }

    /// Parse and execute one or more semicolon-separated SQL statements.
    pub fn execute_sql(&mut self, sql: &str) -> SqlResult<Vec<QueryResult>> {
        let prev_managed = self.activity_managed_externally;
        if !prev_managed {
            self.begin_wire_query(sql);
        }
        let res = (|| {
            let stmts = parse_sql(sql).inspect_err(|_| self.fail_transaction())?;
            let mut results = Vec::new();
            for stmt in stmts {
                results.push(self.execute_stmt(&stmt, &[])?);
            }
            Ok(results)
        })();
        if !prev_managed {
            self.finish_wire_query();
        }
        res
    }

    /// Execute a single parsed statement with positional `$1, $2, ...` parameters.
    pub fn execute_stmt(&mut self, stmt: &Statement, params: &[Value]) -> SqlResult<QueryResult> {
        // A text may still become anything.
        let known = |v: &Value| !matches!(v, Value::Null | Value::Text(_));
        let types = params
            .iter()
            .map(|v| known(v).then(|| v.data_type()))
            .collect();
        self.execute_typed(stmt, params, types)
    }

    /// The same if the types of the parameters are known. An integer does not tell its size.
    pub fn execute_typed(
        &mut self,
        stmt: &Statement,
        params: &[Value],
        types: Vec<Option<DataType>>,
    ) -> SqlResult<QueryResult> {
        *self.param_types.get_mut() = types;
        let result = self.run_stmt(stmt, params, None);
        self.on_own_branch(result)
    }

    /// [`Self::execute_typed`] reusing a per-prepared-statement [`StatementCheckCache`].
    pub fn execute_typed_cached(
        &mut self,
        stmt: &Statement,
        params: &[Value],
        types: &[Option<DataType>],
        cache: &StatementCheckCache,
    ) -> SqlResult<QueryResult> {
        self.set_param_types(types);
        let result = self.run_stmt(stmt, params, Some(cache));
        self.on_own_branch(result)
    }

    pub(super) fn set_param_types(&mut self, types: &[Option<DataType>]) {
        let dst = self.param_types.get_mut();
        dst.clear();
        dst.extend_from_slice(types);
    }

    fn begin(
        &mut self,
        isolation: Option<IsolationLevel>,
        read_only: Option<bool>,
    ) -> SqlResult<()> {
        if read_only == Some(false) && self.store.is_in_recovery() {
            return Err(SqlError::Pg {
                code: "25006",
                message: "cannot set transaction read-write mode during recovery".into(),
            });
        }
        let isolation = isolation.unwrap_or_else(|| self.default_isolation_level());
        let read_only = read_only.unwrap_or_else(|| self.default_read_only());
        let snapshot = self.open_read_snapshot()?;
        let xmin = (snapshot.0.commit_id().0 as u32).max(1);
        self.transaction_id.take();
        self.tx = Some(TxState::new(
            isolation,
            read_only,
            snapshot,
            self.track_reads,
        ));
        if let Some(reg) = &self.registration {
            reg.begin_transaction(Some(xmin));
        }
        Ok(())
    }

    /// Run the next statements as one transaction, unless there is one already, until `COMMIT` or
    /// `ROLLBACK`. Several statements that a client sends at once are such a transaction. `BEGIN`
    /// turns it into a transaction block.
    pub fn begin_implicit(&mut self) -> SqlResult<()> {
        if self.tx.is_none() {
            self.begin(None, None)?;
            self.tx.as_mut().expect("begun").implicit = true;
        }
        Ok(())
    }

    /// Must `stmt` run after `begin_implicit` even if it is alone? Only a transaction checks what it
    /// has read when it commits, which `SERIALIZABLE` asks for. A `COPY` can fail after its query
    /// has run, which must undo what that wrote.
    pub fn needs_transaction(&self, stmt: &Statement) -> bool {
        if self.default_isolation_level() != IsolationLevel::Serializable {
            // The rest takes time.
            return match stmt {
                Statement::CopyToStdout {
                    source: CopySource::Query(q),
                    ..
                } => query_may_write(q),
                Statement::Explain { analyze, inner } => *analyze && self.needs_transaction(inner),
                Statement::Execute { name, .. } => self
                    .prepared_statements
                    .get(name)
                    .is_some_and(|ps| self.needs_transaction(&ps.stmt)),
                _ => false,
            };
        }
        match stmt {
            Statement::Insert(_)
            | Statement::Update(_)
            | Statement::Delete(_)
            | Statement::CreateTableAs(_)
            | Statement::CreateMaterializedView(_)
            | Statement::RefreshMaterializedView { .. }
            | Statement::Merge(_)
            | Statement::Call(_)
            | Statement::Do(_) => true,
            Statement::Query(q) => query_may_write(q),
            Statement::CopyToStdout {
                source: CopySource::Query(q),
                ..
            } => query_may_write(q),
            Statement::Explain { analyze, inner } => *analyze && self.needs_transaction(inner),
            Statement::Execute { name, args } => {
                args.iter().any(functions::has_user_call)
                    || self
                        .prepared_statements
                        .get(name)
                        .is_some_and(|ps| self.needs_transaction(&ps.stmt))
            }
            _ => false,
        }
    }

    /// From now on, the open transaction keeps its isolation level, and above `READ COMMITTED` also
    /// its snapshot.
    fn note_query(&mut self) {
        if let Some(tx) = &mut self.tx {
            tx.used = true;
        }
    }

    pub fn in_implicit_transaction(&self) -> bool {
        self.tx.as_ref().is_some_and(|tx| tx.implicit)
    }

    /// The transaction block, or an error that says that `statement` needs one.
    fn transaction_block(&mut self, statement: &str) -> SqlResult<&mut TxState> {
        if self.in_implicit_transaction() {
            self.fail_transaction();
        }
        match &mut self.tx {
            Some(tx) if !tx.implicit => Ok(tx),
            _ => Err(SqlError::Pg {
                code: "25P01",
                message: format!("{statement} can only be used in transaction blocks"),
            }),
        }
    }

    fn set_isolation(&mut self, isolation: IsolationLevel) -> SqlResult<()> {
        if let Some(tx) = self.tx.as_mut()
            && tx.isolation != isolation
        {
            // Earlier reads were not tracked for the new level.
            if tx.used {
                return Err(SqlError::Pg {
                    code: "25001",
                    message: "SET TRANSACTION ISOLATION LEVEL must be called before any query"
                        .into(),
                });
            }
            tx.isolation = isolation;
        }
        Ok(())
    }

    /// A transaction may always become read-only, but only an unused one may start to write.
    fn set_read_only(&mut self, read_only: bool) -> SqlResult<()> {
        if !read_only && self.store.is_in_recovery() {
            return Err(SqlError::Pg {
                code: "25006",
                message: "cannot set transaction read-write mode during recovery".into(),
            });
        }
        if let Some(tx) = self.tx.as_mut() {
            if tx.read_only && !read_only && tx.used {
                return Err(SqlError::Pg {
                    code: "25001",
                    message: "transaction read-write mode must be set before any query".into(),
                });
            }
            tx.read_only = read_only;
        }
        Ok(())
    }

    /// What `LISTEN`, `UNLISTEN` and `NOTIFY` asked for since the last call, as far as it is
    /// committed. Whoever runs the session has to do it.
    pub fn take_channel_actions(&mut self) -> Vec<ChannelAction> {
        std::mem::take(&mut self.channel_actions)
    }

    fn add_channel_action(&mut self, action: ChannelAction) -> SqlResult<()> {
        interrupt::before_side_effect("channel_action")?;
        if let ChannelAction::Notify { payload, .. } = &action
            && payload.len() >= 8000
        {
            return Err(SqlError::Pg {
                code: "22023",
                message: "payload string too long".into(),
            });
        }
        let actions = match &mut self.tx {
            Some(tx) => &mut tx.channel_actions,
            None => &mut self.channel_actions,
        };
        // The same notification twice in a transaction is sent once.
        if !matches!(action, ChannelAction::Notify { .. }) || !actions.contains(&action) {
            actions.push(action);
        }
        Ok(())
    }

    fn run_stmt(
        &mut self,
        stmt: &Statement,
        params: &[Value],
        check_cache: Option<&StatementCheckCache>,
    ) -> SqlResult<QueryResult> {
        // Nobody wanted those.
        self.channel_actions.clear();
        // Handle transaction control first
        match stmt {
            Statement::Empty => Ok(QueryResult::empty("")),
            Statement::Begin {
                isolation,
                read_only,
            } => {
                self.check_transaction_timeout()?;
                self.check_not_aborted()?;
                if self.tx.is_none() {
                    self.begin(*isolation, *read_only)?;
                    return Ok(QueryResult::empty("BEGIN"));
                }
                if let Some(isolation) = isolation {
                    (self.set_isolation(*isolation)).inspect_err(|_| self.fail_transaction())?;
                }
                if let Some(read_only) = read_only {
                    (self.set_read_only(*read_only)).inspect_err(|_| self.fail_transaction())?;
                }
                if let Some(tx) = &mut self.tx {
                    tx.implicit = false;
                }
                Ok(QueryResult::empty("BEGIN"))
            }
            Statement::Commit => {
                let (tag, staged) = self.stage_commit()?;
                if let Some(staged) = staged {
                    self.wait_or_defer_wal_sync(staged)?;
                }
                Ok(QueryResult::empty(tag))
            }
            Statement::Rollback { to_savepoint: None } => {
                if self.has_unsaved_sequences() {
                    interrupt::before_side_effect("rollback_sequences")?;
                }
                if let Some(tx) = self.tx.take() {
                    self.restore_tx_settings(tx, true);
                }
                self.transaction_id.take();
                if let Some(reg) = &self.registration {
                    reg.end_transaction();
                }
                self.store.advisory_unlock_xact(self.lock_owner, &[]);
                // If this fails, nothing of the transaction is left anyway.
                let _ = self.save_unsaved_sequences(false);
                Ok(QueryResult::empty("ROLLBACK"))
            }
            Statement::Rollback {
                to_savepoint: Some(sp_name),
            } => {
                self.check_transaction_timeout()?;
                let undo_settings;
                let as_of_changed;
                {
                    let (store, owner) = (self.store.clone(), self.lock_owner);
                    let branch_id = self.branch_id.unwrap_or(0);
                    let tx = self.transaction_block("ROLLBACK TO SAVEPOINT")?;
                    if let Some(pos) = tx
                        .savepoints
                        .iter()
                        .rposition(|sp| sp.name.eq_ignore_ascii_case(sp_name))
                    {
                        if tx.as_of_commit != tx.savepoints[pos].as_of_commit
                            || tx.overlay.has_deleted_ranges()
                        {
                            interrupt::before_side_effect("rollback_savepoint_as_of")?;
                        }
                        // Newest first, so that the oldest value of a key wins.
                        for sp in tx.savepoints[pos..].iter_mut().rev() {
                            std::mem::take(&mut sp.undo).undo(&mut tx.overlay);
                        }
                        tx.savepoints.truncate(pos + 1);
                        tx.forget_staged(tx.savepoints[pos].staged, &store, branch_id, owner);
                        let sp = &tx.savepoints[pos];
                        let locks = sp.locks;
                        let saved_as_of = sp.as_of_commit;
                        let saved_track = sp.track_reads;
                        let saved_ro = sp.read_only;
                        let saved_local_settings = sp.local_settings.clone();
                        let rollback_settings_len = sp.rollback_settings_len;
                        let saved_constraints_all = sp.constraints_all;
                        let saved_constraint_modes = sp.constraint_modes.clone();
                        let saved_deferred_unique = sp.deferred_unique.clone();
                        let saved_deferred_fks = sp.deferred_fks.clone();
                        tx.held_locks.release_since(locks);
                        store.advisory_unlock_xact(owner, &sp.advisory_locks);
                        tx.has_xact_advisory_locks
                            .set(!sp.advisory_locks.is_empty());
                        tx.channel_actions.truncate(sp.channel_actions);
                        tx.constraints_all = saved_constraints_all;
                        tx.constraint_modes = saved_constraint_modes;
                        tx.deferred_unique = saved_deferred_unique;
                        tx.deferred_fks = saved_deferred_fks;
                        as_of_changed = tx.as_of_commit != saved_as_of;
                        tx.as_of_commit = saved_as_of;
                        tx.track_reads = saved_track;
                        tx.read_only = saved_ro;
                        tx.local_settings = saved_local_settings;
                        undo_settings = tx.rollback_settings.split_off(rollback_settings_len);
                        tx.aborted = false;
                    } else {
                        self.fail_transaction();
                        return Err(no_savepoint(sp_name));
                    }
                }
                self.restore_setting_entries(undo_settings);
                if as_of_changed {
                    let (snap, ver) = self.open_read_snapshot()?;
                    if let Some(tx) = self.tx.as_mut() {
                        tx.restore_snapshot_state(TxSnapshotState {
                            snapshot: snap,
                            cat_ver: ver,
                            concurrent_survivors: BTreeSet::new(),
                        });
                    }
                }
                let needs_survivors = self
                    .tx
                    .as_ref()
                    .is_some_and(|tx| tx.overlay.has_deleted_ranges());
                if needs_survivors {
                    let res = (|| -> SqlResult<()> {
                        let interrupt_gen = self.start_interrupt()?;
                        let r = self.with_query_memory(interrupt_gen, |s| {
                            if let Some(tx) = s.tx.as_mut() {
                                tx.sync_concurrent_survivors(&s.store, &s.interrupt)?;
                            }
                            Ok(())
                        });
                        self.interrupt.finish();
                        r
                    })();
                    if let Err(e) = res {
                        if let Some(tx) = self.tx.as_mut() {
                            tx.overlay.set_concurrent_survivors(BTreeSet::new());
                        }
                        if !e.is_needs_offload() {
                            self.fail_transaction();
                        }
                        return Err(e);
                    }
                } else if let Some(tx) = self.tx.as_mut() {
                    tx.overlay.set_concurrent_survivors(BTreeSet::new());
                }
                Ok(QueryResult::empty("ROLLBACK"))
            }
            Statement::Savepoint(name) => {
                self.check_transaction_timeout()?;
                self.check_not_aborted()?;
                self.transaction_block("SAVEPOINT")?;
                let advisory_locks = self.store.advisory_locks_of_xact(self.lock_owner);
                let tx = self.transaction_block("SAVEPOINT")?;
                tx.savepoints.push(Savepoint {
                    name: name.clone(),
                    undo: UndoLog::default(),
                    staged: tx.staged.len(),
                    locks: tx.held_locks.mark(),
                    advisory_locks,
                    local_settings: tx.local_settings.clone(),
                    rollback_settings_len: tx.rollback_settings.len(),
                    as_of_commit: tx.as_of_commit,
                    track_reads: tx.track_reads,
                    read_only: tx.read_only,
                    channel_actions: tx.channel_actions.len(),
                    constraints_all: tx.constraints_all,
                    constraint_modes: tx.constraint_modes.clone(),
                    deferred_unique: tx.deferred_unique.clone(),
                    deferred_fks: tx.deferred_fks.clone(),
                });
                Ok(QueryResult::empty("SAVEPOINT"))
            }
            Statement::ReleaseSavepoint(name) => {
                self.check_transaction_timeout()?;
                self.check_not_aborted()?;
                let tx = self.transaction_block("RELEASE SAVEPOINT")?;
                let named = |sp: &Savepoint| sp.name.eq_ignore_ascii_case(name);
                let Some(pos) = tx.savepoints.iter().rposition(named) else {
                    self.fail_transaction();
                    return Err(no_savepoint(name));
                };
                let released = tx.savepoints.split_off(pos);
                if let Some(outer) = tx.savepoints.last_mut() {
                    for sp in released {
                        outer.undo.absorb(sp.undo);
                    }
                } else {
                    tx.held_locks.forget_marks();
                }
                Ok(QueryResult::empty("RELEASE"))
            }
            _ => self.run_statement(|s| s.execute_offering(stmt, params, None, check_cache)),
        }
    }

    /// Number of changes that `ROLLBACK TO` or `RELEASE` of this savepoint has to go through.
    pub fn changes_since_savepoint(&self, name: &str) -> usize {
        let Some(tx) = &self.tx else { return 0 };
        let named = |sp: &Savepoint| sp.name.eq_ignore_ascii_case(name);
        let pos = tx.savepoints.iter().rposition(named);
        pos.map_or(0, |pos| {
            tx.savepoints[pos..].iter().map(|sp| sp.undo.len()).sum()
        })
    }

    /// Restore setting entries in reverse chronological order.
    fn restore_setting_entries(&mut self, entries: Vec<(String, Option<String>)>) {
        for (name, old) in entries.into_iter().rev() {
            if name == "search_path" {
                self.schema_cache.get_mut().1.clear();
            } else if name == "kvist.as_of_commit" {
                self.as_of_commit = old
                    .as_deref()
                    .and_then(|v| parse_as_of_commit_setting(v.trim().trim_matches('\'')).ok())
                    .flatten();
            } else if name == "kvist.track_reads" {
                let on = old
                    .as_deref()
                    .and_then(|v| parse_bool_setting(v.trim().trim_matches('\'')).ok())
                    .unwrap_or(false);
                self.track_reads = on;
                if !on {
                    *self.last_read_set.borrow_mut() = None;
                }
            }
            match old {
                Some(v) => self.settings.insert(name, v),
                None => self.settings.remove(&name),
            };
        }
    }

    /// Undo either all tx settings (on rollback) or only `SET LOCAL` settings (on commit).
    fn restore_tx_settings(&mut self, tx: TxState, rolled_back: bool) {
        if rolled_back {
            self.restore_setting_entries(tx.rollback_settings);
        } else {
            self.restore_setting_entries(tx.local_settings);
        }
    }

    /// Commit everything `tx` staged, unless a concurrent commit got in the way. With `cat_ver`,
    /// any change of a schema since then counts. Returns what to wait for, if anything. `tx` keeps
    /// its row locks if it could not commit.
    fn commit_state(
        &mut self,
        tx: &mut TxState,
        message: &str,
        cat_ver: Option<u64>,
    ) -> SqlResult<Option<WalSyncFuture>> {
        if tx.overlay.is_empty() {
            return self.stage_sequences();
        }
        if !tx.deferred_unique.is_empty() {
            self.check_deferred_unique(tx, &tx.deferred_unique)?;
            tx.deferred_unique.clear();
        }
        if !tx.deferred_fks.is_empty() {
            let checks = std::mem::take(&mut tx.deferred_fks);
            if let Some(ws) = self.check_deferred_fks(tx, &checks)? {
                tx.staged.push(ws);
            }
        }
        tx.savepoints = Vec::new();
        let mut locks = std::mem::take(&mut tx.held_locks);
        let locker = self.locker();
        for ws in &tx.staged {
            // `READ COMMITTED` locked its rows when it wrote them.
            if tx.isolation != IsolationLevel::ReadCommitted || ws.is_bulk() {
                ws.lock(&locker, &mut locks)?;
            }
        }
        let mut wb = WriteBatch::new(&self.branch)
            .for_branch_id(self.branch_id)
            .with_message(message);
        self.save_sequences(&mut wb, |key| tx.overlay.contains_key(key));
        std::mem::take(&mut tx.overlay).into_batch(&mut wb);
        // Statements of a `READ COMMITTED` transaction may each have seen another commit. Then
        // there is no single one that all of them are checked against.
        if wb.len() > 1
            && !(tx.staged.len() == 1 && tx.staged[0].skips_net_changes())
            && let Some(first) = tx.staged.first()
            && tx.staged.iter().all(|ws| ws.has_same_base(first))
        {
            let changed_rows = tx.staged.iter().find(|ws| !ws.has_only_new_rows());
            let ws = changed_rows.unwrap_or(first);
            wb = ws.net_changes(wb, &self.interrupt)?;
        }
        // Not under the write lock of the store.
        let read_ranges = tx.take_read_ranges();
        // Detects Write-Write (G0/P4) AND Read-Write anti-dependencies (G2-item) atomically with
        // the commit itself.
        let why = Arc::<StopReason>::default();
        let mut committed_cat_ops: Option<Vec<crate::catalog_index::CatalogOp>> = None;
        let mut committed_old_ver = 0u64;
        let mut mem = MemoryReservation::new();
        let committed = self.store.stage_commit(
            wb.stop_if(self.must_stop(&why)),
            |head, ops| {
                mem.clear();
                let now = self.catalog_version();
                if cat_ver.is_some_and(|v| v != now) {
                    return Err(SqlError::serialization_failure());
                }
                let mut survivors = RangeSurvivors::default();
                for ws in &tx.staged {
                    if ws.is_blocked(&locker)
                        || ws.still_valid_collecting(
                            &self.store,
                            head,
                            now,
                            &self.interrupt,
                            true,
                            &mut survivors,
                        )? != ValidCheck::Valid
                    {
                        return Err(SqlError::serialization_failure());
                    }
                }
                for (key, seen) in &tx.schema_deps {
                    if is_outdated(key, seen.as_deref(), head.kv_get(key)?.as_deref()) {
                        return Err(SqlError::serialization_failure());
                    }
                }
                if tx.read_conflict(&self.store, head, &read_ranges)? {
                    return Err(SqlError::serialization_failure());
                }
                preserve_survivors(&tx.staged, &mut survivors, ops, &self.interrupt, &mut mem)?;
                if WriteSet::leaves_duplicates(&tx.staged, head, ops)? {
                    return Err(SqlError::serialization_failure());
                }
                merge_counters(head, ops)?;
                committed_old_ver = now;
                committed_cat_ops =
                    crate::catalog_index::extract_catalog_ops(&self.db_prefix, ops)?;
                Ok(())
            },
            || locks.clear(),
        );
        tx.held_locks = locks;
        let (commit, staged) = committed.map_err(|e| why.lock().unwrap().take().unwrap_or(e))?;
        if let Some(ops) = committed_cat_ops
            && staged.catalog_version() != committed_old_ver
        {
            crate::catalog_index::advance(
                committed_old_ver,
                staged.catalog_version(),
                self.store.store_id(),
                commit,
                &self.db_prefix,
                ops,
            );
        }
        self.used_sequences.get_mut().unsaved.clear();
        self.last_commit_id = Some(commit);
        Ok(Some(staged))
    }

    /// Run a statement that consists of several steps, each seeing the writes of the ones before.
    fn run_atomic_stmt<T>(
        &mut self,
        message: &str,
        f: impl FnOnce(&mut Self) -> SqlResult<T>,
    ) -> SqlResult<T> {
        if self.tx.is_some() {
            return f(self);
        }
        if self.is_as_of_pinned() {
            return Err(pinned_error());
        }
        if self.is_read_only_tx() {
            return Err(read_only_error());
        }
        self.run_in_own_tx(message, f)
    }

    /// Run a statement as a transaction. It must check itself whether it may write.
    fn run_in_own_tx<T>(
        &mut self,
        message: &str,
        f: impl FnOnce(&mut Self) -> SqlResult<T>,
    ) -> SqlResult<T> {
        interrupt::before_side_effect("run_in_own_tx")?;
        let snapshot = self.statement_snapshot()?;
        let xmin = (snapshot.0.commit_id().0 as u32).max(1);
        let one_snapshot = self.default_isolation_level() != IsolationLevel::ReadCommitted;
        let (level, read_only) = (IsolationLevel::ReadCommitted, self.is_read_only_tx());
        self.tx = Some(TxState {
            own_statement: true,
            one_snapshot,
            ..TxState::new(level, read_only, snapshot, false)
        });
        if let Some(reg) = &self.registration {
            reg.begin_transaction(Some(xmin));
        }
        // Taken by an attempt to run it without a transaction.
        let locks = std::mem::take(&mut self.statement_locks);
        self.earlier_locks.get_mut().extend(locks);
        let res = f(self);
        let res = self.end_functions(res);
        self.keep_pending_locks(res.is_ok());
        let Some(mut tx) = self.tx.take() else {
            return Err(SqlError::internal("statement lost its transaction"));
        };
        let res = res.and_then(|out| {
            let cat_ver = Some(tx.cat_ver);
            let staged = (self.commit_state(&mut tx, message, cat_ver)).inspect_err(|e| {
                // Nothing was committed, so the whole statement can run again.
                self.retry.set(e.sqlstate() == "40001");
            })?;
            // Not before: a bulk write leaves the locks that it already has in there.
            self.earlier_locks.get_mut().clear();
            Ok((out, staged))
        });
        if res.is_err() && self.retry.get() && self.in_statement {
            // Without its place in the queue, the next attempt would lose to everyone waiting.
            self.earlier_locks
                .get_mut()
                .extend(std::mem::take(&mut tx.held_locks));
        }
        self.transaction_id.take();
        if let Some(reg) = &self.registration {
            reg.end_transaction();
        }
        let (settings, actions) = match res {
            Ok(_) => (tx.local_settings, tx.channel_actions),
            Err(_) => (tx.rollback_settings, Vec::new()),
        };
        self.restore_setting_entries(settings);
        self.channel_actions.extend(actions);
        let (out, staged) = res?;
        if let Some(staged) = staged {
            self.wait_or_defer_wal_sync(staged)?;
        }
        Ok(out)
    }

    fn execute_inner(&mut self, stmt: &Statement, params: &[Value]) -> SqlResult<QueryResult> {
        self.execute_offering(stmt, params, None, None)
    }

    /// `execute_inner`, where a query may end after its first part if there is an `offer`.
    fn execute_offering(
        &mut self,
        stmt: &Statement,
        params: &[Value],
        offer: Option<&Offer>,
        check_cache: Option<&StatementCheckCache>,
    ) -> SqlResult<QueryResult> {
        let outer_settings_may_change = self.settings_may_change.replace(true);
        let mut ctid_use = statement_uses_ctid(stmt);
        let settled = match ctid_use.has_open_names
            || ctid_use.has_from_func
            || own_names::is_about_own(stmt)
        {
            true => match as_written(self.settled(stmt)) {
                Ok(Cow::Owned(s)) => Some(s),
                Ok(Cow::Borrowed(_)) => None,
                Err(e) => {
                    self.settings_may_change.set(outer_settings_may_change);
                    return Err(e);
                }
            },
            false => None,
        };
        let (stmt, offer) = match &settled {
            None => (stmt, offer),
            // The rest of its rows can't be read by the names that were written.
            Some(settled) => {
                ctid_use = statement_uses_ctid(settled);
                (settled, None)
            }
        };
        let res = as_written(self.execute_settled(stmt, params, offer, ctid_use, check_cache));
        self.settings_may_change.set(outer_settings_may_change);
        res
    }

    fn execute_settled(
        &mut self,
        stmt: &Statement,
        params: &[Value],
        offer: Option<&Offer>,
        ctid_use: CtidUse,
        check_cache: Option<&StatementCheckCache>,
    ) -> SqlResult<QueryResult> {
        let is_write_stmt = match stmt {
            Statement::Query(q) => q.with.iter().any(|c| !matches!(c.body, CteBody::Query(_))),
            Statement::Set { .. }
            | Statement::SetConstraints { .. }
            | Statement::Show { .. }
            | Statement::Listen { .. }
            | Statement::Unlisten { .. }
            | Statement::Notify { .. }
            | Statement::Explain { .. }
            | Statement::Prepare(_)
            | Statement::Execute { .. }
            | Statement::Deallocate(_)
            | Statement::ResetAll
            | Statement::DiscardAll
            | Statement::DiscardPlans
            | Statement::Vacuum
            | Statement::VacuumAnalyze { .. }
            // Those are asked about the statements in it.
            | Statement::Call(_)
            | Statement::Do(_)
            | Statement::LockTables(_) => false,
            _ => true,
        };
        if is_write_stmt && self.is_as_of_pinned() {
            return Err(pinned_error());
        }
        if is_write_stmt && self.is_read_only_tx() {
            return Err(read_only_error());
        }
        self.is_first_in_tx = self.tx.as_ref().is_some_and(|tx| !tx.used);
        if let Some(tx) = &mut self.tx {
            tx.used |= !matches!(
                stmt,
                Statement::Set { .. }
                    | Statement::SetConstraints { .. }
                    | Statement::Show { .. }
                    | Statement::Prepare(_)
                    | Statement::Execute { .. }
                    | Statement::Deallocate(_)
                    | Statement::ResetAll
                    | Statement::DiscardPlans
                    | Statement::LockTables(_)
                    | Statement::Listen { .. }
                    | Statement::Unlisten { .. }
                    | Statement::Notify { .. }
            );
        }
        self.set_ctid_use(ctid_use);

        match check_cache {
            Some(cache) => self.check_statement_cached(stmt, cache)?,
            None => self.check_statement(stmt)?,
        }
        if self.function_may_write.get() && self.tx.is_none() {
            return self.run_in_own_tx("statement with functions", |s| {
                s.execute_inner(stmt, params)
            });
        }

        let res = match stmt {
            Statement::Set {
                name,
                value,
                is_local,
            } => self.exec_set(name, value, *is_local),
            Statement::SetConstraints { names, deferred } => {
                self.exec_set_constraints(names, *deferred)
            }
            Statement::Show { name } => {
                let lower = name.to_ascii_lowercase();
                let val = if lower == "kvist.branch" || lower == "branch" {
                    self.branch.clone()
                } else if lower == "kvist.as_of_commit" {
                    self.effective_as_of_commit()
                        .map(|c| c.0.to_string())
                        .unwrap_or_else(|| "latest".into())
                } else if lower == "kvist.track_reads" {
                    if self.is_tracking_reads() {
                        "on".into()
                    } else {
                        "off".into()
                    }
                } else if lower == "transaction_isolation" {
                    let iso = self
                        .tx
                        .as_ref()
                        .map(|tx| tx.isolation)
                        .unwrap_or_else(|| self.default_isolation_level());
                    isolation_name(iso).into()
                } else if lower == "default_transaction_isolation" {
                    isolation_name(self.default_isolation_level()).into()
                } else if lower == "transaction_read_only" {
                    if self.is_read_only_tx() {
                        "on".into()
                    } else {
                        "off".into()
                    }
                } else if lower == "default_transaction_read_only" {
                    if self.default_read_only() {
                        "on".into()
                    } else {
                        "off".into()
                    }
                } else if lower == "in_hot_standby" {
                    if self.store.is_in_recovery() {
                        "on".into()
                    } else {
                        "off".into()
                    }
                } else if lower == "is_superuser" {
                    if self.is_superuser() {
                        "on".into()
                    } else {
                        "off".into()
                    }
                } else if is_capped_timeout(&lower) {
                    self.effective_timeout_display(
                        &lower,
                        self.settings.get(&lower).map(String::as_str),
                    )
                } else if lower == "work_mem" {
                    self.effective_work_mem_display(self.settings.get(&lower).map(String::as_str))
                } else if let Some(value) = self.settings.get(&lower) {
                    value.clone()
                } else {
                    (fixed_setting(&lower).map(Into::into)).ok_or_else(|| SqlError::Pg {
                        code: "42704",
                        message: format!("unrecognized configuration parameter \"{lower}\""),
                    })?
                };
                let column = ColumnInfo {
                    name: lower,
                    data_type: DataType::Text,
                    own_oid: None,
                };
                Ok(QueryResult {
                    command_tag: "SHOW".into(),
                    ..QueryResult::rows(vec![column], vec![vec![Value::Text(val)]])
                })
            }
            Statement::Listen { channel } => {
                self.add_channel_action(ChannelAction::Listen(channel.clone()))?;
                Ok(QueryResult::empty("LISTEN"))
            }
            Statement::Unlisten { channel } => {
                self.add_channel_action(ChannelAction::Unlisten(channel.clone()))?;
                Ok(QueryResult::empty("UNLISTEN"))
            }
            Statement::Notify { channel, payload } => {
                self.add_channel_action(ChannelAction::Notify {
                    channel: channel.clone(),
                    payload: payload.clone().unwrap_or_default(),
                })?;
                Ok(QueryResult::empty("NOTIFY"))
            }
            Statement::Explain { analyze, inner } => self.exec_explain(*analyze, inner, params),
            Statement::Vacuum => {
                kvist_store::check_blocking_allowed("vacuum")?;
                self.exec_vacuum(false, false, &[])
            }
            Statement::VacuumAnalyze { verbose, targets } => {
                kvist_store::check_blocking_allowed("vacuum")?;
                self.exec_vacuum(true, *verbose, targets)
            }
            Statement::Analyze { verbose, targets } => {
                kvist_store::check_blocking_allowed("analyze")?;
                self.exec_analyze(*verbose, targets)
            }
            Statement::Prepare(prep) => self.exec_prepare(prep),
            Statement::Execute { name, args } => self.exec_execute(name, args),
            Statement::Deallocate(name) => self.exec_deallocate(name.as_deref()),
            Statement::ResetAll => self.reset_settings().map(|()| QueryResult::empty("RESET")),
            Statement::DiscardAll => self.discard_all(),
            Statement::DiscardPlans => self.exec_discard_plans(),

            // ---- DDL ----
            Statement::CreateDatabase {
                name,
                if_not_exists,
                template,
            } => self.exec_create_database(name, *if_not_exists, template.as_deref()),
            Statement::DropDatabase { name, if_exists } => {
                self.exec_drop_database(name, *if_exists)
            }
            Statement::Comment { target, comment } => self.exec_comment(target, comment.clone()),
            Statement::CreateSchema {
                name,
                if_not_exists,
                elements,
            } => self.exec_create_schema(name, *if_not_exists, elements),
            Statement::DropSchema {
                name,
                if_exists,
                cascade,
            } => self.exec_drop_schema(name, *if_exists, *cascade),
            Statement::CreateExtensions {
                names,
                if_not_exists,
                schema,
                version,
            } => self.exec_create_extensions(
                names,
                *if_not_exists,
                schema.as_deref(),
                version.as_deref(),
            ),
            Statement::DropExtensions {
                names,
                if_exists,
                cascade,
            } => self.exec_drop_extensions(names, *if_exists, *cascade),
            Statement::CreateTable(ct) => self.exec_create_table(ct),
            Statement::CreateTableAs(ctas) => self.exec_create_table_as(ctas, params),
            Statement::DropTables {
                names,
                if_exists,
                cascade,
            } => self.exec_drop_tables(names, *if_exists, *cascade),
            Statement::Truncate {
                tables,
                cascade,
                restart_identity,
            } => self.exec_truncate(tables, *cascade, *restart_identity),
            Statement::CreateSequence {
                schema,
                name,
                if_not_exists,
                options,
            } => self.exec_create_sequence(schema.as_deref(), name, *if_not_exists, options),
            Statement::AlterSequence {
                schema,
                name,
                if_exists,
                action,
            } => self.exec_alter_sequence(schema.as_deref(), name, *if_exists, action),
            Statement::DropSequences {
                names,
                if_exists,
                cascade,
            } => self.exec_drop_sequences(names, *if_exists, *cascade),
            Statement::AlterTable {
                schema,
                name,
                if_exists,
                actions,
            } => self.exec_alter_table(schema.as_deref(), name, *if_exists, actions, params),
            Statement::CreateIndex(ci) => self.exec_create_index(ci),
            Statement::DropIndex {
                schema,
                name,
                if_exists,
                concurrently,
            } => self.exec_drop_index(schema.as_deref(), name, *if_exists, *concurrently),
            Statement::RenameIndex {
                schema,
                name,
                if_exists,
                new,
            } => self.exec_rename_index(schema.as_deref(), name, *if_exists, new),
            Statement::Reindex {
                target,
                concurrently,
                verbose,
                tablespace: _,
            } => {
                kvist_store::check_blocking_allowed("reindex")?;
                self.exec_reindex(target, *concurrently, *verbose)
            }
            Statement::CreateView {
                schema,
                name,
                or_replace,
                query,
            } => self.exec_create_view(schema.as_deref(), name, *or_replace, query),
            Statement::DropViews {
                names,
                if_exists,
                cascade,
            } => self.exec_drop_views(names, *if_exists, *cascade),
            Statement::CreateMaterializedView(mv) => self.exec_create_materialized_view(mv, params),
            Statement::RefreshMaterializedView {
                schema,
                name,
                concurrently,
                with_data,
            } => self.exec_refresh_materialized_view(
                schema.as_deref(),
                name,
                *concurrently,
                *with_data,
            ),
            Statement::DropMaterializedViews {
                names,
                if_exists,
                cascade,
            } => self.exec_drop_materialized_views(names, *if_exists, *cascade),
            Statement::AlterMaterializedView {
                schema,
                name,
                if_exists,
                action,
            } => self.exec_alter_materialized_view(schema.as_deref(), name, *if_exists, action),
            Statement::CreateEnum {
                schema,
                name,
                variants,
            } => self.exec_create_enum(schema.as_deref(), name, variants),
            Statement::CreateComposite {
                schema,
                name,
                fields,
            } => self.exec_create_composite(schema.as_deref(), name, fields),
            Statement::CreateFunction(create) => self.exec_create_function(create),
            Statement::DropFunctions {
                kind,
                functions,
                if_exists,
                cascade,
            } => self.exec_drop_functions(*kind, functions, *if_exists, *cascade),
            Statement::Call(call) => self.exec_call(call, params),
            Statement::Do(do_stmt) => self.exec_do(do_stmt),
            Statement::LockTables(lock) => self.exec_lock_tables(lock),
            Statement::CreateTrigger(create) => self.exec_create_trigger(create),
            Statement::DropTrigger {
                name,
                schema,
                table,
                if_exists,
            } => self.exec_drop_trigger(name, (schema.as_deref(), table), *if_exists),
            Statement::CreatePolicy(create) => self.exec_create_policy(create),
            Statement::AlterPolicy(alter) => self.exec_alter_policy(alter),
            Statement::DropPolicy {
                name,
                schema,
                table,
                if_exists,
            } => self.exec_drop_policy(name, (schema.as_deref(), table), *if_exists),
            Statement::DropType {
                schema,
                name,
                if_exists,
                cascade,
            } => self.exec_drop_type(schema.as_deref(), name, *if_exists, *cascade),
            Statement::AlterEnum {
                schema,
                name,
                action,
            } => self.exec_alter_enum(schema.as_deref(), name, action),
            Statement::CreateDomain(create) => self.exec_create_domain(create),
            Statement::AlterDomain {
                schema,
                name,
                action,
            } => self.exec_alter_domain(schema.as_deref(), name, action),
            Statement::DropDomains {
                names,
                if_exists,
                cascade,
            } => self.exec_drop_domains(names, *if_exists, *cascade),

            // ---- DML / Query ----
            Statement::CopyFromStdin { .. } | Statement::CopyToStdout { .. } => {
                Ok(QueryResult::empty("COPY 0"))
            }
            Statement::Insert(ins) => self.exec_insert(ins, params),
            Statement::Update(upd) => self.exec_update(upd, params),
            Statement::Delete(del) => self.exec_delete(del, params),
            Statement::Merge(merge) => self.exec_merge(merge, params),
            Statement::Query(q) => self.exec_query(q, params, offer),
            Statement::Begin { .. }
            | Statement::Commit
            | Statement::Rollback { .. }
            | Statement::Savepoint(_)
            | Statement::ReleaseSavepoint(_) => Err(SqlError::feature_not_supported(
                "transaction commands inside of another statement",
            )),
            // Also `GRANT` and others that have no effect.
            Statement::Empty => Ok(QueryResult::empty("")),
        };
        if res.is_ok()
            && (!self.pending_settings.get_mut().is_empty()
                || !self.pending_notifications.get_mut().is_empty())
        {
            // Those of functions came earlier.
            self.end_functions(Ok(()))?;
        }
        let pending = std::mem::take(&mut *self.pending_settings.borrow_mut());
        if res.is_ok() {
            for (k, v, is_local) in pending {
                self.apply_set_config(&k, v.as_deref(), is_local)?;
            }
        }
        let pending_notifies = std::mem::take(&mut *self.pending_notifications.borrow_mut());
        if res.is_ok() {
            for action in pending_notifies {
                self.add_channel_action(action)?;
            }
        }
        // Names in catalog tables are only looked up when a row needs them.
        res.map_err(|e| self.explain_column(stmt, e))
    }

    /// Apply an already-validated `set_config(name, value, is_local)` update without
    /// treating the literal string `"default"` as SQL `SET ... = DEFAULT`.
    fn apply_set_config(
        &mut self,
        lower: &str,
        value: Option<&str>,
        is_local: bool,
    ) -> SqlResult<()> {
        if is_local && self.tx.is_none() {
            return Ok(());
        }
        if lower == "transaction_read_only" {
            let desired = match value {
                Some(raw) => parse_bool_setting(raw.trim().trim_matches('\''))?,
                None => self.default_read_only(),
            };
            self.set_read_only(desired)?;
            return Ok(());
        }
        if let Some(raw) = value {
            match lower {
                "kvist.as_of_commit" => {
                    self.pin_commit(parse_as_of_commit_setting(raw.trim())?, is_local)?;
                }
                "kvist.track_reads" => {
                    let on = parse_bool_setting(raw.trim())?;
                    if let Some(tx) = self.tx.as_mut() {
                        tx.track_reads = on;
                    }
                    if !is_local {
                        self.track_reads = on;
                        if !on {
                            *self.last_read_set.borrow_mut() = None;
                        }
                    }
                }
                _ => {}
            }
        } else if lower == "kvist.as_of_commit" {
            self.pin_commit(None, is_local)?;
        } else if lower == "kvist.track_reads" {
            if let Some(tx) = self.tx.as_mut() {
                tx.track_reads = false;
            }
            if !is_local {
                self.track_reads = false;
                *self.last_read_set.borrow_mut() = None;
            }
        }
        if lower == "search_path" {
            self.schema_cache.get_mut().1.clear();
        }
        if value.is_some() && lower.contains('.') && !lower.starts_with("kvist.") {
            self.known_custom_settings
                .borrow_mut()
                .insert(lower.to_string());
        }
        let old = match value {
            None => match self.initial_setting(lower) {
                Some(v) => self.settings.insert(lower.to_string(), v),
                None => self.settings.remove(lower),
            },
            Some(v) => self.settings.insert(lower.to_string(), v.to_string()),
        };
        if let Some(tx) = self.tx.as_mut() {
            tx.rollback_settings.push((lower.to_string(), old.clone()));
            if is_local {
                tx.local_settings.push((lower.to_string(), old));
            } else {
                tx.local_settings.retain(|(n, _)| n != lower);
            }
        }
        Ok(())
    }

    fn default_isolation_level(&self) -> IsolationLevel {
        self.settings
            .get("default_transaction_isolation")
            .and_then(|s| parse_isolation_level(s))
            .unwrap_or(IsolationLevel::ReadCommitted)
    }

    fn default_read_only(&self) -> bool {
        self.store.is_in_recovery()
            || self
                .settings
                .get("default_transaction_read_only")
                .and_then(|s| parse_bool_setting(s.trim().trim_matches('\'')).ok())
                .unwrap_or(false)
    }

    fn is_read_only_tx(&self) -> bool {
        self.store.is_in_recovery()
            || self
                .tx
                .as_ref()
                .map(|tx| tx.read_only)
                .unwrap_or_else(|| self.default_read_only())
    }

    fn exec_set(&mut self, name: &str, value: &str, is_local: bool) -> SqlResult<QueryResult> {
        // PostgreSQL semantics: `SET LOCAL` outside a transaction block is a no-op
        // (never leaks to session state on pooled connections!).
        if is_local && self.tx.is_none() {
            return Ok(QueryResult::empty("SET"));
        }
        let lower = name.to_ascii_lowercase();
        let clean = value.trim().trim_matches('\'').trim();
        match lower.as_str() {
            "characteristics" => {
                // `SET SESSION CHARACTERISTICS AS TRANSACTION ISOLATION LEVEL ..., READ ONLY/WRITE`
                let lower_val = clean.to_ascii_lowercase();
                if let Some(iso) = parse_isolation_level(&lower_val) {
                    let key = "default_transaction_isolation".to_string();
                    let old = self
                        .settings
                        .insert(key.clone(), isolation_name(iso).into());
                    if let Some(tx) = self.tx.as_mut() {
                        tx.rollback_settings.push((key.clone(), old.clone()));
                        if is_local {
                            tx.local_settings.push((key, old));
                        } else {
                            tx.local_settings.retain(|(n, _)| *n != key);
                        }
                    }
                }
                if lower_val.contains("read only") || lower_val.contains("read write") {
                    let key = "default_transaction_read_only".to_string();
                    let val = if lower_val.contains("read only") {
                        "on"
                    } else {
                        "off"
                    };
                    let old = self.settings.insert(key.clone(), val.into());
                    if let Some(tx) = self.tx.as_mut() {
                        tx.rollback_settings.push((key.clone(), old.clone()));
                        if is_local {
                            tx.local_settings.push((key, old));
                        } else {
                            tx.local_settings.retain(|(n, _)| *n != key);
                        }
                    }
                }
                return Ok(QueryResult::empty("SET"));
            }
            "transaction" => {
                let lower_val = clean.to_ascii_lowercase();
                if let Some(isolation) = parse_isolation_level(&lower_val) {
                    self.set_isolation(isolation)?;
                }
                let ro_change = if lower_val.contains("read only") {
                    Some(true)
                } else if lower_val.contains("read write") {
                    Some(false)
                } else {
                    None
                };
                if let Some(read_only) = ro_change {
                    self.set_read_only(read_only)?;
                }
                return Ok(QueryResult::empty("SET"));
            }
            "transaction_isolation" => {
                if let Some(isolation) = parse_isolation_level(clean) {
                    self.set_isolation(isolation)?;
                }
                return Ok(QueryResult::empty("SET"));
            }
            "transaction_read_only" => {
                self.set_read_only(parse_bool_setting(clean)?)?;
                return Ok(QueryResult::empty("SET"));
            }
            _ => {}
        }
        let value = match clean.eq_ignore_ascii_case("default") {
            true => self.initial_setting(&lower),
            false => Some(self.checked_setting(&lower, value)?),
        };
        self.apply_set_config(&lower, value.as_deref(), is_local)?;
        Ok(QueryResult::empty("SET"))
    }

    // ---- Helper: commit a WriteBatch either into active Tx overlay or directly to KvistStore ----

    /// `batch` holds keys inside the session's database.
    fn commit_or_stage(&mut self, batch: WriteBatch, effects: Effects) -> SqlResult<()> {
        let prefix = self.db_prefix.clone();
        self.write_inner(scope_write_batch(batch, &prefix), effects, &prefix, false)
    }

    /// Stage a fast-path single-row write inside an open explicit transaction (`tx.overlay` only;
    /// no WAL or disk write). Skips the generic `before_side_effect("write")` barrier because
    /// [`Self::stage`] checks every fallible read/lock before mutating `tx.overlay` and
    /// `run_statement` unwinds any partial `schema_deps` on `NeedsOffload`.
    pub(super) fn stage_fast_in_tx(
        &mut self,
        batch: WriteBatch,
        effects: Effects,
    ) -> SqlResult<()> {
        debug_assert!(self.tx.is_some());
        let prefix = self.db_prefix.clone();
        self.write_inner(scope_write_batch(batch, &prefix), effects, &prefix, true)
    }

    /// `batch` holds complete keys, and `effects` keys inside the database with `db_prefix`.
    fn write(&mut self, batch: WriteBatch, effects: Effects, db_prefix: &[u8]) -> SqlResult<()> {
        self.write_inner(batch, effects, db_prefix, false)
    }

    fn write_inner(
        &mut self,
        mut batch: WriteBatch,
        effects: Effects,
        db_prefix: &[u8],
        skip_in_tx_barrier: bool,
    ) -> SqlResult<()> {
        if !(skip_in_tx_barrier && self.tx.is_some()) {
            interrupt::before_side_effect("write")?;
        }
        if batch.is_empty() && effects.locked.is_empty() {
            return Ok(());
        }
        self.interrupt.check()?;
        self.end_functions_before(&batch, &effects, db_prefix)?;
        self.keep_pending_locks(true);
        if self.is_as_of_pinned() {
            return Err(pinned_error());
        }
        if self.is_read_only_tx() {
            return Err(read_only_error());
        }
        self.lock_changed_tables(db_prefix, &table_locks::changed_tables(&batch, &effects))?;
        if self.tx.is_some() {
            return self.stage(batch, effects, db_prefix);
        }
        let (snap, cat_ver) = self.statement_snapshot()?;
        let ws = WriteSet::new((snap, cat_ver), db_prefix, &batch, effects);
        #[cfg(test)]
        {
            let has_range = !ws.deleted_ranges().is_empty();
            let hook = ON_BEFORE_AUTOCOMMIT_STAGE.with(|h| h.borrow_mut().take());
            if let Some(mut hook) = hook {
                hook(has_range);
                ON_BEFORE_AUTOCOMMIT_STAGE.with(|h| {
                    let mut slot = h.borrow_mut();
                    if slot.is_none() {
                        *slot = Some(hook);
                    }
                });
            }
        }
        // It may still have something to write that changes nothing. That is a commit, too.
        let only_locks = batch.is_empty();
        if batch.len() > 1 && !ws.skips_net_changes() {
            batch = ws.net_changes(batch, &self.interrupt)?;
        }
        let mut locks = std::mem::take(&mut self.statement_locks);
        if !ws.is_locked_by(&locks) {
            // Never wait for a row while holding others from an earlier attempt.
            locks.clear_rows();
            ws.lock(&self.locker(), &mut locks)?;
        }
        if only_locks {
            let (head, now) = self.store.read_branch_versioned(&self.branch)?;
            let is_valid = ws.still_valid(&self.store, &head, now, &self.interrupt)?;
            self.statement_locks = locks;
            return if is_valid { Ok(()) } else { self.restart() };
        }
        if self.has_unsaved_sequences() {
            let written: HashSet<Vec<u8>> = (batch.ops().iter())
                .filter_map(|op| match op {
                    KvOp::Put { key, .. } | KvOp::Delete { key } => Some(key.clone()),
                    KvOp::DeleteRange { .. } => None,
                })
                .collect();
            let mut deleted_ranges: Vec<(Vec<u8>, Vec<u8>)> = (batch.ops().iter())
                .filter_map(|op| match op {
                    KvOp::DeleteRange { start, end } if start < end => {
                        Some((start.clone(), end.clone()))
                    }
                    _ => None,
                })
                .collect();
            deleted_ranges.sort_by(|a, b| a.0.cmp(&b.0));
            deleted_ranges.dedup_by(|next, last| {
                let overlaps = next.0 <= last.1;
                if overlaps && next.1 > last.1 {
                    last.1 = std::mem::take(&mut next.1);
                }
                overlaps
            });
            self.save_sequences(&mut batch, |key| {
                written.contains(key) || {
                    let after = deleted_ranges.partition_point(|(s, _)| s.as_slice() <= key);
                    after > 0 && key < deleted_ranges[after - 1].1.as_slice()
                }
            });
        }
        let (store, retry, skip_range, locker, interrupt) = (
            &self.store,
            &self.retry,
            &self.skip_delete_all_range,
            self.locker(),
            &self.interrupt,
        );
        let why = Arc::<StopReason>::default();
        let mut committed_cat_ops: Option<Vec<crate::catalog_index::CatalogOp>> = None;
        let mut mem = MemoryReservation::new();
        let res = store.stage_commit(
            (batch.for_branch_id(self.branch_id)).stop_if(self.must_stop(&why)),
            |head, ops| {
                mem.clear();
                let mut survivors = RangeSurvivors::default();
                if self.catalog_version() != cat_ver || ws.is_blocked(&locker) {
                    retry.set(true);
                    return Err(SqlError::serialization_failure());
                }
                match ws.still_valid_collecting(
                    store,
                    head,
                    cat_ver,
                    interrupt,
                    false,
                    &mut survivors,
                )? {
                    ValidCheck::Valid => {}
                    ValidCheck::Conflict => {
                        retry.set(true);
                        return Err(SqlError::serialization_failure());
                    }
                    ValidCheck::TooManySurvivors => {
                        skip_range.set(true);
                        retry.set(true);
                        return Err(SqlError::serialization_failure());
                    }
                }
                preserve_survivors(
                    std::slice::from_ref(&ws),
                    &mut survivors,
                    ops,
                    interrupt,
                    &mut mem,
                )?;
                merge_counters(head, ops)?;
                committed_cat_ops = crate::catalog_index::extract_catalog_ops(db_prefix, ops)?;
                Ok(())
            },
            || locks.clear(),
        );
        // A retry may go on with the same locks.
        self.statement_locks = locks;
        let (commit_id, synced) = res.map_err(|e| why.lock().unwrap().take().unwrap_or(e))?;
        if let Some(ops) = committed_cat_ops
            && synced.catalog_version() != cat_ver
        {
            crate::catalog_index::advance(
                cat_ver,
                synced.catalog_version(),
                self.store.store_id(),
                commit_id,
                db_prefix,
                ops,
            );
        }
        self.last_commit_id = Some(commit_id);
        self.used_sequences.get_mut().unsaved.clear();
        self.wait_or_defer_wal_sync(synced)?;
        Ok(())
    }

    /// The catalog keys of the enums and composite types in the tables that a statement writes to or
    /// defines, for `schema_deps`. Rows and defaults hold the labels as text, and the schema of a table
    /// does not change with them.
    fn new_enum_deps(
        &self,
        batch: &WriteBatch,
        used: &[Vec<u8>],
        db_prefix: &[u8],
    ) -> SqlResult<Vec<Vec<u8>>> {
        let known = |key: &Vec<u8>| {
            let key = [db_prefix, key].concat();
            (self.tx.as_ref()).is_some_and(|tx| tx.schema_deps.contains_key(&key))
        };
        // This transaction may have added a column to a table that is known already.
        let has_ddl = OnceCell::new();
        let mut tables: Vec<TableSchema> = Vec::new();
        for key in used.iter().filter(|k| k.starts_with(PREFIX_CAT_TABLE)) {
            if known(key) && !*has_ddl.get_or_init(|| self.has_staged_ddl()) {
                continue;
            }
            if let Some(raw) = self.with_view(|v| v.kv_get(key))? {
                tables.push(from_json(&raw)?);
            }
        }
        let mut found = Vec::new();
        for op in batch.ops() {
            if let KvOp::Put { key, value } = op {
                let key = strip_db_namespace(key);
                if key.starts_with(PREFIX_CAT_TABLE) {
                    tables.push(from_json(value)?);
                }
                self.cast_types_in(key, value, &mut found)?;
            }
        }
        for table in tables {
            for c in &table.columns {
                if let Some(ty) = self.enum_type(c.type_display.as_ref(), &c.data_type)? {
                    ty.add_keys(&mut found);
                }
            }
        }
        for key in used
            .iter()
            .filter(|k| k.starts_with(PREFIX_CAT_VIEW) && !known(k))
        {
            if let Some(raw) = self.with_view(|v| v.kv_get(key))? {
                let view = read_view(&raw)?;
                for (_, ty) in self.outputs_of_relation(&view.schema, &view.name)? {
                    ty.iter().for_each(|ty| ty.add_keys(&mut found));
                }
            }
        }
        Ok(found)
    }

    /// The types that the expressions in a new entry of the catalog cast to.
    fn cast_types_in(&self, key: &[u8], entry: &[u8], out: &mut Vec<Vec<u8>>) -> SqlResult<()> {
        let mut add = |exprs: &mut dyn Iterator<Item = &Expr>| -> SqlResult<()> {
            for e in exprs {
                self.add_cast_types(e, out)?;
            }
            Ok(())
        };
        if key.starts_with(PREFIX_CAT_TABLE) {
            let mut table: TableSchema = from_json(entry)?;
            add(&mut (table.columns.iter()).filter_map(|c| c.default_expr.as_ref()))?;
            add(&mut table.triggers.iter().filter_map(|t| t.condition.as_ref()))?;
            add(&mut enums::row_exprs(&mut table).map(|e| &*e))
        } else if key.starts_with(PREFIX_CAT_FUNCTION) {
            let f: FunctionSchema = from_json(entry)?;
            add(&mut f.args.iter().filter_map(|a| a.default.as_ref()))
        } else if key.starts_with(PREFIX_CAT_VIEW) {
            let view: ViewSchema = from_json(entry)?;
            add(&mut view.triggers.iter().filter_map(|t| t.condition.as_ref()))
        } else {
            Ok(())
        }
    }

    /// Add a statement's writes to the open transaction.
    fn stage(&mut self, batch: WriteBatch, effects: Effects, db_prefix: &[u8]) -> SqlResult<()> {
        let types = self.new_enum_deps(&batch, &effects.catalog, db_prefix)?;
        let Some(tx) = self.tx.as_mut() else {
            return Err(SqlError::internal("no active transaction"));
        };
        for key in effects.catalog.iter().chain(&types) {
            let key = [db_prefix, key].concat();
            if !tx.schema_deps.contains_key(&key) {
                let seen = tx.snapshot.kv_get(&key)?;
                self.statement.get_mut().new_deps.push(key.clone());
                tx.schema_deps.insert(key, seen);
            }
        }
        let base = (Arc::clone(&tx.snapshot), tx.cat_ver);
        let ws = WriteSet::new(base, db_prefix, &batch, effects);
        if tx.isolation == IsolationLevel::ReadCommitted {
            // Wait for other writers of the same rows, then make sure we computed the new values
            // from their latest committed version (PostgreSQL EvalPlanQual).
            let locker = Locker {
                store: &self.store,
                branch: &self.branch,
                branch_id: self.branch_id.unwrap_or(0),
                owner: self.lock_owner,
                interrupt: &self.interrupt,
                earlier: &self.earlier_locks,
            };
            ws.lock(&locker, &mut tx.held_locks)?;
            let _ = system_columns::ensure_xid(
                &self.transaction_id,
                &self.store,
                self.registration.as_ref(),
            );
            let (head, cat_ver) = self.store.read_branch_versioned(&self.branch)?;
            if !ws.still_valid(&self.store, &head, cat_ver, &self.interrupt)? {
                // A tracking transaction keeps its snapshot, so trying again cannot help.
                self.retry.set(!tx.track_reads);
                return Err(SqlError::serialization_failure());
            }
            for key in ws.changed_rows() {
                (self.store).set_row_changing(locker.branch_id, key, locker.owner, true);
            }
        }
        let has_range = !ws.deleted_ranges().is_empty();
        let replaced = &mut self.statement.get_mut().replaced;
        tx.overlay.apply_batch_into(batch, replaced);
        tx.staged.push(ws);
        if has_range {
            tx.sync_concurrent_survivors(&self.store, &self.interrupt)?;
        }
        Ok(())
    }

    fn current_view_snapshot(&self) -> SqlResult<Option<Arc<ReadSnapshot>>> {
        match self.read_source()? {
            as_of::ReadSource::Snapshot(snap) => Ok(Some(snap)),
            as_of::ReadSource::Tx { .. } => Ok(None),
        }
    }

    /// What the running statement reads, without tracking.
    fn base_view(&self) -> SqlResult<BaseView<'_>> {
        let source = match self.read_source()? {
            as_of::ReadSource::Snapshot(snap) => BaseSource::Snapshot(snap),
            as_of::ReadSource::Tx { tx, .. } => BaseSource::Tx(tx.view()),
        };
        Ok(BaseView {
            source,
            prefix: &self.db_prefix,
        })
    }

    /// What the open transaction had written before a statement that also changes tables.
    fn overlay_before(&self) -> Option<Arc<Overlay>> {
        self.statement.borrow().before.clone()
    }

    /// Let the running statement read tables as they were before its own changes.
    fn hide_own_changes(&mut self) {
        let before = &mut self.statement.get_mut().before;
        if let (Some(tx), None) = (&self.tx, &before) {
            *before = Some(Arc::new(tx.overlay.clone()));
        }
    }

    /// The keys of all rows of `table` that can meet `condition`.
    fn primary_key_range(
        &self,
        (qual, table): (&str, &TableSchema),
        condition: Option<&Expr>,
        params: &[Value],
    ) -> SqlResult<EncodedRange> {
        let env = RowEnv::empty(params, &self.branch);
        let stats_lookup = self.stats_lookup();
        let range = |view: &dyn KvView, condition| {
            let planning = Planning {
                view,
                env: &env,
                interrupt: &self.interrupt,
                max_lookup_cost: u64::MAX,
                known_rows: &[],
                stats: Some(&stats_lookup),
            };
            // If a bound is no valid key, reading all rows tells what is wrong, if there are any.
            if let Some(plan) = plan_primary_key_range(&planning, table, Some(qual), condition)?
                && let ScanPlan::IndexRangeScan { eq, low, high, .. } = &plan
                && let Ok(keys) = index_range(table, None, eq, low, high, &env)
                && !has_odd_entries(view, table, (None, eq), &keys, &env)?
            {
                return Ok(Some(keys));
            }
            Ok(None)
        };
        if let Some(condition) = condition
            && let Some(keys) = self.with_scan_view(|view| range(view, condition))?
        {
            return Ok(keys);
        }
        let start = row_prefix(table.id);
        let end = next_prefix(&start);
        Ok((Some(start), end))
    }

    /// Fold over all rows of a table the running statement sees, on several cores. Returns the
    /// accumulators in key order. Reads the same as `scan_table_factor`. Columns that are not in
    /// `columns` may be left out of the rows, `None` reads all of them.
    fn fold_table<Acc: Send>(
        &self,
        table: &TableSchema,
        columns: Option<&Columns<'_>>,
        init: impl Fn() -> Acc + Sync,
        fold: impl Fn(&mut Acc, &[u8]) -> SqlResult<()> + Sync,
    ) -> SqlResult<Vec<Acc>> {
        let start = row_prefix(table.id);
        let end = next_prefix(&start);
        self.fold_key_range((Some(start), end), columns, init, fold)
    }

    /// [`Self::fold_table`] for the rows with these keys.
    fn fold_key_range<Acc: Send>(
        &self,
        (start, end): EncodedRange,
        columns: Option<&Columns<'_>>,
        init: impl Fn() -> Acc + Sync,
        fold: impl Fn(&mut Acc, &[u8]) -> SqlResult<()> + Sync,
    ) -> SqlResult<Vec<Acc>> {
        self.fold_keyed_range((start, end), None, columns, 1, init, |acc, _, raw| {
            fold(acc, raw)
        })
    }

    /// [`Self::fold_key_range`] in `snapshot`, or in what the running statement reads. `fold` gets
    /// the key as well, with the prefix of the database, and takes about `row_cost` times as long as
    /// counting a row.
    #[allow(clippy::too_many_arguments)]
    fn fold_keyed_range<Acc: Send>(
        &self,
        range: EncodedRange,
        snapshot: Option<&ReadSnapshot>,
        columns: Option<&Columns<'_>>,
        row_cost: usize,
        init: impl Fn() -> Acc + Sync,
        fold: impl Fn(&mut Acc, &[u8], &[u8]) -> SqlResult<()> + Sync,
    ) -> SqlResult<Vec<Acc>> {
        self.fold_keyed_range_until(range, snapshot, columns, row_cost, init, |acc, key, raw| {
            fold(acc, key, raw).map(|()| true)
        })
    }

    /// Like [`Self::fold_keyed_range_until`], always running sequentially on the current thread
    /// (used for bounded early-stop prefix probes such as `SELECT DISTINCT ... LIMIT k`).
    fn fold_key_range_until_seq<Acc: Send>(
        &self,
        (start, end): EncodedRange,
        columns: Option<&Columns<'_>>,
        init: impl Fn() -> Acc + Sync,
        fold: impl Fn(&mut Acc, &[u8]) -> SqlResult<bool> + Sync,
    ) -> SqlResult<Vec<Acc>> {
        if limits_scans() || cfg!(test) {
            self.spend_scan((start.as_deref(), end.as_deref()))?;
        }
        let interrupt = &*self.interrupt;
        let fold = |acc: &mut Acc, _: &[u8], raw: &[u8]| {
            interrupt.tick()?;
            fold(acc, raw)
        };
        let shorten = columns.map(|c| |row: &mut ValueReader<'_>| c.shorten(row));
        let shorten = shorten.as_ref().map(|s| s as &Shorten<'_>);
        let [start, end] = [start, end].map(|k| k.map(|k| self.scope_physical_key(&k)));
        let range = (start.as_deref(), end.as_deref());
        let source = self.read_source()?;
        source.record_range(range.0, range.1);
        let empty = Overlay::new();
        let overlay = source.overlay().unwrap_or(&empty);
        let parts =
            overlay.fold_rows_until(source.snapshot(), range, shorten, 1, true, init, fold)?;
        // A short scan may not hit `interrupt.tick()`'s check threshold.
        self.interrupt.check()?;
        Ok(parts)
    }

    /// Like [`Self::fold_keyed_range`], stopping a worker when `fold` returns `Ok(false)`.
    #[allow(clippy::too_many_arguments)]
    fn fold_keyed_range_until<Acc: Send>(
        &self,
        (start, end): EncodedRange,
        snapshot: Option<&ReadSnapshot>,
        columns: Option<&Columns<'_>>,
        row_cost: usize,
        init: impl Fn() -> Acc + Sync,
        fold: impl Fn(&mut Acc, &[u8], &[u8]) -> SqlResult<bool> + Sync,
    ) -> SqlResult<Vec<Acc>> {
        if limits_scans() || cfg!(test) {
            self.spend_scan((start.as_deref(), end.as_deref()))?;
        }
        let interrupt = &*self.interrupt;
        let fold = |acc: &mut Acc, key: &[u8], raw: &[u8]| {
            interrupt.tick()?;
            fold(acc, key, raw)
        };
        let shorten = columns.map(|c| |row: &mut ValueReader<'_>| c.shorten(row));
        let shorten = shorten.as_ref().map(|s| s as &Shorten<'_>);
        let [start, end] = [start, end].map(|k| k.map(|k| self.scope_physical_key(&k)));
        let range = (start.as_deref(), end.as_deref());
        let single_core =
            self.limits.tier == BranchTier::Standard && self.interrupt.is_protected_active();
        let parts = if let Some(snap) = snapshot {
            Overlay::new().fold_rows_until(
                snap,
                range,
                shorten,
                row_cost,
                single_core,
                init,
                fold,
            )?
        } else {
            let source = self.read_source()?;
            source.record_range(range.0, range.1);
            let empty = Overlay::new();
            let overlay = source.overlay().unwrap_or(&empty);
            overlay.fold_rows_until(
                source.snapshot(),
                range,
                shorten,
                row_cost,
                single_core,
                init,
                fold,
            )?
        };
        // A thread with fewer rows than `WORK_PER_CHECK / WORK_PER_ROW` did not look.
        self.interrupt.check()?;
        Ok(parts)
    }

    /// Like [`Self::fold_keyed_range`], folding all parts into one accumulator when only one
    /// thread is granted and merging multi-thread parts in key order via `merge`.
    #[allow(clippy::too_many_arguments)]
    fn fold_keyed_range_merged<Acc: Send>(
        &self,
        (start, end): EncodedRange,
        columns: Option<&Columns<'_>>,
        row_cost: usize,
        init: impl Fn() -> Acc + Sync,
        fold: impl Fn(&mut Acc, &[u8], &[u8]) -> SqlResult<()> + Sync,
        merge: impl FnMut(&mut Acc, Acc) -> SqlResult<()>,
    ) -> SqlResult<Option<Acc>> {
        if limits_scans() || cfg!(test) {
            self.spend_scan((start.as_deref(), end.as_deref()))?;
        }
        let interrupt = &*self.interrupt;
        let fold = |acc: &mut Acc, key: &[u8], raw: &[u8]| {
            interrupt.tick()?;
            fold(acc, key, raw)
        };
        let shorten = columns.map(|c| |row: &mut ValueReader<'_>| c.shorten(row));
        let shorten = shorten.as_ref().map(|s| s as &Shorten<'_>);
        let [start, end] = [start, end].map(|k| k.map(|k| self.scope_physical_key(&k)));
        let range = (start.as_deref(), end.as_deref());
        let single_core =
            self.limits.tier == BranchTier::Standard && self.interrupt.is_protected_active();
        let source = self.read_source()?;
        source.record_range(range.0, range.1);
        let empty = Overlay::new();
        let overlay = source.overlay().unwrap_or(&empty);
        let out = overlay.fold_rows_merged(
            source.snapshot(),
            range,
            shorten,
            row_cost,
            single_core,
            init,
            fold,
            merge,
        )?;
        self.interrupt.check()?;
        Ok(out)
    }

    /// Stream all rows of `table` in key order on this thread, stopping when `f` returns `false`.
    /// Releases `self.tx` before invoking `f`, so `f` may evaluate expressions that query `self`.
    fn stream_table_rows(
        &self,
        table: &TableSchema,
        columns: Option<&Columns<'_>>,
        mut f: impl FnMut(&[u8]) -> SqlResult<bool>,
    ) -> SqlResult<()> {
        self.stream_table_keyed_rows(table, columns, |_, raw| f(raw))
    }

    /// Like [`Self::stream_table_rows`], also passing each row's logical (un-prefixed) key.
    fn stream_table_keyed_rows(
        &self,
        table: &TableSchema,
        columns: Option<&Columns<'_>>,
        mut f: impl FnMut(&[u8], &[u8]) -> SqlResult<bool>,
    ) -> SqlResult<()> {
        let start = row_prefix(table.id);
        let end = next_prefix(&start);
        if limits_scans() || cfg!(test) {
            self.spend_scan((Some(&start), end.as_deref()))?;
        }
        let shorten = columns.map(|c| |row: &mut ValueReader<'_>| c.shorten(row));
        let shorten = shorten.as_ref().map(|s| s as &Shorten<'_>);
        let db_prefix = self.db_prefix.len();
        let start = self.scope_physical_key(&start);
        let end = end.map(|k| self.scope_physical_key(&k));
        let range = (Some(start.as_slice()), end.as_deref());
        let source = self.read_source()?;
        source.record_range(range.0, range.1);
        let empty = Overlay::new();
        let overlay = source.overlay().unwrap_or(&empty);
        let range_overlay = overlay.snapshot_range(range.0, range.1);
        let snap = source.snapshot_arc();
        range_overlay.for_each_in_range(&snap, shorten, |k, raw| {
            self.interrupt.tick()?;
            f(&k[db_prefix..], raw)
        })
    }

    /// Record a full-table scan range on the active transaction without reading rows.
    fn record_table_range(&self, table_id: u32) {
        if let Some(tx) = &self.tx {
            let prefix = row_prefix(table_id);
            let start = self.scope_physical_key(&prefix);
            let end = next_prefix(&prefix).map(|k| self.scope_physical_key(&k));
            tx.record_range(Some(&start), end.as_deref());
        }
    }

    /// Fail if a scan of these keys on several cores is not worth it, see `with_budget`.
    #[cold]
    #[inline(never)]
    fn spend_scan(&self, (start, end): (Option<&[u8]>, Option<&[u8]>)) -> SqlResult<()> {
        let rows = self.with_view(|v| rough_size(v, start, end, FEW_PENDING_WRITES))?;
        spend_scan(rows)?;
        #[cfg(test)]
        subquery::FOLDED.set(subquery::FOLDED.get() + rows);
        Ok(())
    }

    /// Read from this session's database.
    fn with_view<T, F: FnOnce(&dyn KvView) -> SqlResult<T>>(&self, f: F) -> SqlResult<T> {
        self.with_root_view(|root| {
            f(&DbScopedView {
                inner: root,
                prefix: &self.db_prefix,
            })
        })
    }

    /// Like `with_view`, but without what the running statement wrote to the tables, as in a scan.
    fn with_scan_view<T>(&self, f: impl FnOnce(&dyn KvView) -> SqlResult<T>) -> SqlResult<T> {
        if self.has_as_of_override() {
            return self.with_view(f);
        }
        let (Some(tx), Some(overlay)) = (&self.tx, &self.overlay_before()) else {
            return self.with_view(f);
        };
        f(&DbScopedView {
            inner: &TxView { tx, overlay },
            prefix: &self.db_prefix,
        })
    }

    /// The decoded catalog of this session's database, shared by everything one statement does.
    fn catalog(&self) -> SqlResult<Arc<CatalogLookup>> {
        if !self.in_statement {
            return Ok(Arc::default());
        }
        let (snap, version) = self.read_snapshot_and_version()?;
        let commit = snap.commit_id();
        let has_version = self.has_catalog_version();
        let mut st = self.statement.borrow_mut();
        let source = if has_version {
            CatalogSource::Version(version)
        } else {
            CatalogSource::Unversioned(commit, st.replaced.len())
        };
        if let Some((s, catalog)) = &st.catalog
            && *s == source
        {
            return Ok(Arc::clone(catalog));
        }
        let catalog = self.new_catalog(has_version.then_some(version));
        st.catalog = Some((source, Arc::clone(&catalog)));
        Ok(catalog)
    }

    fn with_catalog<T>(
        &self,
        f: impl FnOnce(&CatalogLookup, &dyn KvView) -> SqlResult<T>,
    ) -> SqlResult<T> {
        let catalog = self.catalog()?;
        self.with_view(|v| f(&catalog, v))
    }

    /// Read from the whole store, across databases.
    fn with_root_view<T, F: FnOnce(&dyn KvView) -> SqlResult<T>>(&self, f: F) -> SqlResult<T> {
        match self.read_source()? {
            as_of::ReadSource::Snapshot(snap) => {
                if self.track_reads && !self.has_as_of_override() {
                    f(&TrackingSnapshotView {
                        snap: &snap,
                        read_set: &self.last_read_set,
                    })
                } else {
                    f(&*snap)
                }
            }
            as_of::ReadSource::Tx { tx, .. } => f(&tx.view()),
        }
    }

    // ---- DML Execution (INSERT / UPDATE / DELETE) ----

    /// Run `f` with the results of `with`. Data-modifying ones commit together with `f`.
    fn run_with_ctes<T>(
        &mut self,
        with: &[Cte],
        recursive: bool,
        params: &[Value],
        f: impl FnOnce(&mut Self, &CteMap) -> SqlResult<T>,
    ) -> SqlResult<T> {
        let read_only = with.iter().all(|c| matches!(c.body, CteBody::Query(_)));
        let run = |s: &mut Self| {
            let mut ctes = s.initial_ctes();
            if !read_only {
                s.hide_own_changes();
            }
            for cte in with {
                let qr = match &cte.body {
                    CteBody::Insert(ins) => s.insert_with_ctes(ins, params, &ctes)?,
                    CteBody::Update(upd) => s.update_with_ctes(upd, params, &ctes)?,
                    CteBody::Delete(del) => s.delete_with_ctes(del, params, &ctes)?,
                    CteBody::Query(q) => s.exec_cte(cte, q, recursive, params, &ctes)?,
                };
                s.add_cte(&mut ctes, cte, recursive, qr)?;
            }
            let result = f(s, &ctes)?;
            s.fire_waiting()?;
            Ok(result)
        };
        if read_only {
            run(self)
        } else {
            self.run_atomic_stmt("sql atomic stmt", run)
        }
    }

    /// What a query can read by name before its own `WITH`: the transition tables of a trigger.
    fn initial_ctes(&self) -> CteMap {
        CteMap::clone(&self.transitions.borrow())
    }

    /// Run a writing statement. Functions in `RETURNING` see what it wrote, so they need a
    /// transaction.
    fn run_returning<T>(
        &mut self,
        returning: &[SelectItem],
        f: impl FnOnce(&mut Self) -> SqlResult<T>,
    ) -> SqlResult<T> {
        match functions::any_user_call(returning) {
            true => self.run_atomic_stmt("RETURNING", f),
            false => f(self),
        }
    }

    fn exec_insert(&mut self, ins: &InsertStmt, params: &[Value]) -> SqlResult<QueryResult> {
        self.run_returning(&ins.returning, |s| {
            s.run_with_ctes(&ins.with, ins.recursive, params, |s, ctes| {
                s.insert_with_ctes(ins, params, ctes)
            })
        })
    }

    fn insert_with_ctes(
        &mut self,
        ins: &InsertStmt,
        params: &[Value],
        ctes: &CteMap,
    ) -> SqlResult<QueryResult> {
        if has_subquery(&ins.returning) {
            self.hide_own_changes();
        }
        let schema = self.write_target(ins.schema.as_deref(), &ins.table, TriggerEvent::Insert)?;
        self.lock_target_tables(&[schema.id])?;

        let mut target_cols = match &ins.columns {
            Some(cols) => insert_columns(&schema, cols)?,
            None => (0..schema.columns.len()).collect(),
        };
        // Without a column list, columns at the end may be left out.
        let fit = |target_cols: &mut Vec<usize>, width: usize| {
            if ins.columns.is_none() {
                target_cols.truncate(width);
            }
            check_width(target_cols.len(), width)
        };

        // `(row, cell)` positions written as `DEFAULT`; they are handled like omitted columns.
        let mut default_cells: HashSet<(usize, usize)> = HashSet::new();

        // Materialize raw input rows
        let mut vals_mem = MemoryReservation::new();
        let input_rows: Vec<Vec<Value>> = match &ins.source {
            InsertSource::DefaultValues => vec![Vec::new()],
            InsertSource::Values(val_rows) => {
                fit(&mut target_cols, val_rows.first().map_or(0, Vec::len))?;
                let env = RowEnv::empty(params, &self.branch);
                let mut out = Vec::with_capacity(val_rows.len());
                for (ri, vr) in val_rows.iter().enumerate() {
                    self.interrupt.tick()?;
                    let mut r = Vec::with_capacity(vr.len());
                    for (ci, e) in vr.iter().enumerate() {
                        if matches!(e, Expr::Default) {
                            default_cells.insert((ri, ci));
                            r.push(Value::Null);
                        } else {
                            let v = match e {
                                Expr::Literal(v @ (Value::Null | Value::Text(_))) => v.clone(),
                                Expr::Param(_) => self.eval_expr_full(e, &env, ctes)?,
                                _ => {
                                    let e = self.resolve_expr(e, &[], &[], ctes)?;
                                    let from = match &*e {
                                        Expr::Literal(v) => Some(v.data_type()),
                                        e => self
                                            .with_types(&[], &[], ctes, |env| static_type(e, env)),
                                    };
                                    if let (Some(&cidx), Some(from)) = (target_cols.get(ci), from) {
                                        let col = &schema.columns[cidx];
                                        check_assignable(&from, &col.data_type, &col.name)?;
                                    }
                                    self.eval_expr_full(&e, &env, ctes)?
                                }
                            };
                            r.push(v);
                        }
                    }
                    vals_mem.try_grow_row(&r)?;
                    out.push(r);
                }
                out
            }
            InsertSource::Query(q) => {
                let types = self.query_types(q, ctes);
                for (&cidx, from) in target_cols.iter().zip(&types) {
                    let col = &schema.columns[cidx];
                    if let Some(from) = from {
                        check_assignable(from, &col.data_type, &col.name)?;
                    }
                }
                let result = self.exec_query_with_ctes(q, params, ctes)?;
                fit(&mut target_cols, result.columns.len())?;
                result.rows
            }
        };
        self.insert_rows(
            ins,
            &schema,
            &target_cols,
            input_rows,
            &default_cells,
            params,
            ctes,
        )
    }

    /// Insert `input_rows` (one value per entry of `target_cols`). `ins.source` is not read.
    #[allow(clippy::too_many_arguments)]
    fn insert_rows(
        &mut self,
        ins: &InsertStmt,
        schema: &TableSchema,
        target_cols: &[usize],
        input_rows: Vec<Vec<Value>>,
        default_cells: &HashSet<(usize, usize)>,
        params: &[Value],
        ctes: &CteMap,
    ) -> SqlResult<QueryResult> {
        // The new rows may not collide with those of a function in `VALUES`.
        self.end_functions_on(schema, &[])?;
        let defaults_only = matches!(ins.source, InsertSource::DefaultValues);
        let mut given = target_cols.iter().enumerate();
        // `OVERRIDING USER VALUE` makes the values of identity columns count as left out.
        let ignored: Vec<bool> = (target_cols.iter())
            .map(|&c| {
                ins.overriding == Some(Overriding::User) && schema.columns[c].identity.is_some()
            })
            .collect();
        if let Some((_, &c)) = given.find(|&(cell, &c)| {
            let col = &schema.columns[c];
            let may_be_given = col.generated_expr.is_none()
                && (ignored[cell] || ins.overriding == Some(Overriding::System));
            columns::is_always_generated(col)
                && !may_be_given
                && !defaults_only
                && !(0..input_rows.len()).all(|row| default_cells.contains(&(row, cell)))
        }) {
            return Err(columns::write_to_generated(&schema.columns[c]));
        }
        let rls_active = self.rls_enforced(schema)?;
        let only_new_rows = ins.on_conflict.is_none();
        let effects = || Effects {
            only_new_rows,
            ..Effects::on(schema)
        };
        let rules = self.row_rules(schema)?;
        let is_plain = !rls_active
            && ins.on_conflict.is_none()
            && ins.returning.is_empty()
            && default_cells.is_empty()
            && !defaults_only
            && !schema.triggers.iter().any(|t| t.enabled)
            && schema.indexes.is_empty()
            && schema.unique_constraints.is_empty()
            && schema.foreign_keys.is_empty()
            && schema.check_constraints.is_empty();

        // Ultra-fast append-only insert path for keyless tables (e.g. `pgbench_history`, event logs)
        // with zero OverlayView and zero `seq_key` contention across concurrent transactions!
        if is_plain
            && schema.primary_key.is_empty()
            && rules.is_empty()
            && schema
                .columns
                .iter()
                .all(|c| !c.auto_increment && c.default_expr.is_none())
        {
            let mut affected = 0u64;
            let mut wb = WriteBatch::new(&self.branch).with_message("INSERT");
            for (ri, raw) in input_rows.into_iter().enumerate() {
                self.inserting.set(Some(ri));
                check_width(target_cols.len(), raw.len())?;
                let mut row = vec![Value::Null; schema.columns.len()];
                for (&cidx, val) in target_cols.iter().zip(raw) {
                    row[cidx] = coerce_column_value(val, &schema.columns[cidx])?;
                }
                for (cidx, col) in schema.columns.iter().enumerate() {
                    if row[cidx].is_null() && !col.nullable {
                        return Err(SqlError::not_null_violation(schema, &col.name, &row));
                    }
                }
                let rid = self.store.next_implicit_rowid();
                let rk = encode_row_key_i64_stack(schema.id, rid as i64).to_vec();
                wb.put(rk, self.encode_version(&row));
                affected += 1;
            }
            self.inserting.set(None);
            self.commit_or_stage(wb, effects())?;
            return Ok(affected_rows("INSERT 0", affected));
        }

        // Fast Bulk Insert Path: skip per-row OverlayView + step_wb for clean multi-row inserts!
        let fast_bulk = is_plain
            && schema.has_pk_row_key()
            && input_rows.len() > 16
            && target_cols.len() == schema.columns.len()
            && target_cols.iter().enumerate().all(|(i, &c)| i == c)
            && rules.is_empty();

        if fast_bulk {
            let base = self.base_view()?;
            let row_pref = row_prefix(schema.id);
            let table_was_empty = base
                .kv_range_limit(Some(&row_pref), next_prefix(&row_pref).as_deref(), Some(1))?
                .is_empty();
            let mut total_wb =
                WriteBatch::new(&self.branch).with_message(format!("INSERT INTO {}", schema.name));
            let mut seen_pks: HashSet<Vec<u8>> = HashSet::with_capacity(input_rows.len());
            let mut pk_vals: Vec<Value> = Vec::with_capacity(schema.primary_key.len());
            let mut odd = OddKeys::default();
            let mut affected = 0u64;

            for (ri, mut row) in input_rows.into_iter().enumerate() {
                self.inserting.set(Some(ri));
                check_width(schema.columns.len(), row.len())?;
                for (cidx, col) in schema.columns.iter().enumerate() {
                    let v = std::mem::replace(&mut row[cidx], Value::Null);
                    row[cidx] = coerce_column_value(v, col)?;
                }
                for (col, v) in schema.columns.iter().zip(&row) {
                    if v.is_null() && !col.nullable {
                        return Err(SqlError::not_null_violation(schema, &col.name, &row));
                    }
                }
                pk_vals.clear();
                for &pi in &schema.primary_key {
                    pk_vals.push(row[pi].clone());
                }
                let rk = encode_row_key(schema.id, &pk_vals);
                let is_repeated = !seen_pks.insert(rk.clone());
                let mut taken = None;
                if !is_repeated && !table_was_empty {
                    for (key, raw) in odd.next_to(&base, &rk, row_pref.len())? {
                        let old = schema.decode_row(&raw)?;
                        if schema.primary_key.iter().all(|&c| old[c] == row[c]) {
                            taken = Some(key);
                        }
                    }
                    if base.kv_get(&rk)?.is_some() {
                        taken = Some(rk.clone());
                    }
                }
                if is_repeated || taken.is_some() {
                    if let Some(row_key) = taken {
                        self.settle_conflict(&Conflict {
                            row_key,
                            index: None,
                        })?;
                    }
                    return Err(SqlError::duplicate_key(
                        schema,
                        &schema.primary_key_constraint_name(),
                        &describe_key(schema, &schema.primary_key, &row, true),
                    ));
                }
                total_wb.put(rk, self.encode_version(&row));
                affected += 1;
            }
            drop(base);
            self.inserting.set(None);
            self.commit_or_stage(total_wb, effects())?;
            return Ok(affected_rows("INSERT 0", affected));
        }

        // Sequences that columns take their values from.
        let mut sequences: HashMap<usize, Option<SequenceSchema>> = HashMap::new();
        let mut fill = |s: &Self, ri: usize, raw: Vec<Value>| -> SqlResult<Vec<Value>> {
            s.interrupt.tick()?;
            s.inserting.set(Some(ri));
            if !defaults_only {
                check_width(target_cols.len(), raw.len())?;
            }
            let mut row = vec![Value::Null; schema.columns.len()];
            let mut provided = vec![false; schema.columns.len()];
            for (ci, (&cidx, val)) in target_cols.iter().zip(raw).enumerate() {
                if !ignored[ci] && !default_cells.contains(&(ri, ci)) {
                    row[cidx] = coerce_column_value(val, &schema.columns[cidx])?;
                    provided[cidx] = true;
                }
            }
            // Fill defaults and SERIAL/IDENTITY sequences
            for (cidx, col) in schema.columns.iter().enumerate() {
                if !provided[cidx] {
                    let sequence = match sequences.entry(cidx) {
                        Entry::Occupied(e) => e.into_mut(),
                        Entry::Vacant(e) => e.insert(s.default_sequence(schema, cidx)?),
                    };
                    row[cidx] = match sequence {
                        Some(seq) => coerce_column_value(Value::Int64(s.next_value(seq)?), col)?,
                        None => s.default_value(col, params)?,
                    };
                }
            }
            Ok(row)
        };
        let mut input_rows = input_rows;
        let mut events: Vec<Event> = vec![(TriggerEvent::Insert, Vec::new())];
        if let Some(OnConflictAction::DoUpdate { assignments, .. }) =
            ins.on_conflict.as_ref().map(|oc| &oc.action)
        {
            events.push((TriggerEvent::Update, assigned_columns(schema, assignments)));
        }
        let triggers = self.triggers_for(schema, &events)?;
        // Functions in defaults come first, so that the rows can't collide with theirs.
        let is_filled = triggers.is_some()
            || (schema.columns.iter())
                .any(|c| (c.default_expr.as_ref()).is_some_and(functions::has_user_call));
        if is_filled {
            for (ri, raw) in input_rows.iter_mut().enumerate() {
                *raw = fill(self, ri, std::mem::take(raw))?;
            }
            self.end_functions_on(schema, &[])?;
        }

        let table = ins.alias.as_deref().unwrap_or(&schema.name);
        let arbiter = match &ins.on_conflict {
            Some(_) if is_view(schema) => {
                return Err(SqlError::feature_not_supported("ON CONFLICT on a view"));
            }
            Some(oc) => Arbiter::find(self, (schema, table), oc, params)?,
            None => None,
        };
        // `DO UPDATE` reads the old row and `excluded`.
        let update = match ins.on_conflict.as_ref().map(|oc| &oc.action) {
            Some(OnConflictAction::DoUpdate {
                assignments,
                where_clause,
            }) => {
                let mut names = column_bindings(schema, table);
                let mut types = column_types(schema);
                if self.needs_ctid.get() {
                    system_columns::bind(&mut names, &mut types, table);
                }
                names.extend(column_bindings(schema, "excluded"));
                types.extend(column_types(schema));
                let tables = [table, "excluded"];
                let set = self.dml_with_enum_order(
                    &assignments[..],
                    schema,
                    &tables,
                    (&[], &[]),
                    params,
                    ctes,
                )?;
                let set = self.resolve_assignments(&set, schema, &names, &types, ctes)?;
                let cond = match where_clause {
                    Some(wc) => {
                        let none = (&[][..], &[][..]);
                        let wc =
                            self.dml_with_enum_order(wc, schema, &tables, none, params, ctes)?;
                        let wc = self.resolve_condition(&wc, "WHERE", &names, &types, ctes)?;
                        Some(wc.into_owned())
                    }
                    None => None,
                };
                if triggers.is_some()
                    && (set.iter().map(|(_, e)| e).chain(&cond)).any(has_real_subquery)
                {
                    self.hide_own_changes();
                }
                Some(DoUpdate {
                    names,
                    types,
                    assignments: set,
                    condition: cond,
                })
            }
            _ => None,
        };
        let branch = self.branch.clone();
        let mut writes = Writes::new((schema, &rules), params, &branch, "INSERT INTO");
        writes.effects = effects();
        writes.returned = (!ins.returning.is_empty()).then(Vec::new);
        writes.touched = update.is_some().then(HashSet::new);
        let upsert = (ins.on_conflict.is_some()).then_some(Upsert { arbiter, update });
        let upsert = upsert.as_ref();
        let upsert_reads = upsert.and_then(|u| u.update.as_ref()).is_some_and(|u| {
            u.assignments
                .iter()
                .map(|(_, e)| e)
                .chain(&u.condition)
                .any(|e| functions::has_user_call(e) || has_real_subquery(e))
        });
        if !upsert_reads && !triggers.as_ref().is_some_and(|t| t.fires_by_row(&events)) {
            writes.enable_hnsw_batch(self, input_rows.len())?;
        }

        if let Some(triggers) = &triggers {
            self.insert_firing(&mut writes, triggers, &events, upsert, input_rows, ctes)?;
        } else {
            let base = self.base_view()?;
            let mut ov = OverlayView::new(&base);
            for (ri, raw) in input_rows.into_iter().enumerate() {
                self.interrupt.tick()?;
                self.inserting.set(Some(ri));
                let row = match is_filled {
                    true => raw,
                    false => fill(self, ri, raw)?,
                };
                if let Some(step) = self.prepare_insert(&ov, &mut writes, upsert, row, ctes)? {
                    writes.apply(&mut ov, step, self)?;
                }
            }
            self.inserting.set(None);
            if !self.cascades_to_triggers(&writes)? {
                self.follow_keys(&mut ov, &mut writes)?;
            }
        }
        // What is left to do if there are triggers.
        if triggers.is_some() || !writes.changes.is_empty() {
            self.finish_with_triggers(&mut writes)?;
        }
        let returning = self.dml_with_enum_order(
            &ins.returning[..],
            schema,
            &[table],
            (&[], &[]),
            params,
            ctes,
        )?;
        let mut names = column_bindings(schema, table);
        let mut types = column_types(schema);
        if self.needs_ctid.get() {
            system_columns::bind(&mut names, &mut types, table);
        }
        let result = self.finish_writes(
            &mut writes,
            (&names, &types),
            &returning,
            (params, ctes),
            "INSERT 0",
        )?;
        self.fire_later(&triggers, events, writes.fired.take());
        Ok(result)
    }

    /// Write what is left, and make the result of the statement. The rows for `RETURNING` have the
    /// values of all columns in `scope`.
    fn finish_writes(
        &mut self,
        writes: &mut Writes<'_>,
        (names, types): (&[(Option<String>, String)], &[DataType]),
        returning: &[SelectItem],
        (params, ctes): (&[Value], &CteMap),
        tag: &str,
    ) -> SqlResult<QueryResult> {
        self.settle_pending_unique(writes)?;
        self.settle_pending_fks(writes);
        // Functions in `RETURNING` see the rows, unlike the queries in there.
        if functions::any_user_call(returning) {
            self.flush(writes)?;
        }
        let mut result = affected_rows(tag, writes.affected);
        if let Some(rows) = writes.returned.take() {
            let items = self.resolve_items(returning, names, types, ctes)?;
            (result.columns, result.rows) =
                self.project_rows(&items, names, types, rows.into(), None, params, ctes)?;
        }
        self.flush(writes)?;
        Ok(result)
    }

    /// Split a statement's deferrable unique/PK checks into immediate (checked now against the
    /// post-statement view) and deferred (appended to `tx.deferred_unique` for `COMMIT`).
    #[inline(never)]
    fn settle_pending_unique(&mut self, writes: &mut Writes<'_>) -> SqlResult<()> {
        let pending = std::mem::take(&mut writes.pending_unique);
        if pending.is_empty() {
            return Ok(());
        }
        let base = self.base_view()?;
        let mut ov = OverlayView::new(&base);
        ov.apply_batch(&writes.batch);
        let tables = tables_of_checks(&ov, &pending)?;
        let by_id: HashMap<u32, &TableSchema> = tables.iter().map(|t| (t.id, t)).collect();
        let mut immediate = Vec::new();
        let mut deferred = Vec::new();
        for check in pending {
            let is_deferred = if self.tx.is_some()
                && let Some(table) = by_id.get(&check.table_id)
                && let Some(idx) = table.indexes.iter().find(|i| i.id == check.index_id)
            {
                self.is_constraint_deferred(
                    table.id,
                    idx.id,
                    idx.deferrable,
                    idx.initially_deferred,
                )
            } else {
                false
            };
            if is_deferred {
                deferred.push(check);
            } else {
                immediate.push(check);
            }
        }
        if let Some((rows, error)) = self.find_duplicate(&ov, &immediate)? {
            for row in rows {
                self.settle_conflict(&row)?;
            }
            return Err(error);
        }
        drop(ov);
        drop(base);
        if !deferred.is_empty()
            && let Some(tx) = &mut self.tx
        {
            tx.deferred_unique.extend(deferred);
        }
        Ok(())
    }

    /// Apply any pending row-key rekeying recorded in `writes` to `tx.deferred_fks`, preserving
    /// sequential phase order across direct updates and cascade hops.
    fn apply_rekeyed_fks(&mut self, writes: &mut Writes<'_>) {
        let rekeyed = std::mem::take(&mut writes.rekeyed);
        let rekeyed_children = std::mem::take(&mut writes.rekeyed_children);
        let Some(tx) = &mut self.tx else { return };
        if tx.deferred_fks.is_empty() || (rekeyed.is_empty() && rekeyed_children.is_empty()) {
            return;
        }
        if !rekeyed.is_empty() {
            let table_id = writes.schema.id;
            let map: HashMap<&[u8], &[u8]> = rekeyed
                .iter()
                .map(|(old, new)| (old.as_slice(), new.as_slice()))
                .collect();
            for check in &mut tx.deferred_fks {
                if let DeferredFkCheck::ChildRow {
                    child_id, row_key, ..
                } = check
                    && *child_id == table_id
                    && let Some(&new_key) = map.get(row_key.as_slice())
                {
                    *row_key = new_key.to_vec();
                }
            }
        }
        if !rekeyed_children.is_empty() {
            for (tid, old, new) in &rekeyed_children {
                for check in &mut tx.deferred_fks {
                    if let DeferredFkCheck::ChildRow {
                        child_id, row_key, ..
                    } = check
                        && *child_id == *tid
                        && row_key.as_slice() == old.as_slice()
                    {
                        *row_key = new.clone();
                    }
                }
            }
        }
    }

    /// Move statement-local deferred FK checks into the open transaction, remapping any prior
    /// `ChildRow` keys whose primary key changed during this statement.
    fn settle_pending_fks(&mut self, writes: &mut Writes<'_>) {
        // Any `ChildRow` created from `writes.written` before a cascade rekeyed the child must
        // follow the cascade hops as well.
        if !writes.rekeyed_children.is_empty() && !writes.pending_fks.is_empty() {
            for (tid, old, new) in &writes.rekeyed_children {
                for check in &mut writes.pending_fks {
                    if let DeferredFkCheck::ChildRow {
                        child_id, row_key, ..
                    } = check
                        && *child_id == *tid
                        && row_key.as_slice() == old.as_slice()
                    {
                        *row_key = new.clone();
                    }
                }
            }
        }
        self.apply_rekeyed_fks(writes);
        let pending = std::mem::take(&mut writes.pending_fks);
        let Some(tx) = &mut self.tx else { return };
        if !pending.is_empty() {
            tx.deferred_fks.extend(pending);
        }
    }

    /// Whether a deferrable unique/PK constraint is currently `DEFERRED` in the active transaction.
    fn is_constraint_deferred(
        &self,
        table_id: u32,
        index_id: u32,
        deferrable: bool,
        initially_deferred: bool,
    ) -> bool {
        if !deferrable {
            return false;
        }
        let Some(tx) = &self.tx else {
            return false;
        };
        for (target, deferred) in tx.constraint_modes.iter().rev() {
            if matches!(target, ConstraintTarget::Unique(tid, iid) if *tid == table_id && *iid == index_id)
            {
                return *deferred;
            }
        }
        tx.constraints_all.unwrap_or(initially_deferred)
    }

    /// Whether a foreign key constraint on `child` is currently `DEFERRED` in the active
    /// transaction.
    pub(super) fn is_fk_deferred(&self, child: &TableSchema, fk: &ForeignKeyConstraint) -> bool {
        if !fk.deferrable {
            return false;
        }
        let Some(tx) = &self.tx else {
            return false;
        };
        if !tx.constraint_modes.is_empty() {
            let cname = fk.constraint_name(&child.name);
            for (target, deferred) in tx.constraint_modes.iter().rev() {
                if let ConstraintTarget::ForeignKey(tid, name) = target
                    && *tid == child.id
                    && name.eq_ignore_ascii_case(&cname)
                {
                    return *deferred;
                }
            }
        }
        tx.constraints_all.unwrap_or(fk.initially_deferred)
    }

    /// Convert pending `ChildRow` checks for `table_id` to `FullChild` after a DDL table rewrite
    /// that changed row storage keys.
    pub(super) fn widen_deferred_fk_child_rows(&mut self, table_id: u32) {
        let Some(tx) = &mut self.tx else { return };
        for check in &mut tx.deferred_fks {
            if let DeferredFkCheck::ChildRow {
                child_id,
                child_key,
                constraint_name,
                ..
            } = check
                && *child_id == table_id
            {
                *check = DeferredFkCheck::FullChild {
                    child_id: *child_id,
                    child_key: Arc::clone(child_key),
                    constraint_name: constraint_name.clone(),
                };
            }
        }
    }

    /// Update transaction-local deferred FK state when a constraint is renamed mid-transaction.
    pub(super) fn rename_deferred_fk_constraint(&mut self, table_id: u32, old: &str, new: &str) {
        let Some(tx) = &mut self.tx else { return };
        let old_lower = old.to_ascii_lowercase();
        let new_lower = new.to_ascii_lowercase();
        for (target, _) in &mut tx.constraint_modes {
            if let ConstraintTarget::ForeignKey(tid, name) = target
                && *tid == table_id
                && *name == old_lower
            {
                *name = new_lower.clone();
            }
        }
        for check in &mut tx.deferred_fks {
            check.rename_constraint(table_id, &old_lower, new);
        }
    }

    /// Clear transaction-local deferred FK state when a constraint is dropped mid-transaction.
    pub(super) fn drop_deferred_fk_constraint(&mut self, table_id: u32, name: &str) {
        let Some(tx) = &mut self.tx else { return };
        let name_lower = name.to_ascii_lowercase();
        tx.constraint_modes.retain(
            |(target, _)| !matches!(target, ConstraintTarget::ForeignKey(tid, n) if *tid == table_id && *n == name_lower),
        );
        tx.deferred_fks
            .retain(|c| !c.matches_constraint(table_id, &name_lower));
    }

    /// Clear transaction-local deferred FK state for all constraints on a dropped table.
    pub(super) fn drop_deferred_fks_for_table(&mut self, table_id: u32) {
        let Some(tx) = &mut self.tx else { return };
        tx.constraint_modes.retain(
            |(target, _)| !matches!(target, ConstraintTarget::ForeignKey(tid, _) if *tid == table_id),
        );
        tx.deferred_fks.retain(|c| c.child_id() != table_id);
    }

    /// Validate and clear any pending deferred FK checks for a constraint that was just altered to
    /// `NOT DEFERRABLE`.
    pub(super) fn flush_deferred_fk_constraint(
        &mut self,
        table_id: u32,
        name: &str,
    ) -> SqlResult<()> {
        let name_lower = name.to_ascii_lowercase();
        let ws = if let Some(tx) = &self.tx {
            let to_check: Vec<_> = tx
                .deferred_fks
                .iter()
                .filter(|c| c.matches_constraint(table_id, &name_lower))
                .cloned()
                .collect();
            if !to_check.is_empty() {
                self.check_deferred_fks(tx, &to_check)?
            } else {
                None
            }
        } else {
            None
        };
        if let Some(tx) = &mut self.tx {
            if let Some(ws) = ws {
                tx.staged.push(ws);
            }
            tx.constraint_modes.retain(
                |(target, _)| !matches!(target, ConstraintTarget::ForeignKey(tid, n) if *tid == table_id && *n == name_lower),
            );
            tx.deferred_fks
                .retain(|c| !c.matches_constraint(table_id, &name_lower));
        }
        Ok(())
    }

    /// Validate deferred foreign key checks against the latest committed state plus `tx.overlay`.
    #[inline(never)]
    fn check_deferred_fks(
        &self,
        tx: &TxState,
        checks: &[DeferredFkCheck],
    ) -> SqlResult<Option<WriteSet>> {
        if checks.is_empty() {
            return Ok(None);
        }
        loop {
            self.interrupt.check()?;
            let (head, ver) = self.store.read_branch_versioned(&self.branch)?;
            tx.check_fits(&self.store, &head, ver, &self.interrupt)?;
            let head = Arc::new(head);
            let overlay_for_head = if tx.overlay.has_deleted_ranges() {
                let survivors =
                    tx.compute_concurrent_survivors(&self.store, &head, &self.interrupt)?;
                let mut ov = tx.overlay.clone();
                ov.set_concurrent_survivors(survivors);
                Some(ov)
            } else {
                None
            };
            let overlay = overlay_for_head.as_ref().unwrap_or(&tx.overlay);
            // Reads for a check are not those of the transaction.
            let newest = TxState::new(
                IsolationLevel::ReadCommitted,
                true,
                (Arc::clone(&head), ver),
                false,
            );
            let view = BaseView {
                source: BaseSource::Tx(TxView {
                    tx: &newest,
                    overlay,
                }),
                prefix: &self.db_prefix,
            };
            let by_id = tables_of_fk_checks(&view, checks)?;
            let tables = DeferredCheckView {
                session: self,
                head: &head,
                overlay,
                view: &view,
            };
            let mut effects = Effects::default();
            match validate_deferred_fks(&tables, &mut effects, &by_id, checks)? {
                DeferredFkOutcome::Ok => {
                    let has_deps = !effects.parents.is_empty()
                        || !effects.children.is_empty()
                        || !effects.rekeyed.is_empty();
                    if !has_deps {
                        return Ok(None);
                    }
                    effects.locked.append(&mut effects.catalog);
                    let empty = WriteBatch::new(&self.branch);
                    return Ok(Some(WriteSet::new(
                        (head, ver),
                        &self.db_prefix,
                        &empty,
                        effects,
                    )));
                }
                DeferredFkOutcome::Violated {
                    wait_row_key,
                    error,
                } => {
                    let mut waited = false;
                    if let Some(rk) = wait_row_key {
                        let full = self.scope_physical_key(&rk);
                        let locker = self.locker();
                        if self.store.is_row_changed_by_other(
                            locker.branch_id,
                            &full,
                            self.lock_owner,
                        ) {
                            let guard = locker.lock(&full)?;
                            self.earlier_locks.borrow_mut().insert(full, guard);
                            waited = self.newer_than(&head)?.is_some();
                        }
                    }
                    if !waited {
                        return Err(error);
                    }
                }
            }
        }
    }

    /// Fails if two rows are in conflict on one of `checks`. As in PostgreSQL, that counts what
    /// others have committed until now at every isolation level, and waits for those that are
    /// changing one of the rows.
    #[inline(never)]
    fn check_deferred_unique(&self, tx: &TxState, checks: &[DeferredUniqueCheck]) -> SqlResult<()> {
        loop {
            self.interrupt.check()?;
            let (head, ver) = self.store.read_branch_versioned(&self.branch)?;
            tx.check_fits(&self.store, &head, ver, &self.interrupt)?;
            let head = Arc::new(head);
            let overlay_for_head = if tx.overlay.has_deleted_ranges() {
                let survivors =
                    tx.compute_concurrent_survivors(&self.store, &head, &self.interrupt)?;
                let mut ov = tx.overlay.clone();
                ov.set_concurrent_survivors(survivors);
                Some(ov)
            } else {
                None
            };
            let overlay = overlay_for_head.as_ref().unwrap_or(&tx.overlay);
            // Reads for a check are not those of the transaction.
            let newest = TxState::new(
                IsolationLevel::ReadCommitted,
                true,
                (Arc::clone(&head), ver),
                false,
            );
            let view = BaseView {
                source: BaseSource::Tx(TxView {
                    tx: &newest,
                    overlay,
                }),
                prefix: &self.db_prefix,
            };
            let Some((rows, error)) = self.find_duplicate(&view, checks)? else {
                return Ok(());
            };
            let mut has_changed = false;
            for row in rows {
                has_changed |= self.waited_out(&head, &row)?;
            }
            if !has_changed {
                return Err(error);
            }
        }
    }

    /// Wait if a transaction of someone else is changing a row, given by its complete key.
    fn wait_for_writer(&self, key: &[u8]) -> SqlResult<()> {
        let locker = self.locker();
        if (self.store).is_row_changed_by_other(locker.branch_id, key, self.lock_owner) {
            let guard = locker.lock(key)?;
            // To be first in line if the statement runs again.
            self.earlier_locks.borrow_mut().insert(key.to_vec(), guard);
        }
        Ok(())
    }

    /// The newest commit, if that is not `seen`.
    fn newer_than(&self, seen: &ReadSnapshot) -> SqlResult<Option<ReadSnapshot>> {
        if self.store.branch_head(&self.branch)? == seen.commit_id() {
            return Ok(None);
        }
        Ok(Some(self.store.read_branch(&self.branch)?))
    }

    /// Wait if someone else is changing the row of a conflict. Returns whether the row in `seen` has
    /// lost or changed its key since then.
    fn waited_out(&self, seen: &ReadSnapshot, conflict: &Conflict) -> SqlResult<bool> {
        self.wait_for_writer(&self.scope_physical_key(&conflict.row_key))?;
        let Some(head) = self.newer_than(seen)? else {
            return Ok(false);
        };
        let key = self.scope_physical_key(conflict.taken_key());
        Ok(seen.get(&key)?.is_some() && head.get(&key)?.is_none())
    }

    /// What the running statement reads, without what its transaction has written.
    fn seen_snapshot(&self) -> SqlResult<Arc<ReadSnapshot>> {
        match &self.tx {
            Some(tx) => Ok(Arc::clone(&tx.snapshot)),
            None => Ok(self.statement_snapshot()?.0),
        }
    }

    /// The running statement would write a key that another row has. If somebody is changing that
    /// row, wait for the outcome, and start again if the key is free now. After this, the conflict
    /// is there to stay. With a fixed snapshot, starting again would not help.
    fn settle_conflict(&self, conflict: &Conflict) -> SqlResult<()> {
        if !self.has_fixed_snapshot() && self.waited_out(&*self.seen_snapshot()?, conflict)? {
            return self.restart();
        }
        Ok(())
    }

    /// The result of computing the new version of a row that `ON CONFLICT DO UPDATE` has found.
    /// PostgreSQL locks such a row first. Here that happens once the statement writes, for all rows
    /// in the order of their keys. So an error only counts if it is one with the newest row, too.
    fn of_newest_row<T>(&self, row_key: &[u8], result: SqlResult<T>) -> SqlResult<T> {
        if result.is_ok() || self.retry.get() || self.has_fixed_snapshot() {
            return result;
        }
        let key = self.scope_physical_key(row_key);
        self.wait_for_writer(&key)?;
        let seen = self.seen_snapshot()?;
        match self.newer_than(&seen)? {
            Some(head) if seen.get(&key)? != head.get(&key)? => self.restart(),
            _ => result,
        }
    }

    /// Two rows in `view` that are in conflict on one of `checks`, with the error for it.
    #[inline(never)]
    fn find_duplicate(
        &self,
        view: &dyn KvView,
        checks: &[DeferredUniqueCheck],
    ) -> SqlResult<Option<([Conflict; 2], SqlError)>> {
        if checks.is_empty() {
            return Ok(None);
        }
        let tables = tables_of_checks(view, checks)?;
        let by_id: HashMap<u32, &TableSchema> = tables.iter().map(|t| (t.id, t)).collect();
        let mut seen: HashSet<&DeferredUniqueCheck> = HashSet::with_capacity(checks.len());
        let mut odd = OddKeys::default();
        for check in checks {
            if !seen.insert(check) {
                continue;
            }
            self.interrupt.tick()?;
            let Some(table) = by_id.get(&check.table_id) else {
                continue;
            };
            let Some(idx) = table.indexes.iter().find(|i| i.id == check.index_id) else {
                continue;
            };
            let hits = view.kv_scan_prefix(&check.prefix)?;
            let mut found: Vec<Conflict> = Vec::with_capacity(2);
            let mut row = Vec::new();
            for (ik, _) in hits {
                let hit_rk = index_entry_row_key(&ik, idx.key_len())?;
                let Some(raw) = view.kv_get(hit_rk)? else {
                    continue;
                };
                if found.is_empty() {
                    row = table.decode_row(&raw)?;
                }
                found.push(Conflict {
                    row_key: hit_rk.to_vec(),
                    index: Some((idx.id, ik)),
                });
                if found.len() == 2 {
                    break;
                }
            }
            if let [one] = &found[..] {
                let key = (&check.prefix[..], &row[..]);
                let except = Some(&one.row_key[..]);
                found.extend(find_old_entry(
                    self, view, table, idx, key, except, &mut odd,
                )?);
            }
            if let Ok(rows) = <[Conflict; 2]>::try_from(found) {
                let key = describe_index_key(self, table, idx, &row)?;
                let error = SqlError::duplicate_key(table, &idx.name, &key);
                return Ok(Some((rows, error)));
            }
        }
        Ok(None)
    }

    /// `SET CONSTRAINTS { ALL | name [, ...] } { DEFERRED | IMMEDIATE }`
    #[inline(never)]
    fn exec_set_constraints(
        &mut self,
        names: &[(Option<String>, String)],
        deferred: bool,
    ) -> SqlResult<QueryResult> {
        if names.is_empty() {
            if let Some(tx) = &mut self.tx {
                tx.constraints_all = Some(deferred);
                tx.constraint_modes.clear();
            }
            if !deferred {
                let mut fk_ws = None;
                if let Some(tx) = &self.tx {
                    if !tx.deferred_unique.is_empty() {
                        self.check_deferred_unique(tx, &tx.deferred_unique)?;
                    }
                    if !tx.deferred_fks.is_empty() {
                        fk_ws = self.check_deferred_fks(tx, &tx.deferred_fks)?;
                    }
                }
                if let Some(tx) = &mut self.tx {
                    if let Some(ws) = fk_ws {
                        tx.staged.push(ws);
                    }
                    tx.deferred_unique.clear();
                    tx.deferred_fks.clear();
                }
            }
            return Ok(QueryResult::empty("SET CONSTRAINTS"));
        }

        let tables = self.with_view(|v| list_tables(v))?;
        let search_path = self.search_path();
        let mut target_indexes: HashSet<(u32, u32)> = HashSet::new();
        let mut target_fks: HashSet<(u32, String)> = HashSet::new();
        for (opt_schema, cname) in names {
            let mut found_any = false;
            let mut found_deferrable = false;
            for t in &tables {
                let schema_ok = match opt_schema {
                    Some(s) => t.schema.eq_ignore_ascii_case(s),
                    None => search_path.iter().any(|s| t.schema.eq_ignore_ascii_case(s)),
                };
                if !schema_ok {
                    continue;
                }
                if !t.primary_key.is_empty()
                    && t.primary_key_constraint_name().eq_ignore_ascii_case(cname)
                {
                    found_any = true;
                    if t.pk_deferrable {
                        found_deferrable = true;
                        if let Some(id) = t.pk_index_id {
                            target_indexes.insert((t.id, id));
                        }
                    }
                }
                for ui in 0..t.unique_constraints.len() {
                    let uname = t.unique_constraint_name(ui);
                    if uname.eq_ignore_ascii_case(cname) {
                        found_any = true;
                        if let Some(idx) = t.indexes.iter().find(|i| {
                            t.pk_index_id != Some(i.id)
                                && i.unique
                                && i.name.eq_ignore_ascii_case(&uname)
                        }) && idx.deferrable
                        {
                            found_deferrable = true;
                            target_indexes.insert((t.id, idx.id));
                        }
                    }
                }
                for fk in &t.foreign_keys {
                    let fname = fk.constraint_name(&t.name);
                    if fname.eq_ignore_ascii_case(cname) {
                        found_any = true;
                        if fk.deferrable {
                            found_deferrable = true;
                            target_fks.insert((t.id, fname.to_ascii_lowercase()));
                        }
                    }
                }
                for ci in 0..t.check_constraints.len() {
                    if t.check_constraint_name(ci).eq_ignore_ascii_case(cname) {
                        found_any = true;
                    }
                }
            }
            if !found_any {
                return Err(SqlError::Pg {
                    code: "42704",
                    message: format!("constraint \"{cname}\" does not exist"),
                });
            }
            if deferred && !found_deferrable {
                return Err(SqlError::Pg {
                    code: "42809",
                    message: format!("constraint \"{cname}\" is not deferrable"),
                });
            }
        }
        if let Some(tx) = &mut self.tx {
            for &(tid, iid) in &target_indexes {
                tx.constraint_modes
                    .push((ConstraintTarget::Unique(tid, iid), deferred));
            }
            for (tid, fname) in &target_fks {
                tx.constraint_modes
                    .push((ConstraintTarget::ForeignKey(*tid, fname.clone()), deferred));
            }
        }
        if !deferred && (!target_indexes.is_empty() || !target_fks.is_empty()) {
            let mut fk_ws = None;
            if let Some(tx) = &self.tx {
                if !target_indexes.is_empty() {
                    let is_target = |c: &&DeferredUniqueCheck| {
                        target_indexes.contains(&(c.table_id, c.index_id))
                    };
                    let to_check: Vec<_> = tx
                        .deferred_unique
                        .iter()
                        .filter(is_target)
                        .cloned()
                        .collect();
                    if !to_check.is_empty() {
                        self.check_deferred_unique(tx, &to_check)?;
                    }
                }
                if !target_fks.is_empty() {
                    let to_check: Vec<_> = tx
                        .deferred_fks
                        .iter()
                        .filter(|c| {
                            target_fks
                                .contains(&(c.child_id(), c.constraint_name().to_ascii_lowercase()))
                        })
                        .cloned()
                        .collect();
                    if !to_check.is_empty() {
                        fk_ws = self.check_deferred_fks(tx, &to_check)?;
                    }
                }
            }
            if let Some(tx) = &mut self.tx {
                if let Some(ws) = fk_ws {
                    tx.staged.push(ws);
                }
                if !target_indexes.is_empty() {
                    tx.deferred_unique
                        .retain(|c| !target_indexes.contains(&(c.table_id, c.index_id)));
                }
                if !target_fks.is_empty() {
                    tx.deferred_fks.retain(|c| {
                        !target_fks
                            .contains(&(c.child_id(), c.constraint_name().to_ascii_lowercase()))
                    });
                }
            }
        }
        Ok(QueryResult::empty("SET CONSTRAINTS"))
    }

    /// Value of a column that is left out. Sequences are up to the caller.
    fn default_value(&self, col: &ColumnDef, params: &[Value]) -> SqlResult<Value> {
        match &col.default_expr {
            Some(def) => {
                let env = RowEnv::empty(params, &self.branch);
                coerce_column_value(self.eval_expr_full(def, &env, &CteMap::new())?, col)
            }
            None => {
                if let Some(disp) = col.type_display.as_deref()
                    && let Some(domain) = self.find_domain(disp)?
                    && !(matches!(col.data_type, DataType::Array(_))
                        && !matches!(domain.base_type, DataType::Array(_)))
                    && let Some(def) = self.domain_effective_default(&domain)?
                {
                    let env = RowEnv::empty(params, &self.branch);
                    return coerce_column_value(
                        self.eval_expr_full(&def, &env, &CteMap::new())?,
                        col,
                    );
                }
                Ok(Value::Null)
            }
        }
    }

    /// A new value for a column that is set to its default.
    fn new_default(
        &self,
        schema: &TableSchema,
        column: usize,
        params: &[Value],
    ) -> SqlResult<Value> {
        let col = &schema.columns[column];
        match self.default_sequence(schema, column)? {
            Some(seq) => coerce_column_value(Value::Int64(self.next_value(&seq)?), col),
            None => self.default_value(col, params),
        }
    }

    /// `old` with the assignments of `SET` applied.
    fn assign(
        &self,
        schema: &TableSchema,
        old: &[Value],
        assignments: &[(String, Expr)],
        env: &RowEnv<'_>,
        ctes: &CteMap,
    ) -> SqlResult<Vec<Value>> {
        let mut row = old.to_vec();
        for (name, expr) in assignments {
            let cidx = schema
                .col_index(name)
                .ok_or_else(|| SqlError::undefined_column_of(&schema.name, name))?;
            row[cidx] = match expr {
                Expr::Default => self.new_default(schema, cidx, env.params)?,
                _ => {
                    let value = self.eval_expr_full(expr, env, ctes)?;
                    coerce_column_value(value, &schema.columns[cidx])?
                }
            };
        }
        Ok(row)
    }

    /// Ultra-fast OLTP single-row PK UPDATE with PostgreSQL `READ COMMITTED` EvalPlanQual row locking!
    /// Handles `UPDATE tbl SET col = expr [, ...] WHERE pk = $n` in ~1.5 µs with zero `40001` aborts.
    fn try_fast_pk_update(
        &mut self,
        schema: &TableSchema,
        upd: &UpdateStmt,
        params: &[Value],
    ) -> SqlResult<Option<QueryResult>> {
        if self.rls_enforced(schema)? {
            return Ok(None);
        }
        if !upd.from.is_empty()
            || !schema.has_pk_row_key()
            || schema.primary_key.len() != 1
            || !schema.indexes.is_empty()
            || !schema.unique_constraints.is_empty()
            || !schema.foreign_keys.is_empty()
            || !schema.check_constraints.is_empty()
            || !upd.returning.is_empty()
            || schema.has_row_rules()
            || self.needs_ctid.get()
            || (upd.assignments.iter()).any(|(_, e)| functions::has_user_call(e))
        {
            return Ok(None);
        }
        let Some(Expr::Binary {
            left,
            op: BinaryOp::Eq,
            right,
        }) = &upd.where_clause
        else {
            return Ok(None);
        };
        let pk_idx = schema.primary_key[0];
        let pk_col = &schema.columns[pk_idx];
        let qual = upd.alias.as_deref().unwrap_or(&schema.name);
        let is_pk_ref = |e: &Expr| match e {
            Expr::Identifier(c) => c.eq_ignore_ascii_case(&pk_col.name),
            Expr::CompoundIdent(parts) if parts.len() == 2 => {
                parts[0].eq_ignore_ascii_case(qual) && parts[1].eq_ignore_ascii_case(&pk_col.name)
            }
            _ => false,
        };
        let extract_val = |e: &Expr| -> Option<Value> {
            match e {
                Expr::Literal(v) => Some(v.clone()),
                Expr::Param(n) if *n >= 1 => {
                    Some(params.get(*n - 1).cloned().unwrap_or(Value::Null))
                }
                _ => None,
            }
        };
        let pk_raw = if is_pk_ref(left) {
            extract_val(right)
        } else if is_pk_ref(right) {
            extract_val(left)
        } else {
            None
        };
        let Some(pk_raw) = pk_raw else {
            return Ok(None);
        };
        // Reject if assignment mutates the PK column (fall back to general path)
        let mut assign_cols: Vec<(usize, &Expr)> = Vec::with_capacity(upd.assignments.len());
        for (cname, expr) in &upd.assignments {
            let cidx = schema
                .col_index(cname)
                .ok_or_else(|| SqlError::undefined_column_of(&schema.name, cname))?;
            if cidx == pk_idx || matches!(expr, Expr::Default) {
                return Ok(None);
            }
            assign_cols.push((cidx, expr));
        }

        if is_rounded(&pk_raw, &pk_col.data_type) {
            return Ok(None);
        }
        let (pk_val, true) = key_bound(pk_raw, &pk_col.data_type)? else {
            return Ok(None);
        };
        if pk_val.has_other_keys() {
            return Ok(None);
        }
        let rk = match pk_val {
            Value::Int64(n) => encode_row_key_i64_stack(schema.id, n).to_vec(),
            other => {
                let rk = encode_row_key(schema.id, &[other]);
                if !self
                    .with_view(|v| odd_keys(v, &rk, ROW_PREFIX_LEN))?
                    .is_empty()
                {
                    return Ok(None);
                }
                rk
            }
        };
        let lock_key = self.scope_physical_key(&rk);

        let prefix = self.db_prefix.clone();
        self.lock_changed_tables(&prefix, &[schema.id])?;
        // Acquire per-row exclusive lock in `READ COMMITTED` or autocommit mode, then re-read
        // the latest committed version of the row (PostgreSQL EvalPlanQual)!
        if let Some(tx) = &mut self.tx {
            // A tracking transaction keeps one snapshot; staging detects a lost race instead.
            if tx.isolation == IsolationLevel::ReadCommitted
                && tx.sees_new_commits()
                && !tx.held_locks.contains_key(&lock_key)
            {
                let locker = Locker {
                    store: &self.store,
                    branch: &self.branch,
                    branch_id: self.branch_id.unwrap_or(0),
                    owner: self.lock_owner,
                    interrupt: &self.interrupt,
                    earlier: &self.earlier_locks,
                };
                let guard = locker.lock(&lock_key)?;
                tx.held_locks.insert(lock_key, guard);
                let _ = system_columns::ensure_xid(
                    &self.transaction_id,
                    &self.store,
                    self.registration.as_ref(),
                );
                // Refresh snapshot after acquiring lock so we see the commit that just released it!
                let (snap, ver) = self.store.read_branch_versioned(&self.branch)?;
                if ver != tx.cat_ver {
                    // `schema` may be out of date.
                    self.retry.set(true);
                    return Err(SqlError::serialization_failure());
                }
                let survivors =
                    tx.compute_concurrent_survivors(&self.store, &snap, &self.interrupt)?;
                let cat_ver = tx.cat_ver;
                tx.restore_snapshot_state(TxSnapshotState {
                    snapshot: Arc::new(snap),
                    cat_ver,
                    concurrent_survivors: survivors,
                });
            }
        } else if !self.statement_locks.contains_key(&lock_key) {
            self.statement_locks.clear_rows();
            let seen_ver = self.statement_snapshot()?.1;
            let guard = self.locker().lock(&lock_key)?;
            self.statement_locks.insert(lock_key, guard);
            let _ = self.xid();
            self.statement.get_mut().snapshot = None;
            if self.statement_snapshot()?.1 != seen_ver {
                // `schema` may be out of date.
                self.retry.set(true);
                return Err(SqlError::serialization_failure());
            }
        }

        let old_raw = self.with_view(|v| v.kv_get(&rk))?;
        let Some(old_raw) = old_raw else {
            return Ok(Some(affected_rows("UPDATE", 0)));
        };

        let mut new_row = schema.decode_row(&old_raw)?;
        // Fast inline evaluation for `col = col +/- $p` (zero RowEnv String allocations!)
        let mut handled_all = true;
        for &(cidx, expr) in &assign_cols {
            let col_name = &schema.columns[cidx].name;
            let fast_val = match expr {
                Expr::Binary {
                    left,
                    op: op @ (BinaryOp::Add | BinaryOp::Sub),
                    right,
                } => {
                    let lhs_is_col = matches!(left.as_ref(), Expr::Identifier(c) if c.eq_ignore_ascii_case(col_name));
                    let rhs_val = match right.as_ref() {
                        Expr::Param(n) if *n >= 1 => params.get(*n - 1),
                        Expr::Literal(v) => Some(v),
                        _ => None,
                    };
                    if lhs_is_col
                        && let (Some(Value::Int64(cur)), Some(rv)) = (new_row.get(cidx), rhs_val)
                        && let Value::Int64(delta) = *rv
                    {
                        let next = if matches!(op, BinaryOp::Add) {
                            cur.checked_add(delta)
                        } else {
                            cur.checked_sub(delta)
                        };
                        Some(Value::Int64(
                            next.ok_or_else(|| SqlError::out_of_range("bigint"))?,
                        ))
                    } else {
                        None
                    }
                }
                Expr::Param(n) if *n >= 1 => params.get(*n - 1).cloned(),
                Expr::Literal(v) => Some(v.clone()),
                _ => None,
            };
            if let Some(v) = fast_val {
                let coerced = coerce_column_value(v, &schema.columns[cidx])?;
                new_row[cidx] = coerced;
            } else {
                handled_all = false;
                break;
            }
        }
        if !handled_all {
            let old_row = schema.decode_row(&old_raw)?;
            let (types, none) = (column_types(schema), CteMap::new());
            let col_names = column_bindings(schema, qual);
            let env = RowEnv {
                col_names: &col_names,
                values: &old_row,
                types: &types,
                params,
                active_branch: &self.branch,
                outer: &[],
            };
            new_row = old_row.clone();
            let set =
                self.resolve_assignments(&upd.assignments, schema, &col_names, &types, &none)?;
            for (&(cidx, _), (_, expr)) in assign_cols.iter().zip(&set) {
                let v = coerce_column_value(
                    self.eval_expr_full(expr, &env, &CteMap::new())?,
                    &schema.columns[cidx],
                )?;
                new_row[cidx] = v;
            }
        }
        for &(cidx, _) in &assign_cols {
            let column = &schema.columns[cidx];
            if !column.nullable && new_row[cidx].is_null() {
                return Err(SqlError::not_null_violation(schema, &column.name, &new_row));
            }
        }

        let mut wb = WriteBatch::new(&self.branch).with_message("UPDATE");
        let (new_raw, _) = self.encode_updated_version(Some(&old_raw), &new_row)?;
        wb.put(rk, new_raw);
        self.commit_or_stage(wb, Effects::on(schema))?;
        Ok(Some(affected_rows("UPDATE", 1)))
    }

    fn exec_update(&mut self, upd: &UpdateStmt, params: &[Value]) -> SqlResult<QueryResult> {
        self.run_returning(&upd.returning, |s| {
            s.run_with_ctes(&upd.with, upd.recursive, params, |s, ctes| {
                s.update_with_ctes(upd, params, ctes)
            })
        })
    }

    fn update_with_ctes(
        &mut self,
        upd: &UpdateStmt,
        params: &[Value],
        ctes: &CteMap,
    ) -> SqlResult<QueryResult> {
        if has_subquery(&upd.returning) {
            self.hide_own_changes();
        }
        let schema = self.write_target(upd.schema.as_deref(), &upd.table, TriggerEvent::Update)?;
        self.lock_target_tables(&[schema.id])?;

        if ctes.is_empty()
            && let Some(qr) = self.try_fast_pk_update(&schema, upd, params)?
        {
            return Ok(qr);
        }

        let table_qual = upd.alias.as_deref().unwrap_or(&schema.name);
        let reads_target = rls::dml_reads_target_columns(
            &schema,
            table_qual,
            upd.where_clause.as_ref(),
            Some(&upd.assignments),
            &upd.returning,
            &upd.from,
            &upd.from_joins,
        );
        let rls_filter = self.rls_dml_using_predicate(
            &schema,
            table_qual,
            rls::RlsCommand::Update,
            reads_target,
        )?;

        let mut targets = self.scan_targets(
            &schema,
            upd.alias.as_deref(),
            (&upd.from, &upd.from_joins),
            upd.where_clause.as_ref(),
            rls_filter.as_ref(),
            params,
            ctes,
        )?;
        let rows = std::mem::take(&mut targets.rows);
        if !upd.from.is_empty() {
            for (_, value) in &upd.assignments {
                select::check_unambiguous(value, &targets.names)?;
            }
            check_returning(&upd.returning, &targets.names)?;
        }

        let (names, types) = (&targets.names, &targets.types);
        let table = upd.alias.as_deref().unwrap_or(&schema.name);
        let sources = (&upd.from[..], &upd.from_joins[..]);
        let assignments = self.dml_with_enum_order(
            &upd.assignments[..],
            &schema,
            &[table],
            sources,
            params,
            ctes,
        )?;
        let assignments = self.resolve_assignments(&assignments, &schema, names, types, ctes)?;
        let new_row = |s: &Self, values: &[Value]| {
            s.interrupt.tick()?;
            let env = RowEnv {
                col_names: names,
                values,
                types,
                params,
                active_branch: &s.branch,
                outer: &[],
            };
            let old_row = &values[..schema.columns.len()];
            s.assign(&schema, old_row, &assignments, &env, ctes)
        };
        // Functions come first, so that the new rows can't collide with theirs.
        let has_calls = assignments.iter().any(|(name, e)| match e {
            Expr::Default => (schema.col_index(name))
                .and_then(|c| schema.columns[c].default_expr.as_ref())
                .is_some_and(functions::has_user_call),
            e => functions::has_user_call(e),
        });
        let events = [(
            TriggerEvent::Update,
            assigned_columns(&schema, &upd.assignments),
        )];
        let triggers = self.triggers_for(&schema, &events)?;
        let mut new_rows = match has_calls || triggers.is_some() {
            true => (rows.iter())
                .map(|(_, values)| new_row(self, values))
                .collect::<SqlResult<Vec<_>>>()?
                .into_iter(),
            false => Vec::new().into_iter(),
        };
        self.end_functions_on(&schema, &rows)?;

        let rules = self.row_rules(&schema)?;
        let branch = self.branch.clone();
        let mut writes = Writes::new((&schema, &rules), params, &branch, "UPDATE");
        writes.returned = (!upd.returning.is_empty()).then(Vec::new);
        if !triggers.as_ref().is_some_and(|t| t.fires_by_row(&events)) {
            writes.enable_hnsw_batch(self, rows.len())?;
        }
        if let Some(triggers) = &triggers {
            let rows = (rows.into_iter().zip(new_rows))
                .map(|((key, values), new)| (key, values, Some(new)))
                .collect();
            writes.fired = triggers.needs_rows(&events).then(Vec::new);
            self.change_rows(&mut writes, Some(triggers), &events[0], rows)?;
        } else {
            let base = self.base_view()?;
            let mut ov = OverlayView::new(&base);
            for (key, values) in rows {
                self.interrupt.tick()?;
                let new_row = match new_rows.next() {
                    Some(row) => row,
                    None => new_row(self, &values)?,
                };
                writes.update(&mut ov, &key, values, new_row, self)?;
            }
            if !self.cascades_to_triggers(&writes)? {
                self.follow_keys(&mut ov, &mut writes)?;
            }
        }
        if triggers.is_some() || !writes.changes.is_empty() {
            self.finish_with_triggers(&mut writes)?;
        }
        let returning =
            self.dml_with_enum_order(&upd.returning[..], &schema, &[table], sources, params, ctes)?;
        let result = self.finish_writes(
            &mut writes,
            (&targets.names, &targets.types),
            &returning,
            (params, ctes),
            "UPDATE",
        )?;
        self.fire_later(&triggers, events.into(), writes.fired.take());
        Ok(result)
    }

    fn exec_delete(&mut self, del: &DeleteStmt, params: &[Value]) -> SqlResult<QueryResult> {
        self.run_returning(&del.returning, |s| {
            s.run_with_ctes(&del.with, del.recursive, params, |s, ctes| {
                s.delete_with_ctes(del, params, ctes)
            })
        })
    }

    fn delete_with_ctes(
        &mut self,
        del: &DeleteStmt,
        params: &[Value],
        ctes: &CteMap,
    ) -> SqlResult<QueryResult> {
        if has_subquery(&del.returning) {
            self.hide_own_changes();
        }
        let schema = self.write_target(del.schema.as_deref(), &del.table, TriggerEvent::Delete)?;
        self.lock_target_tables(&[schema.id])?;

        let table_qual = del.alias.as_deref().unwrap_or(&schema.name);
        let reads_target = rls::dml_reads_target_columns(
            &schema,
            table_qual,
            del.where_clause.as_ref(),
            None,
            &del.returning,
            &del.using,
            &del.using_joins,
        );
        let rls_filter = self.rls_dml_using_predicate(
            &schema,
            table_qual,
            rls::RlsCommand::Delete,
            reads_target,
        )?;

        if del.with.is_empty()
            && ctes.is_empty()
            && del.where_clause.is_none()
            && del.using.is_empty()
            && del.using_joins.is_empty()
            && del.returning.is_empty()
            && rls_filter.is_none()
            && !is_view(&schema)
            && !self.is_tracking_reads()
            && self.overlay_before().is_none()
            && self.fork.borrow().is_none()
            && !self.is_fork
            && self.trigger_depth.get() == 0
            && self
                .tx
                .as_ref()
                .is_none_or(|tx| !tx.implicit && !tx.own_statement)
            && let Some(result) = self.try_delete_all_range(&schema)?
        {
            return Ok(result);
        }

        let mut targets = self.scan_targets(
            &schema,
            del.alias.as_deref(),
            (&del.using, &del.using_joins),
            del.where_clause.as_ref(),
            rls_filter.as_ref(),
            params,
            ctes,
        )?;
        if !del.using.is_empty() {
            check_returning(&del.returning, &targets.names)?;
        }
        self.end_functions_on(&schema, &targets.rows)?;

        let events = [(TriggerEvent::Delete, Vec::new())];
        let triggers = self.triggers_for(&schema, &events)?;
        let rules = self.row_rules(&schema)?;
        let branch = self.branch.clone();
        let mut writes = Writes::new((&schema, &rules), params, &branch, "DELETE FROM");
        writes.returned = (!del.returning.is_empty()).then(Vec::new);
        let rows = std::mem::take(&mut targets.rows);
        if !triggers.as_ref().is_some_and(|t| t.fires_by_row(&events)) {
            writes.enable_hnsw_batch(self, rows.len())?;
        }
        // Delete all matching rows first, then follow foreign keys: rows of this table may
        // reference each other.
        if let Some(triggers) = &triggers {
            let rows = rows.into_iter().map(|(key, values)| (key, values, None));
            writes.fired = triggers.needs_rows(&events).then(Vec::new);
            self.change_rows(&mut writes, Some(triggers), &events[0], rows.collect())?;
        } else {
            let base = self.base_view()?;
            let mut ov = OverlayView::new(&base);
            for (key, values) in rows {
                self.interrupt.tick()?;
                writes.delete(&mut ov, key, values, self)?;
            }
            if !self.cascades_to_triggers(&writes)? {
                self.follow_keys(&mut ov, &mut writes)?;
            }
        }
        if triggers.is_some() || !writes.changes.is_empty() {
            self.finish_with_triggers(&mut writes)?;
        }
        let returning = self.dml_with_enum_order(
            &del.returning[..],
            &schema,
            &[del.alias.as_deref().unwrap_or(&schema.name)],
            (&del.using, &del.using_joins),
            params,
            ctes,
        )?;
        let result = self.finish_writes(
            &mut writes,
            (&targets.names, &targets.types),
            &returning,
            (params, ctes),
            "DELETE",
        )?;
        self.fire_later(&triggers, events.into(), writes.fired.take());
        Ok(result)
    }

    /// Fast path for top-level unqualified `DELETE FROM t` (autocommit or explicit transaction,
    /// including `DO`/`CALL` inside an explicit transaction) with > `MAX_LOCKS` rows: counts
    /// visible row keys without decoding values and deletes row/index prefixes via O(height)
    /// `KvOp::DeleteRange`, preserving MVCC conflict checks and concurrently inserted rows.
    /// Functions (in forked sessions), triggers, CTEs, and implicit/single-statement transactions
    /// (`DO`/`CALL` outside an explicit transaction, multi-statement/pipeline batches) stay on the
    /// per-key path.
    fn try_delete_all_range(&mut self, schema: &TableSchema) -> SqlResult<Option<QueryResult>> {
        if self.skip_delete_all_range.get()
            || force_per_key_delete_range()
            || self.is_as_of_pinned()
            || self.is_read_only_tx()
        {
            return Ok(None);
        }
        // HNSW and BM25 mutate shared nodes/totals on concurrent INSERTs, so range hole-punching
        // cannot preserve a concurrent INSERT on those index kinds.
        if schema
            .indexes
            .iter()
            .any(|idx| matches!(idx.method, IndexMethod::Hnsw | IndexMethod::Bm25))
        {
            return Ok(None);
        }
        // Count rows BEFORE scanning triggers or referencing child tables so small tables
        // (1..=min_rows) incur zero extra catalog work or child reads.
        let start = row_prefix(schema.id);
        let end = next_prefix(&start);
        let phys_start = self.scope_physical_key(&start);
        let phys_end = end.as_ref().map(|e| self.scope_physical_key(e));
        let count = match &self.tx {
            Some(tx) => tx.overlay.count_with(
                &tx.snapshot,
                Some(&phys_start),
                phys_end.as_deref(),
                &self.interrupt,
            )?,
            None => {
                let snap = self.statement_snapshot()?.0;
                snap.count_in_range((Some(&phys_start), phys_end.as_deref()), || {
                    self.interrupt.tick()
                })
                .map_err(|e| match e {
                    Ok(store_err) => SqlError::from(store_err),
                    Err(sql_err) => sql_err,
                })?
            }
        };
        if count > 0 && count <= delete_all_range_min_rows() {
            return Ok(None);
        }
        let events = [(TriggerEvent::Delete, Vec::new())];
        if self.triggers_for(schema, &events)?.is_some() {
            return Ok(None);
        }
        if count == 0 {
            if let Some(tx) = &self.tx {
                tx.record_range(Some(&phys_start), phys_end.as_deref());
            }
            return Ok(Some(affected_rows("DELETE", 0)));
        }
        let children = self.referencing_tables()(schema)?;
        let mut effects = Effects::on(schema);
        let mut empty_children = Vec::new();
        for child in &children {
            if child.id == schema.id {
                // Self-referential FK: a concurrent INSERT could reference a deleted row.
                return Ok(None);
            }
            // If any referencing FK is currently DEFERRED in an explicit transaction, fall back to
            // the per-key path so `ParentKeys` deferred checks and re-inserts before COMMIT match
            // PostgreSQL semantics (including when a child row exists or is inserted later).
            if self.tx.is_some()
                && child
                    .foreign_keys
                    .iter()
                    .any(|fk| fk.references(schema) && self.is_fk_deferred(child, fk))
            {
                return Ok(None);
            }
            if self.table_has_rows(child.id)? {
                return Ok(None);
            }
            effects.catalog.push(child.catalog_key());
            let decoder = RowDecoder::new(child);
            let parent_arc = Arc::new(schema.clone());
            for fk in &child.foreign_keys {
                if fk.references(schema) {
                    let ref_columns = crate::foreign_keys::referenced_columns(fk, schema)?;
                    empty_children.push(EmptyChildRef {
                        table_id: child.id,
                        decoder: decoder.clone(),
                        columns: fk.columns.clone(),
                        parent: Arc::clone(&parent_arc),
                        ref_columns,
                    });
                }
            }
        }
        let mut wb =
            WriteBatch::new(&self.branch).with_message(format!("DELETE FROM {}", schema.name));
        self.delete_table_data(&mut wb, schema)?;
        effects.rekeyed.push(schema.id);
        effects.empty_children = empty_children;
        effects.preserve_concurrent_inserts = true;
        effects.all_changes_distinct = self.has_clean_tx();
        self.commit_or_stage(wb, effects)?;
        if let Some(tx) = &self.tx {
            tx.record_range(Some(&phys_start), phys_end.as_deref());
        }
        Ok(Some(affected_rows("DELETE", count)))
    }

    /// Rows to update or delete, each followed by the first matching row of `FROM` / `USING`.
    #[allow(clippy::too_many_arguments)]
    fn scan_targets(
        &self,
        schema: &TableSchema,
        alias: Option<&str>,
        (from, joins): (&[TableFactor], &[Join]),
        where_clause: Option<&Expr>,
        rls_filter: Option<&Expr>,
        params: &[Value],
        ctes: &CteMap,
    ) -> SqlResult<Targets> {
        let table = alias.unwrap_or(&schema.name);
        let where_clause = match where_clause {
            Some(wc) => {
                let sources = (from, joins);
                Some(self.dml_with_enum_order(wc, schema, &[table], sources, params, ctes)?)
            }
            None => None,
        };
        let where_clause = where_clause.as_deref();
        let mut names = column_bindings(schema, table);
        let mut types = column_types(schema);
        // Follows the columns of the table, like in a query.
        let with_ctid = self.needs_ctid.get();
        if with_ctid {
            system_columns::bind(&mut names, &mut types, table);
        }
        let mut others = None;
        let mut other_columns = 0;
        if !from.is_empty() {
            let mut conjuncts = Vec::new();
            if let Some(wc) = where_clause {
                split_and_conjuncts(wc, &mut conjuncts);
            }
            let (from_names, from_types, rows) =
                self.scan_other_tables(&names, (from, joins), &conjuncts, params, ctes)?;
            other_columns = from_types.len();
            // The `target.a = other.b` conditions.
            let equal: Vec<(usize, usize)> = (conjuncts.iter())
                .filter_map(|c| match c {
                    Expr::Binary {
                        left,
                        op: BinaryOp::Eq,
                        right,
                    } => resolve_equi_join_cols(&names, &from_names, left, right),
                    _ => None,
                })
                .collect();
            names.extend(from_names);
            types.extend(from_types);
            others = Some((rows, equal));
        }

        let where_clause = match where_clause {
            Some(wc) => Some(self.resolve_condition(wc, "WHERE", &names, &types, ctes)?),
            None => None,
        };
        let where_clause = where_clause.as_deref();
        let by_position = self.has_positional_ctid(schema, table);
        if others.as_ref().is_some_and(|(rows, _)| rows.is_empty()) && !is_view(schema) {
            let rows = Vec::new();
            return Ok(Targets { names, types, rows });
        }
        let before = self.overlay_before();
        let mut base = self.base_view()?;
        if let (BaseSource::Tx(tx), Some(before)) = (&mut base.source, &before) {
            tx.overlay = before;
        }
        let stats_lookup = self.stats_lookup();
        let planning = Planning {
            view: &base,
            env: &RowEnv::empty(params, &self.branch),
            interrupt: &self.interrupt,
            max_lookup_cost: u64::MAX,
            known_rows: &[],
            stats: Some(&stats_lookup),
        };
        let own_where = where_clause;
        let known_where = match where_clause {
            Some(wc)
                if rls_filter.is_none() && others.is_none() && !by_position && !is_view(schema) =>
            {
                let target = Target {
                    table: schema,
                    alias,
                    names: &names,
                    types: &types,
                };
                self.run_locking_subqueries(&planning, target, wc, ctes)?;
                self.with_known_values(&planning, target, wc, ctes, true)?
            }
            _ => None,
        };
        let where_clause = known_where.as_ref().or(own_where);
        // Only for index planning on this table alone: joined tables have columns whose types
        // `condition_for_indexes` cannot see, so row evaluation must keep `where_clause`.
        let is_alone = others.is_none() && !by_position;
        let for_indexes = |c| self.condition_for_indexes((schema, table), c, params);
        let rls_for_plan = rls_filter
            .filter(|p| !rls::rls_needs_eval_row(p))
            .map(|p| self.resolve_condition(p, "POLICY", &names, &types, &CteMap::new()))
            .transpose()?;
        // When RLS is active, only leakproof user WHERE conjuncts may join the policy for index
        // planning (non-leakproof predicates stay strictly after RLS in the row loop).
        let plan_user_where = match (rls_filter, where_clause.filter(|_| is_alone)) {
            (Some(rls_p), Some(w)) => {
                let in_subquery_budget = if rls::has_in_subquery(w) {
                    self.rls_in_subquery_budget(
                        &planning,
                        schema,
                        alias,
                        rls_for_plan.as_deref(),
                        rls::rls_needs_eval_row(rls_p),
                        params,
                        &[],
                    )?
                } else {
                    None
                };
                let ctx = rls::RlsSplitCtx {
                    session: self,
                    names: &names,
                    types: &types,
                    outer: &[],
                    params,
                    ctes: Some(ctes),
                    allow_subquery_eval: true,
                    in_subquery_budget,
                };
                rls::split_where_for_rls(Some(w), &ctx)?.leakproof_user
            }
            (None, Some(w)) => Some(w.clone()),
            (_, None) => None,
        };
        let combined_plan_where =
            rls::combine_rls_and_where(rls_for_plan.map(Cow::into_owned), plan_user_where.as_ref());
        let scan_where = combined_plan_where
            .as_ref()
            .filter(|_| is_alone)
            .map(for_indexes);
        let plan = match is_view(schema) {
            true => None,
            false => {
                let plan = |wc| plan_table_scan(&planning, schema, alias, wc, &[], None);
                let found = plan(scan_where.as_deref())?;
                let own = match &known_where {
                    Some(_) => Some(plan(own_where.map(for_indexes).as_deref())?),
                    None => None,
                };
                Some(match own {
                    Some(own) if !self.is_worth_values(&planning, schema, &found, &own)? => own,
                    _ => found,
                })
            }
        };
        let known_keys = match &plan {
            Some(own) if !by_position && rls_filter.is_none() => {
                let others = others.as_ref().map(|(rows, equal)| OtherRows {
                    types: &types[types.len() - other_columns..],
                    rows,
                    equal,
                });
                let target = (schema, table);
                self.plan_known_keys(target, Some(own), where_clause, others, None, params, ctes)?
            }
            _ => None,
        };
        let by_key = match known_keys {
            Some((plan, keys)) => {
                let target = (schema, table);
                match self.rows_by_key(plan, &base, target, Some(&keys), params) {
                    Ok(rows) => Some(rows),
                    Err(e) => self.if_retry_may_help(e).map(|()| None)?,
                }
            }
            None => None,
        };
        let found = match (&by_key, &plan, scan_where.as_deref()) {
            (None, Some(ScanPlan::SeqScan { .. }), Some(wc))
                if !with_ctid && rls_filter.is_none() =>
            {
                self.scan_matching(
                    (schema, &names, &types),
                    Some(wc),
                    None,
                    None,
                    None,
                    None,
                    params,
                    ctes,
                    true,
                    0,
                )?
            }
            _ => None,
        };
        let is_checked = found.as_ref().is_some_and(|f| f.is_checked);
        let mut parts = None;
        let plan_at_most_one = plan
            .as_ref()
            .is_some_and(|p| plan_is_at_most_one_row(p, schema));
        let mut candidates = match (by_key.or(found.map(|f| f.rows)), plan) {
            (Some(rows), _) => rows,
            (None, None) => self.view_rows(schema)?,
            // Not all of the table has to fit into memory.
            (None, Some(ScanPlan::SeqScan { .. })) if others.is_none() && !base.tracks_reads() => {
                parts = Some(rows_in_parts(&base, schema, &self.interrupt));
                Vec::new()
            }
            (None, Some(plan)) => run_table_scan(
                plan,
                &base,
                schema,
                alias,
                scan_where.as_deref(),
                &[],
                params,
                &self.branch,
                &self.interrupt,
                &mut false,
            )?,
        };
        if known_where.is_some() {
            // In the order of the table, as without the index.
            candidates.sort_unstable_by(|(a, _), (b, _)| a.cmp(b));
        }
        let mut conditions: Vec<Condition> = Vec::new();
        match where_clause.filter(|_| !is_checked) {
            // Not with several tables: a compiled name is not checked for being ambiguous.
            Some(wc) if others.is_none() => {
                let mut conjuncts = Vec::new();
                split_and_conjuncts(wc, &mut conjuncts);
                conditions = self.try_compile_conditions(conjuncts, &names, params, ctes)?;
            }
            wc => conditions.extend(wc.map(|e| (None, e))),
        }
        let all_hold = |conditions: &[Condition],
                        outer_rows: Option<u64>,
                        values: &[Value]|
         -> SqlResult<bool> {
            self.interrupt.tick()?;
            let env = RowEnv {
                col_names: &names,
                values,
                types: &types,
                params,
                active_branch: &self.branch,
                outer: &[],
            };
            self.all_true_for(conditions, outer_rows, &env, ctes)
        };
        // Another part of the same statement may have been first.
        let is_unchanged = |rk: &[u8]| match (&self.tx, &before) {
            (Some(tx), Some(before)) => {
                let key = [&self.db_prefix, rk].concat();
                tx.overlay.lookup(&key) == before.lookup(&key)
            }
            _ => true,
        };

        if with_ctid {
            for (i, (rk, row)) in candidates.iter_mut().enumerate() {
                self.append_system_columns(&base, schema, rk, i, row)?;
            }
        }
        // Look up the other rows by all `target.a = other.b` conditions instead of trying each.
        let index = match &others {
            None => None,
            Some((other_rows, equal)) => {
                let add = |all, value: &Value| Ok::<u32, SqlError>(all | kinds(value.loaded()?));
                let keys = equal.iter().map(|&(own, other)| {
                    let own_kinds = candidates
                        .iter()
                        .try_fold(0, |all, (_, r)| add(all, &r[own]));
                    let other_kinds = other_rows.iter().try_fold(0, |all, r| add(all, &r[other]));
                    Ok((own, other, JoinKeys::for_kinds(own_kinds?, other_kinds?)))
                });
                RowIndex::new(keys.collect::<SqlResult<_>>()?, other_rows, &self.interrupt)?
            }
        };
        // As in `filter_rows`, if all rows are in memory anyway.
        let is_lookup = |e: &Expr| is_exists(e) || in_lookup::positive_in_subquery(e).is_some();
        let first = conditions.iter().position(|(_, e)| is_lookup(e));
        if let (None, Some(n @ 1..)) = (&parts, first)
            && rls_filter.is_none()
        {
            let rest = conditions.split_off(n);
            let mut left = Vec::new();
            for (rk, row) in candidates {
                if is_unchanged(&rk) && all_hold(&conditions, None, &row)? {
                    left.push((rk, row));
                }
            }
            (candidates, conditions) = (left, rest);
        }
        let mut subqueries = conditions.iter().filter(|(_, e)| contains_subquery(e));
        let counts = others.is_none()
            && conditions.first().is_some_and(|(_, e)| is_lookup(e))
            && subqueries.nth(1).is_none();
        let has_in = conditions
            .iter()
            .any(|(_, e)| in_lookup::positive_in_subquery(e).is_some());
        let all = match &parts {
            Some(_) if counts || has_in => self.rough_rows(schema)?,
            Some(_) => 0,
            None => candidates.len() as u64,
        };
        let outer_rows = (others.is_none() && (parts.is_none() || has_in)).then_some(all);
        let mut rows = Vec::new();
        // These have no other rows to match.
        let has_parts = parts.is_some();
        let parts = parts.into_iter().flatten().enumerate();
        let parts = parts.map(|(i, candidate)| {
            candidate.and_then(|(rk, mut row): (Vec<u8>, Vec<Value>)| {
                if with_ctid {
                    self.append_system_columns(&base, schema, &rk, i, &mut row)?;
                }
                Ok((rk, row))
            })
        });
        let never_prepare =
            plan_at_most_one || (!has_parts && candidates.len() <= rls::RLS_PREPARE_AFTER);
        let mut rls_check = rls_filter.map(|pred| {
            rls::PreparedRlsCheck::new(schema, table, pred).with_never_prepare(never_prepare)
        });
        let candidates = candidates.into_iter().map(Ok).chain(parts);
        for (i, candidate) in (0..).zip(candidates) {
            let (rk, mut row) = candidate?;
            if counts {
                self.set_current_row(i, all);
            }
            if !is_unchanged(&rk) {
                continue;
            }
            if let Some(check) = &mut rls_check
                && !check.check_row(self, &row, params)?
            {
                continue;
            }
            let Some((other_rows, _)) = &others else {
                if all_hold(&conditions, outer_rows, &row)? {
                    rows.push((rk, row));
                }
                continue;
            };
            let width = row.len();
            // Without an index, every row is worth a try.
            let hits = index.as_ref().map(|index| index.matches(&row));
            let mut found = false;
            for i in 0..hits.map_or(other_rows.len(), <[usize]>::len) {
                row.truncate(width);
                row.extend_from_slice(&other_rows[hits.map_or(i, |h| h[i])]);
                if all_hold(&conditions, None, &row)? {
                    found = true;
                    break;
                }
            }
            if found {
                rows.push((rk, row));
            }
        }
        if counts {
            self.set_current_row(0, 0);
        }
        Ok(Targets { names, types, rows })
    }

    // ---- Query Execution (OLTP Fast Path + Vectorized HTAP Path + Subqueries + Windows) ----

    fn try_fast_pk_select(
        &self,
        query: &Query,
        params: &[Value],
    ) -> SqlResult<Option<QueryResult>> {
        let SetExpr::Select(sel) = &query.body else {
            return Ok(None);
        };
        if sel.distinct
            || !sel.group_by.is_empty()
            || sel.having.is_some()
            || sel.from.len() != 1
            || !sel.joins.is_empty()
        {
            return Ok(None);
        }
        let TableFactor::Table {
            schema: None,
            name: tbl_name,
            as_of: None,
            alias,
        } = &sel.from[0]
        else {
            return Ok(None);
        };
        let Some(Expr::Binary {
            left,
            op: BinaryOp::Eq,
            right,
        }) = &sel.where_clause
        else {
            return Ok(None);
        };

        let Some(schema) = self.load_table_cached(tbl_name)? else {
            return Ok(None);
        };
        if self.rls_enforced(&schema)? {
            return Ok(None);
        }
        if schema.is_unpopulated_matview()
            || !schema.has_pk_row_key()
            || schema.primary_key.len() != 1
        {
            return Ok(None);
        }
        let pk_idx = schema.primary_key[0];
        let pk_col = &schema.columns[pk_idx];
        // Named types (e.g. enums) need validation against their labels so invalid values error (`22P02`).
        if pk_col.type_display.is_some() {
            return Ok(None);
        }
        let qual = alias.as_deref().unwrap_or(&schema.name);

        let is_pk_ref = |e: &Expr| match e {
            Expr::Identifier(c) => c.eq_ignore_ascii_case(&pk_col.name),
            Expr::CompoundIdent(parts) if parts.len() == 2 => {
                parts[0].eq_ignore_ascii_case(qual) && parts[1].eq_ignore_ascii_case(&pk_col.name)
            }
            _ => false,
        };
        let extract_val = |e: &Expr| -> Option<Value> {
            match e {
                Expr::Literal(v) => Some(v.clone()),
                Expr::Param(n) if *n >= 1 => {
                    Some(params.get(*n - 1).cloned().unwrap_or(Value::Null))
                }
                _ => None,
            }
        };

        let pk_raw = if is_pk_ref(left) {
            extract_val(right)
        } else if is_pk_ref(right) {
            extract_val(left)
        } else {
            None
        };
        let Some(pk_raw) = pk_raw else {
            return Ok(None);
        };

        // Ensure projection is simple column refs or `*`
        let mut proj_indices: Vec<(usize, String)> = Vec::with_capacity(sel.projection.len());
        for item in &sel.projection {
            match item {
                SelectItem::Wildcard => {
                    for (i, c) in schema.columns.iter().enumerate() {
                        proj_indices.push((i, c.name.clone()));
                    }
                }
                SelectItem::Expr {
                    expr: Expr::Identifier(c),
                    alias: col_alias,
                } => {
                    let Some(ci) = schema.col_index(c) else {
                        return Ok(None);
                    };
                    proj_indices.push((
                        ci,
                        col_alias
                            .clone()
                            .unwrap_or_else(|| schema.columns[ci].name.clone()),
                    ));
                }
                SelectItem::Expr {
                    expr: Expr::CompoundIdent(parts),
                    alias: col_alias,
                } if parts.len() == 2 && parts[0].eq_ignore_ascii_case(qual) => {
                    let Some(ci) = schema.col_index(&parts[1]) else {
                        return Ok(None);
                    };
                    proj_indices.push((
                        ci,
                        col_alias
                            .clone()
                            .unwrap_or_else(|| schema.columns[ci].name.clone()),
                    ));
                }
                _ => return Ok(None),
            }
        }

        if is_rounded(&pk_raw, &pk_col.data_type) {
            return Ok(None);
        }
        let (pk_val, true) = key_bound(pk_raw, &pk_col.data_type)? else {
            return Ok(None);
        };
        if pk_val.has_other_keys() {
            return Ok(None);
        }
        let is_int = matches!(pk_val, Value::Int64(_));
        let rk = encode_row_key(schema.id, &[pk_val]);
        if !is_int
            && !self
                .with_view(|v| odd_keys(v, &rk, ROW_PREFIX_LEN))?
                .is_empty()
        {
            return Ok(None);
        }
        let rk = self.scope_physical_key(&rk);
        let cols: Vec<ColumnInfo> = proj_indices
            .iter()
            .map(|(ci, cname)| ColumnInfo {
                name: cname.clone(),
                data_type: schema.columns[*ci].data_type.clone(),
                own_oid: None,
            })
            .collect();
        let decoder = RowDecoder::new(&schema);
        let decode_proj = |raw: &[u8]| -> SqlResult<Vec<Value>> {
            if proj_indices.len() == 1 {
                Ok(vec![decoder.decode_single(raw, proj_indices[0].0)?])
            } else {
                let mut mask = vec![false; schema.columns.len()];
                for (ci, _) in &proj_indices {
                    if *ci < mask.len() {
                        mask[*ci] = true;
                    }
                }
                let mut buf = vec![Value::Null; schema.columns.len()];
                let max_col = mask.iter().rposition(|&b| b).map_or(0, |i| i + 1);
                decoder.decode_into_mask(raw, &mask, max_col, &mut buf)?;
                let mut out_row = Vec::with_capacity(proj_indices.len());
                for (ci, _) in &proj_indices {
                    // Not `mem::take`: a column may be selected twice.
                    out_row.push(buf.get(*ci).cloned().unwrap_or(Value::Null));
                }
                Ok(out_row)
            }
        };
        let rows = if let Some(tx) = &self.tx {
            if let Some(raw) = tx.view().kv_get(&rk)? {
                vec![decode_proj(&raw)?]
            } else {
                Vec::new()
            }
        } else {
            let hit = self.store.get_with(&self.branch, &rk, decode_proj)?;
            // This path skips the statement snapshot, so make sure `schema` was still current.
            let used = self.statement.borrow().cat_ver;
            if used.is_some_and(|v| v != self.catalog_version()) {
                return Ok(None);
            }
            match hit {
                Some(res) => vec![res?],
                None => Vec::new(),
            }
        };
        Ok(Some(QueryResult::rows(cols, rows)))
    }

    /// Run a read-only `WITH` query.
    fn exec_cte(
        &self,
        cte: &Cte,
        q: &Query,
        recursive: bool,
        params: &[Value],
        ctes: &CteMap,
    ) -> SqlResult<QueryResult> {
        if recursive
            && let SetExpr::Union { left, right, all } = &q.body
            && set_expr_references_table(right, &cte.name)
        {
            self.exec_recursive_cte(cte, left, right, *all, q, params, ctes)
        } else {
            self.exec_query_with_ctes(q, params, ctes)
        }
    }

    #[allow(clippy::too_many_arguments)]
    fn exec_recursive_cte(
        &self,
        cte: &Cte,
        base_expr: &SetExpr,
        rec_expr: &SetExpr,
        union_all: bool,
        outer_q: &Query,
        params: &[Value],
        outer_ctes: &CteMap,
    ) -> SqlResult<QueryResult> {
        let (mut cols, base_rows) =
            self.exec_set_expr(base_expr, params, outer_ctes, &[], None, None)?;
        for (col, name) in cols.iter_mut().zip(&cte.columns) {
            col.name.clone_from(name);
        }
        let mut rec_mem = MemoryReservation::new();
        let mut seen: HashSet<GroupKey> = HashSet::new();
        let mut working: Vec<Vec<Value>> = Vec::with_capacity(base_rows.len());
        let tracking = memory::is_tracking_active();
        for r in base_rows {
            if union_all {
                rec_mem.try_grow_row(&r)?;
                working.push(r);
            } else {
                let gk = GroupKey(r.iter().map(HashableValue::from_value).collect());
                let kbytes = if tracking {
                    estimate_group_key_bytes(&gk.0) + 16
                } else {
                    0
                };
                if seen.insert(gk) {
                    if tracking {
                        rec_mem.try_grow(kbytes + estimate_row_bytes(&r))?;
                    }
                    working.push(r);
                }
            }
        }
        let mut all_rows = working.clone();
        if tracking {
            for r in &all_rows {
                rec_mem.try_grow_row(r)?;
            }
        }

        let cte_key = cte.name.to_ascii_lowercase();
        let max_iters = 10_000usize;
        let max_rows = 200_000usize;
        let mut iters = 0usize;
        let mut step_ctes = outer_ctes.clone();

        let enums = self.enums_of_cte(cte, true, outer_ctes)?;
        let result = |cols: &[ColumnInfo], rows| CteResult {
            enums: enums.clone(),
            ..CteResult::new(cols.to_vec(), rows)
        };
        step_ctes.insert(cte_key.clone(), result(&cols, Vec::new()));
        let (step_types, is_known) = self.known_types(rec_expr, &step_ctes);
        if step_types.len() != cols.len() && (is_known || !step_types.is_empty()) {
            return Err(unequal_width("UNION"));
        }
        for (i, (col, t)) in cols.iter().zip(&step_types).enumerate() {
            if let Some(t) = t
                && common_type(&col.data_type, t).as_ref() != Some(&col.data_type)
            {
                return Err(SqlError::Pg {
                    code: "42804",
                    message: format!(
                        "recursive query \"{}\" column {} has type {} in non-recursive term but type {} overall",
                        cte.name,
                        i + 1,
                        col.data_type.pg_display_name(),
                        t.pg_display_name()
                    ),
                });
            }
        }
        let wanted = |c: &ColumnInfo| (c.name.clone(), Some(c.data_type.clone()));

        while !working.is_empty() {
            self.interrupt.check()?;
            iters += 1;
            if iters > max_iters || all_rows.len() > max_rows {
                return Err(SqlError::Pg {
                    code: "54001",
                    message: format!(
                        "recursive CTE \"{}\" exceeded safety limit ({max_iters} iterations / {max_rows} rows)",
                        cte.name
                    ),
                });
            }
            step_ctes.insert(cte_key.clone(), result(&cols, working));
            // Subqueries may read the working table, which is different every time.
            self.forget_subqueries_of_cte(&cte_key);
            let (step_cols, rows) =
                self.exec_set_expr(rec_expr, params, &step_ctes, &[], None, None)?;
            if step_cols.len() != cols.len() {
                return Err(unequal_width("UNION"));
            }
            working = rows;
            settle_types(cols.iter().map(wanted).collect(), &mut working);
            if !union_all {
                let mut filtered = Vec::with_capacity(working.len());
                for r in working {
                    self.interrupt.tick()?;
                    let gk = GroupKey(r.iter().map(HashableValue::from_value).collect());
                    let kbytes = if tracking {
                        estimate_group_key_bytes(&gk.0) + 16
                    } else {
                        0
                    };
                    if seen.insert(gk) {
                        if tracking {
                            rec_mem.try_grow(kbytes)?;
                        }
                        filtered.push(r);
                    }
                }
                working = filtered;
            }
            if tracking {
                for r in &working {
                    self.interrupt.tick()?;
                    rec_mem.try_grow_row(r)?;
                }
            }
            all_rows.extend_from_slice(&working);
        }
        self.forget_subqueries_of_cte(&cte_key);

        if outer_q.order_by.is_empty() && outer_q.limit.is_none() && outer_q.offset.is_none() {
            return Ok(QueryResult::rows(cols, all_rows));
        }
        let name = "__kvist_rec_tmp";
        step_ctes.insert(name.into(), result(&cols, all_rows));
        let sorted = Query {
            with: Vec::new(),
            recursive: false,
            body: SetExpr::Select(Box::new(SelectStmt {
                distinct: false,
                distinct_on: Vec::new(),
                projection: vec![SelectItem::Wildcard],
                from: vec![TableFactor::Table {
                    schema: None,
                    name: name.into(),
                    as_of: None,
                    alias: None,
                }],
                joins: Vec::new(),
                where_clause: None,
                group_by: Vec::new(),
                group_by_distinct: false,
                having: None,
            })),
            order_by: outer_q.order_by.clone(),
            limit: outer_q.limit.clone(),
            offset: outer_q.offset.clone(),
            locking: None,
            id: QueryId::default(),
        };
        self.exec_query_body(&sorted, params, &step_ctes, None)
    }

    fn exec_query(
        &mut self,
        query: &Query,
        params: &[Value],
        offer: Option<&Offer>,
    ) -> SqlResult<QueryResult> {
        // Initialize standalone ReadSet accumulator when `SET kvist.track_reads = on` outside a tx.
        if self.tx.is_none() && self.track_reads && !is_reactive_meta_query(query) {
            let cid = self.active_commit_id()?;
            *self.last_read_set.borrow_mut() = Some(ReadSet::new(self.branch.clone(), cid));
        }

        // Zero-Alloc OLTP Compiled PK Point-Lookup Fast Path (`SELECT cols FROM tbl WHERE pk = $1`)!
        if !self.is_historical_read()
            && !self.is_tracking_reads()
            && query.with.is_empty()
            && query.locking.is_none()
            && query.order_by.is_empty()
            && query.limit.is_none()
            && query.offset.is_none()
            && self.transitions.borrow().is_empty()
            && let Some(qr) = self.try_fast_pk_select(query, params)?
        {
            return Ok(qr);
        }

        // Uniform inline `AS OF`: resolve the commit once and reuse all pinned-snapshot fast paths.
        if let Some(pinned) = self.resolve_uniform_as_of_root(query)? {
            return self.exec_query_pinned(pinned, params, offer);
        }

        if !query.with.is_empty() {
            let ctes = self.initial_ctes();
            if let Some(changed) = self.with_in_place(query, params, &ctes)? {
                return self.exec_changed(query, &changed, params, &ctes);
            }
        }
        if let Some(offer) = offer
            && let Some((first, rest)) = self.start_join_stream(query, params)?
        {
            if rest.is_some_and(|rest| offer.rest_of_join.set(rest).is_err()) {
                return Err(SqlError::internal("two joins got the same offer"));
            }
            return Ok(first);
        }
        self.run_with_ctes(&query.with, query.recursive, params, |s, ctes| {
            s.exec_query_body(query, params, ctes, offer)
        })
    }

    fn limit_and_offset(
        &self,
        query: &Query,
        params: &[Value],
        ctes: &CteMap,
    ) -> SqlResult<(Option<usize>, usize)> {
        let outer = self.outer();
        let env = RowEnv {
            outer: &outer,
            ..RowEnv::empty(params, &self.branch)
        };
        let eval = |e: &Option<Expr>, code, what: &str| -> SqlResult<Option<usize>> {
            let Some(e) = e else {
                return Ok(None);
            };
            let n = self
                .eval_expr_full(e, &env, ctes)?
                .cast_to(&DataType::Int8)?
                .as_i64()?;
            n.map(|n| {
                usize::try_from(n).map_err(|_| SqlError::Pg {
                    code,
                    message: format!("{what} must not be negative"),
                })
            })
            .transpose()
        };
        let limit = eval(&query.limit, "2201W", "LIMIT")?;
        Ok((limit, eval(&query.offset, "2201X", "OFFSET")?.unwrap_or(0)))
    }

    /// `SELECT ... FOR UPDATE`: also select the row keys, then lock these rows.
    fn exec_locking_query(
        &self,
        query: &Query,
        locking: &LockClause,
        params: &[Value],
        ctes: &CteMap,
    ) -> SqlResult<QueryResult> {
        let unsupported = |what: &str| {
            SqlError::feature_not_supported(format!("FOR UPDATE is not allowed with {what}"))
        };
        if self.is_as_of_pinned() {
            return Err(SqlError::Pg {
                code: "25006",
                message: "cannot lock rows while kvist.as_of_commit is pinned (read-only snapshot)"
                    .into(),
            });
        }
        if self.is_read_only_tx() {
            return Err(SqlError::Pg {
                code: "25006",
                message: "cannot execute SELECT FOR UPDATE in a read-only transaction".into(),
            });
        }
        let SetExpr::Select(sel) = &query.body else {
            return Err(unsupported("UNION, INTERSECT, EXCEPT or VALUES"));
        };
        let computed = |i: &SelectItem| {
            matches!(i, SelectItem::Expr { expr, .. }
                if contains_aggregate(expr) || contains_grouping(expr) || contains_window(expr))
        };
        if sel.distinct
            || !sel.group_by.is_empty()
            || sel.having.is_some()
            || sel.projection.iter().any(computed)
        {
            return Err(unsupported(
                "DISTINCT, GROUP BY, aggregates or window functions",
            ));
        }

        // Qualifier, schema, and key columns of every table to lock.
        let mut tables: Vec<(String, Arc<TableSchema>, Vec<String>)> = Vec::new();
        let of = &locking.of_tables;
        for tf in joins::tables_with_groups(&sel.from, &sel.joins) {
            let qual = match tf {
                TableFactor::Table { name, alias, .. } => alias.as_ref().or(Some(name)),
                TableFactor::Subquery { alias, .. }
                | TableFactor::GenerateSeries { alias, .. }
                | TableFactor::Unnest { alias, .. } => alias.as_ref(),
            };
            let named = |q: &String| of.iter().any(|o| o.eq_ignore_ascii_case(q));
            if !of.is_empty() && !qual.is_some_and(named) {
                continue;
            }
            match tf {
                TableFactor::Table {
                    schema: None,
                    name,
                    as_of: None,
                    ..
                } if ctes.contains_key(&name.to_ascii_lowercase()) => {
                    if !of.is_empty() {
                        return Err(unsupported("a WITH query"));
                    }
                }
                TableFactor::Table {
                    schema,
                    name,
                    as_of: None,
                    ..
                } => {
                    let table = (self.resolve_table_cached(schema.as_deref(), name)?)
                        .ok_or_else(|| unsupported("a view or system table"))?;
                    let key: Vec<String> = if table.has_implicit_rowid() {
                        vec!["ctid".into()]
                    } else {
                        (table.primary_key.iter())
                            .map(|&c| table.columns[c].name.clone())
                            .collect()
                    };
                    tables.push((qual.cloned().unwrap_or_default(), table, key));
                }
                TableFactor::GenerateSeries { .. } | TableFactor::Unnest { .. }
                    if of.is_empty() => {}
                _ => return Err(unsupported("a subquery or another time")),
            }
        }
        if let Some(o) =
            (of.iter()).find(|o| !tables.iter().any(|(q, ..)| q.eq_ignore_ascii_case(o)))
        {
            return Err(SqlError::undefined_table(o));
        }

        self.lock_read_tables(&tables, locking.wait != LockWaitPolicy::NoWait)?;
        let skip = locking.wait == LockWaitPolicy::SkipLocked;
        let (limit, offset) = self.limit_and_offset(query, params, ctes)?;
        let mut inner = query.clone();
        inner.locking = None;
        // Rows skipped by `OFFSET` are locked as well.
        let wanted = limit.map(|l| l.saturating_add(offset));
        // With `SKIP LOCKED`, the limit counts only rows that could be locked. So read more if some
        // could not, or all at once if reading again may differ.
        let in_steps = skip && tables.len() == 1 && reads_same_rows_again(query);
        let mut max_rows = wanted.filter(|_| !skip || in_steps);
        inner.offset = None;
        if let SetExpr::Select(sel) = &mut inner.body {
            for (qual, _, key) in &tables {
                for c in key {
                    sel.projection.push(SelectItem::Expr {
                        expr: Expr::CompoundIdent(vec![qual.clone(), c.clone()]),
                        alias: Some(format!("\0{qual}.{c}")),
                    });
                }
            }
        }
        let outer_needs_ctid = self.needs_ctid.get();
        let needs_ctid = outer_needs_ctid || tables.iter().any(|(_, t, _)| t.has_implicit_rowid());
        let extra: usize = tables.iter().map(|(.., key)| key.len()).sum();
        let mut read = || -> SqlResult<(QueryResult, bool)> {
            inner.limit =
                max_rows.map(|n| Expr::Literal(Value::Int64(i64::try_from(n).unwrap_or(i64::MAX))));
            let _ctid = CellGuard::set(&self.needs_ctid, needs_ctid);
            let res = self.exec_query_body(&inner, params, ctes, None)?;
            drop(_ctid);
            let may_have_more = in_steps && max_rows.is_some_and(|n| res.rows.len() >= n);
            // With so many locked, reading all at once is faster than another step.
            max_rows = (max_rows.map(|n| n.saturating_mul(4).max(16))).filter(|n| *n <= 4096);
            Ok((res, may_have_more))
        };
        let (mut res, mut may_have_more) = read()?;
        let width = res.columns.len() - extra;
        res.columns.truncate(width);

        let locker = self.locker();
        let mut locked = BTreeSet::new();
        let mut rows = Vec::new();
        let mut found = std::mem::take(&mut res.rows).into_iter();
        // The rows that were locked or skipped, if more may be read.
        let mut tried: HashSet<Vec<u8>> = HashSet::new();
        'rows: loop {
            let Some(mut row) = found.next() else {
                if !may_have_more || wanted.is_some_and(|w| rows.len() >= w) {
                    break;
                }
                let more;
                (more, may_have_more) = read()?;
                found = more.rows.into_iter();
                continue;
            };
            if wanted.is_some_and(|w| rows.len() >= w) {
                break;
            }
            let mut keys = row.split_off(width).into_iter();
            let mut taken = Vec::new();
            // Kept only if all tables of the row could be locked.
            let mut guards = LockSet::default();
            for (_, table, key) in &tables {
                let vals: Vec<Value> = keys.by_ref().take(key.len()).collect();
                if vals.iter().any(Value::is_null) {
                    continue; // the empty side of an outer join
                }
                let key = if table.has_implicit_rowid() {
                    let rowid = rowid_of_ctid(&vals[0])
                        .ok_or_else(|| SqlError::internal("row without an id"))?;
                    encode_implicit_row_key(table.id, rowid)
                } else {
                    encode_row_key(table.id, &vals)
                };
                let key = self.scope_physical_key(&key);
                if in_steps && !tried.insert(key.clone()) {
                    continue 'rows;
                }
                if !self.holds_lock(&key) && !guards.contains_key(&key) {
                    let guard = match locking.wait {
                        LockWaitPolicy::Wait => Some(locker.lock(&key)?),
                        _ => locker.try_lock(&key),
                    };
                    match guard {
                        Some(g) => {
                            guards.insert(key.clone(), g);
                        }
                        None if skip => continue 'rows,
                        None => {
                            return Err(SqlError::Pg {
                                code: "55P03",
                                message: format!(
                                    "could not obtain lock on row in relation \"{}\"",
                                    table.name
                                ),
                            });
                        }
                    }
                }
                taken.push(key);
            }
            if !guards.is_empty() {
                let _ = self.xid();
            }
            self.share_locks(&guards);
            self.pending_locks.borrow_mut().guards.extend(guards);
            locked.extend(taken);
            rows.push(row);
        }
        rows.drain(..offset.min(rows.len()));

        // The rows may have changed between reading and locking them.
        let base = match &self.tx {
            Some(tx) => Arc::clone(&tx.snapshot),
            None => self.statement_snapshot()?.0,
        };
        let head = self.store.read_branch(&self.branch)?;
        if base.commit_id() != head.commit_id() {
            for key in &locked {
                if base.get(key)? != head.get(key)? {
                    // Read again, now holding the locks.
                    let fixed_snapshot = self.tx.as_ref().is_some_and(|tx| {
                        tx.isolation != IsolationLevel::ReadCommitted || tx.track_reads
                    });
                    self.retry.set(!fixed_snapshot);
                    return Err(SqlError::serialization_failure());
                }
            }
        }
        let pending = &mut self.pending_locks.borrow_mut().rows;
        pending
            .get_or_insert_with(|| (base, BTreeSet::new()))
            .1
            .extend(locked);
        res.rows = rows;
        res.rows_affected = res.rows.len() as u64;
        res.command_tag = format!("SELECT {}", res.rows.len());
        Ok(res)
    }

    #[cold]
    #[inline(never)]
    fn exec_query_pinned(
        &mut self,
        pinned: Box<as_of::PinnedAsOf>,
        params: &[Value],
        offer: Option<&Offer>,
    ) -> SqlResult<QueryResult> {
        let as_of::PinnedAsOf { snap, query } = *pinned;
        self.with_as_of_snap_mut(snap, |s| s.exec_query(&query, params, offer))
    }

    #[cold]
    #[inline(never)]
    fn exec_query_with_ctes_pinned(
        &self,
        pinned: Box<as_of::PinnedAsOf>,
        params: &[Value],
        ctes: &CteMap,
    ) -> SqlResult<QueryResult> {
        let _guard = self.push_as_of_snap(pinned.snap);
        self.exec_query_with_ctes(&pinned.query, params, ctes)
    }

    #[cold]
    #[inline(never)]
    fn exec_query_body_pinned(
        &self,
        pinned: Box<as_of::PinnedAsOf>,
        params: &[Value],
        ctes: &CteMap,
        offer: Option<&Offer>,
    ) -> SqlResult<QueryResult> {
        let _guard = self.push_as_of_snap(pinned.snap);
        self.exec_query_body(&pinned.query, params, ctes, offer)
    }

    /// Run a query inside another one, or one from a view, with the `WITH` queries in scope.
    fn exec_query_with_ctes(
        &self,
        query: &Query,
        params: &[Value],
        ctes: &CteMap,
    ) -> SqlResult<QueryResult> {
        if let Some(pinned) = self.resolve_uniform_as_of(query, ctes, true)? {
            return self.exec_query_with_ctes_pinned(pinned, params, ctes);
        }
        if query.with.is_empty() {
            return self.exec_query_body(query, params, ctes, None);
        }
        if let Some(changed) = self.with_in_place(query, params, ctes)? {
            return self.exec_changed(query, &changed, params, ctes);
        }
        let mut ctes = ctes.clone();
        for cte in &query.with {
            let CteBody::Query(q) = &cte.body else {
                return Err(SqlError::feature_not_supported(
                    "WITH clause containing a data-modifying statement must be at the top level",
                ));
            };
            let qr = self.exec_cte(cte, q, query.recursive, params, &ctes)?;
            self.add_cte(&mut ctes, cte, query.recursive, qr)?;
            self.forget_subqueries_of_cte(&cte.name);
        }
        self.exec_query_body(query, params, &ctes, None)
    }

    fn add_cte(
        &self,
        ctes: &mut CteMap,
        cte: &Cte,
        recursive: bool,
        mut qr: QueryResult,
    ) -> SqlResult<()> {
        for (col, name) in qr.columns.iter_mut().zip(&cte.columns) {
            col.name.clone_from(name);
        }
        let cte_mem = if memory::is_tracking_active() {
            let mut m = MemoryReservation::new();
            memory::track_rows(&qr.rows, &mut m)?;
            Some(Arc::new(m))
        } else {
            None
        };
        let mut res = CteResult::new(qr.columns, qr.rows);
        res._mem = cte_mem;
        res.enums = self.enums_of_cte(cte, recursive, ctes)?;
        res.is_unreadable = match &cte.body {
            CteBody::Query(_) => false,
            CteBody::Insert(ins) => ins.returning.is_empty(),
            CteBody::Update(upd) => upd.returning.is_empty(),
            CteBody::Delete(del) => del.returning.is_empty(),
        };
        ctes.insert(cte.name.to_ascii_lowercase(), res);
        Ok(())
    }

    /// Run a query whose own `WITH` queries are in `ctes` already. An `offer` is for the table in its
    /// `FROM`.
    fn exec_query_body(
        &self,
        query: &Query,
        params: &[Value],
        ctes: &CteMap,
        offer: Option<&Offer>,
    ) -> SqlResult<QueryResult> {
        self.interrupt.check()?;
        if let Some(pinned) = self.resolve_uniform_as_of(query, ctes, false)? {
            return self.exec_query_body_pinned(pinned, params, ctes, offer);
        }
        if let Some((query, calls)) =
            functions::take_late_calls(query, |name| self.function_may_return_set(name))
        {
            let result = self.exec_query_body(&query, params, ctes, None)?;
            return self.run_late_calls(&calls, result, params, ctes);
        }
        if let Some(locking) = &query.locking {
            return self.exec_locking_query(query, locking, params, ctes);
        }
        let (lim_val, off_val) = self.limit_and_offset(query, params, ctes)?;

        let plan = OutputPlan::new(&query.body, &query.order_by)?;
        let rewritten = plan.rewrite(&query.body);
        let limit_hint =
            (lim_val.map(|l| l.saturating_add(off_val))).filter(|_| plan.distinct_on.is_empty());
        let body = rewritten.as_ref().unwrap_or(&query.body);
        let enum_keys = self.enum_sort_keys(query, &plan, ctes)?;
        if let Some(lim) = lim_val
            && matches!(&query.body, SetExpr::Union { .. })
            && enum_keys.iter().all(Option::is_none)
            && let Some(res) = self.try_exec_union_limit(
                &query.body,
                &query.order_by,
                (lim, off_val),
                params,
                ctes,
            )?
        {
            return Ok(res);
        }
        let scan_order = (plan.scan_order(&query.body, &query.order_by))
            .filter(|_| enum_keys.iter().all(Option::is_none));
        let limit_hint = limit_hint.filter(|_| scan_order.is_some());
        // Without it, the scan does not know that its order matters.
        let offer = offer.filter(|_| scan_order.is_some());
        let scan_order = scan_order.unwrap_or_default();
        if let Some(res) = self.try_exec_window_fast_paths(
            body,
            &plan,
            &query.order_by,
            &scan_order,
            &enum_keys,
            (lim_val, off_val),
            limit_hint,
            params,
            ctes,
        )? {
            return Ok(res);
        }
        let (mut cols, mut rows) =
            self.exec_set_expr(body, params, ctes, &scan_order, limit_hint, offer)?;
        let width = cols.len().saturating_sub(plan.hidden.len());
        if !cols.is_empty() {
            plan.check_width(width)?;
        }
        let key_column = |key: &SortKey| match key {
            SortKey::Column(i) => Some(*i),
            SortKey::Hidden(i) => Some(width + i),
            SortKey::Expr => None,
        };

        if !plan.sort.is_empty() {
            let bound = plan
                .distinct_on
                .is_empty()
                .then_some(lim_val.map(|lim| (lim, off_val)))
                .flatten();
            rows = self.sort_query_rows(
                rows,
                &cols,
                &plan.sort,
                &query.order_by,
                &enum_keys,
                width,
                bound,
                params,
                ctes,
            )?;
        }

        if !plan.distinct_on.is_empty() {
            let mut distinct_mem = MemoryReservation::new();
            let tracking = memory::is_tracking_active();
            let mut seen: HashSet<GroupKey> = HashSet::new();
            let keys: Vec<usize> = plan.distinct_on.iter().filter_map(key_column).collect();
            let mut kept = Vec::with_capacity(rows.len());
            for row in rows {
                self.interrupt.tick()?;
                let key: Vec<HashableValue> = keys
                    .iter()
                    .map(|&i| HashableValue::from_value(&row[i]))
                    .collect();
                let kbytes = if tracking {
                    estimate_group_key_bytes(&key) + 16
                } else {
                    0
                };
                if seen.insert(GroupKey(key)) {
                    if tracking {
                        distinct_mem.try_grow(kbytes)?;
                    }
                    kept.push(row);
                }
            }
            rows = kept;
        }
        if !plan.hidden.is_empty() {
            cols.truncate(width);
            rows.iter_mut().for_each(|row| row.truncate(width));
        }

        // Apply OFFSET & LIMIT
        if off_val > 0 {
            if off_val >= rows.len() {
                rows.clear();
            } else {
                rows.drain(0..off_val);
            }
        }
        if let Some(lim) = lim_val {
            rows.truncate(lim);
        }

        Ok(QueryResult::rows(cols, rows))
    }

    #[allow(clippy::type_complexity)]
    fn exec_set_expr(
        &self,
        body: &SetExpr,
        params: &[Value],
        ctes: &CteMap,
        order_by: &[OrderByExpr],
        limit_hint: Option<usize>,
        offer: Option<&Offer>,
    ) -> SqlResult<(Vec<ColumnInfo>, Vec<Vec<Value>>)> {
        match body {
            SetExpr::Values(vrows) => {
                let outer = self.outer();
                let env = RowEnv {
                    outer: &outer,
                    ..RowEnv::empty(params, &self.branch)
                };
                let types = self.with_types(&[], &[], ctes, |env| values_types(vrows, env))?;
                let mut vals_mem = MemoryReservation::new();
                let mut rows = Vec::with_capacity(vrows.len());
                for vr in vrows {
                    self.interrupt.tick()?;
                    let mut r = Vec::with_capacity(vr.len());
                    for (e, t) in vr.iter().zip(&types) {
                        let e = self.resolve_expr(e, &[], &[], ctes)?;
                        let v = self.eval_expr_full(&e, &env, ctes)?;
                        r.push(match t {
                            // A string next to numbers is a number, too.
                            Some(t) if matches!(v, Value::Text(_)) => v.cast_to(t)?,
                            _ => v,
                        });
                    }
                    vals_mem.try_grow_row(&r)?;
                    rows.push(r);
                }
                let names = (1..).map(|i| format!("column{i}"));
                let cols = settle_types(names.zip(types).collect(), &mut rows);
                Ok((cols, rows))
            }
            SetExpr::Union { left, right, all } => {
                if let Some(cap) = limit_hint
                    && order_by.is_empty()
                    && let Some(res) = self.try_exec_union_unordered(body, cap, params, ctes)?
                {
                    return Ok(res);
                }
                let (cols, mut rows, right) =
                    self.exec_operands("UNION", left, right, params, ctes)?;
                rows.extend(right);
                if !*all {
                    let mut set_mem = MemoryReservation::new();
                    let tracking = memory::is_tracking_active();
                    let mut seen: HashSet<GroupKey> = HashSet::new();
                    let mut kept = Vec::with_capacity(rows.len());
                    for r in rows {
                        self.interrupt.tick()?;
                        let gk = row_key(&r);
                        let kbytes = if tracking {
                            estimate_group_key_bytes(&gk.0) + 16
                        } else {
                            0
                        };
                        if seen.insert(gk) {
                            if tracking {
                                set_mem.try_grow(kbytes)?;
                            }
                            kept.push(r);
                        }
                    }
                    rows = kept;
                }
                Ok((cols, rows))
            }
            SetExpr::Intersect { left, right, all } => {
                if !*all {
                    return self.exec_set_op_distinct(false, left, right, params, ctes);
                }
                let (cols, mut rows, right) =
                    self.exec_operands("INTERSECT", left, right, params, ctes)?;
                let mut set_mem = MemoryReservation::new();
                let tracking = memory::is_tracking_active();
                let mut counts: HashMap<GroupKey, usize> = HashMap::new();
                for r in &right {
                    self.interrupt.tick()?;
                    let gk = row_key(r);
                    let kbytes = if tracking {
                        estimate_group_key_bytes(&gk.0) + 24
                    } else {
                        0
                    };
                    let entry = counts.entry(gk).or_insert(0);
                    if *entry == 0 && tracking {
                        set_mem.try_grow(kbytes)?;
                    }
                    *entry += 1;
                }
                rows.retain(|r| match counts.get_mut(&row_key(r)) {
                    Some(n) if *n > 0 => {
                        *n -= 1;
                        true
                    }
                    _ => false,
                });
                Ok((cols, rows))
            }
            SetExpr::Except { left, right, all } => {
                if !*all {
                    return self.exec_set_op_distinct(true, left, right, params, ctes);
                }
                let (cols, rows, right) =
                    self.exec_operands("EXCEPT", left, right, params, ctes)?;
                let mut set_mem = MemoryReservation::new();
                let tracking = memory::is_tracking_active();
                let mut counts: HashMap<GroupKey, usize> = HashMap::new();
                for r in &right {
                    self.interrupt.tick()?;
                    let gk = row_key(r);
                    let kbytes = if tracking {
                        estimate_group_key_bytes(&gk.0) + 24
                    } else {
                        0
                    };
                    let entry = counts.entry(gk).or_insert(0);
                    if *entry == 0 && tracking {
                        set_mem.try_grow(kbytes)?;
                    }
                    *entry += 1;
                }
                let mut kept = Vec::with_capacity(rows.len());
                for r in rows {
                    self.interrupt.tick()?;
                    let gk = row_key(&r);
                    match counts.entry(gk) {
                        Entry::Occupied(mut n) if *n.get() > 0 => {
                            *n.get_mut() -= 1;
                        }
                        _ => kept.push(r),
                    }
                }
                Ok((cols, kept))
            }
            SetExpr::Select(sel) => {
                let context = (order_by, limit_hint, offer);
                let sel = &*self.open_groups(sel, ctes);
                if kvist_store::offload_triggered() {
                    return Err(SqlError::needs_offload());
                }
                if let Some(done) = self.exec_inner_joins(body, sel, params, ctes, context) {
                    return done;
                }
                let in_order = self.keep_table_order.take();
                if let Some(found) =
                    self.exec_merged(sel, params, ctes, order_by, limit_hint, in_order)?
                {
                    return Ok(found);
                }
                let (is_sorted, prefetched) =
                    match self.first_rows_of_join(sel, params, ctes, order_by, limit_hint)? {
                        Tried::Done(columns, rows) => return Ok((columns, rows)),
                        Tried::Not {
                            is_sorted,
                            prefetched,
                        } => (is_sorted, prefetched),
                    };
                let first = FirstTable {
                    is_sorted: is_sorted || in_order,
                    rows: None,
                    prefetched,
                    rotated: None,
                };
                self.exec_select(sel, params, ctes, order_by, limit_hint, offer, first)
            }
            SetExpr::Query(q) => {
                let qr = self.exec_query_with_ctes(q, params, ctes)?;
                Ok((qr.columns, qr.rows))
            }
        }
    }

    /// Run both sides of `UNION` and the like. Returns the columns and the rows of each side, with
    /// the same types.
    #[allow(clippy::type_complexity)]
    fn exec_operands(
        &self,
        what: &str,
        left: &SetExpr,
        right: &SetExpr,
        params: &[Value],
        ctes: &CteMap,
    ) -> SqlResult<(Vec<ColumnInfo>, Vec<Vec<Value>>, Vec<Vec<Value>>)> {
        let (lcols, lrows) = self.exec_set_expr(left, params, ctes, &[], None, None)?;
        let (rcols, rrows) = self.exec_set_expr(right, params, ctes, &[], None, None)?;
        self.unify_operands(what, (left, lcols, lrows), (right, rcols, rrows), ctes)
    }

    #[allow(clippy::type_complexity)]
    fn unify_operands(
        &self,
        what: &str,
        (left, mut lcols, mut lrows): (&SetExpr, Vec<ColumnInfo>, Vec<Vec<Value>>),
        (right, rcols, mut rrows): (&SetExpr, Vec<ColumnInfo>, Vec<Vec<Value>>),
        ctes: &CteMap,
    ) -> SqlResult<(Vec<ColumnInfo>, Vec<Vec<Value>>, Vec<Vec<Value>>)> {
        if lcols.len() != rcols.len() {
            return Err(unequal_width(what));
        }
        let same_type = |(l, r): (&ColumnInfo, &ColumnInfo)| {
            l.data_type == r.data_type && l.data_type != DataType::Text
        };
        if lcols.iter().zip(&rcols).all(same_type) {
            return Ok((lcols, lrows, rrows));
        }
        let types = [(left, &lcols), (right, &rcols)].map(|(side, cols)| {
            let known = self.set_expr_types(side, ctes);
            let actual = cols.iter().map(|c| Some(c.data_type.clone()));
            (actual.enumerate())
                .map(|(i, t)| match (known.get(i), &t) {
                    // Only strings and NULL, which can still become anything.
                    (Some(None), Some(DataType::Text)) => None,
                    _ => t,
                })
                .collect::<Vec<_>>()
        });
        for (i, col) in lcols.iter_mut().enumerate() {
            let common = unify_or_fail(what, types.iter().map(|t| &t[i]))?;
            let common = common.unwrap_or(DataType::Text);
            for (rows, from) in [(&mut lrows, &types[0][i]), (&mut rrows, &types[1][i])] {
                if from.as_ref() != Some(&common) {
                    for r in rows.iter_mut() {
                        r[i] = r[i].cast_to(&common)?;
                    }
                }
            }
            col.data_type = common;
        }
        Ok((lcols, lrows, rrows))
    }

    /// Zero-copy streaming single-table vectorized aggregation (TPC-H Q1/Q6 & BI fast path!):
    /// Streams 4KB B+Tree leaf pages directly via `for_each_prefix_on`, decodes ONLY referenced
    /// columns (`RowDecoder::decode_into_mask`), filters via `CompiledExpr`, and updates accumulators in-place!
    ///
    /// This only plans it, for [`Self::run_streaming_agg`] and `EXPLAIN`. `None` if the general path
    /// has to run it.
    fn plan_streaming_agg<'a, 'outer>(
        &self,
        sel: &'a SelectStmt,
        outer: &'outer [OuterRow],
        params: &[Value],
        ctes: &CteMap,
        // Not for `EXPLAIN`, see `with_known_values`.
        run: bool,
    ) -> SqlResult<Option<(StreamingAgg<'a>, OuterReads<'outer>)>> {
        let reads = OuterReads::default();
        match self.plan_streaming_agg_inner(sel, outer, params, ctes, run, &reads)? {
            Some(agg) => Ok(Some((agg, reads))),
            None => {
                reads.not_used();
                Ok(None)
            }
        }
    }

    fn plan_streaming_agg_inner<'a, 'outer>(
        &self,
        sel: &'a SelectStmt,
        outer: &'outer [OuterRow],
        params: &[Value],
        ctes: &CteMap,
        run: bool,
        reads: &OuterReads<'outer>,
    ) -> SqlResult<Option<StreamingAgg<'a>>> {
        #[cfg(test)]
        if streaming_agg_tests::DISABLE_STREAMING_AGG.get() {
            return Ok(None);
        }
        let correlated = !outer.is_empty();
        let is_agg = has_aggregates(sel);
        let is_plain_distinct = !is_agg && sel.distinct && sel.distinct_on.is_empty();
        if correlated
            && (!run
                || !is_agg
                || !sel.group_by.is_empty()
                || sel.where_clause.is_none()
                || self.is_as_of_pinned()
                || !self.may_use_outer(outer))
        {
            return Ok(None);
        }
        if self.read_all_columns.get()
            || (!is_agg && !is_plain_distinct)
            || !sel.is_plain_group_by()
            || self.is_tracking_reads()
            || self.needs_ctid.get()
            || !sel.distinct_on.is_empty()
            || sel.from.len() != 1
            || !sel.joins.is_empty()
            || (is_plain_distinct && sel.projection.is_empty())
            || self.select_may_contain_srf(sel)
        {
            return Ok(None);
        }
        let mut has_corr_count = false;
        let mut corr_minmax_args: Vec<&Expr> = Vec::new();
        let mut check_agg_expr = |expr: &'a Expr, allow_window: bool| -> bool {
            let mut aggs = Vec::new();
            collect_aggregates(expr, &mut aggs);
            if contains_grouping(expr)
                || ((!allow_window || correlated) && contains_window(expr))
                || contains_srf(expr)
            {
                return false;
            }
            for a in &aggs {
                if takes_pairs(a, &RowEnv::empty(params, &self.branch)) {
                    return false;
                }
                if let Expr::Function {
                    name,
                    args,
                    distinct,
                    filter,
                    order_by,
                    ..
                } = a
                {
                    let l = name.to_ascii_lowercase();
                    if matches!(
                        l.as_str(),
                        "json_agg" | "jsonb_agg" | "json_object_agg" | "jsonb_object_agg"
                    ) {
                        return false;
                    }
                    if !order_by.is_empty() {
                        let ok = match l.as_str() {
                            "percentile_cont" | "percentile_disc" => {
                                !*distinct && order_by.len() == 1 && args.len() == 2
                            }
                            "string_agg" | "array_agg" => {
                                *distinct && order_by.len() == 1 && !args.is_empty()
                            }
                            _ => false,
                        };
                        if !ok {
                            return false;
                        }
                    }
                    // Correlated subqueries only use `IndexCount` or index-end `min`/`max` here.
                    if correlated {
                        match l.as_str() {
                            "count" if filter.is_none() && !*distinct => {
                                has_corr_count = true;
                            }
                            "min" | "max" if filter.is_none() && args.len() == 1 => {}
                            _ => return false,
                        }
                    }
                }
            }
            if correlated {
                fn collect_minmax_args<'e>(expr: &'e Expr, out: &mut Vec<&'e Expr>) {
                    match expr {
                        Expr::Function { name, args, .. }
                            if (name.eq_ignore_ascii_case("min")
                                || name.eq_ignore_ascii_case("max"))
                                && args.len() == 1 =>
                        {
                            out.push(&args[0]);
                        }
                        _ => select::for_each_child(expr, &mut |c| collect_minmax_args(c, out)),
                    }
                }
                collect_minmax_args(expr, &mut corr_minmax_args);
            }
            true
        };
        let mut has_windows = false;
        for item in &sel.projection {
            match item {
                SelectItem::Expr { expr, .. } => {
                    if !check_agg_expr(expr, is_agg) {
                        return Ok(None);
                    }
                    if is_agg && contains_window(expr) {
                        has_windows = true;
                    }
                    if is_plain_distinct && contains_subquery(expr) {
                        return Ok(None);
                    }
                }
                _ => return Ok(None),
            }
        }
        if let Some(h) = &sel.having
            && !check_agg_expr(h, false)
        {
            return Ok(None);
        }
        let TableFactor::Table {
            schema: of_schema,
            name: tbl_name,
            as_of: None,
            alias,
        } = &sel.from[0]
        else {
            return Ok(None);
        };
        let table = if of_schema.is_some() {
            self.plain_table(&sel.from[0], ctes)?
                .map(|(_, table)| table)
        } else if ctes.contains_key(&tbl_name.to_ascii_lowercase()) {
            None
        } else {
            self.load_table_cached(tbl_name)?
        };
        let Some(schema) = table else {
            return Ok(None);
        };
        if schema.is_unpopulated_matview() {
            return Ok(None);
        }
        // For correlated `min`/`max`, bail before RLS/AST resolution if no PK or B-Tree index
        // contains the target column (neither `IndexCount` nor `Ends` can match).
        if correlated && !corr_minmax_args.is_empty() {
            if has_corr_count {
                return Ok(None);
            }
            for arg in &corr_minmax_args {
                let Some(col) = extract_col_for_scan(arg, &schema, alias.as_deref())
                    .and_then(|n| schema.col_index(n))
                else {
                    return Ok(None);
                };
                let indexed = schema.primary_key.contains(&col)
                    || schema.indexes.iter().any(|i| {
                        i.method == IndexMethod::BTree
                            && !i.is_expression_index()
                            && i.columns.contains(&col)
                    });
                if !indexed {
                    return Ok(None);
                }
            }
        }

        let qual = alias.clone().unwrap_or_else(|| schema.name.clone());
        let rls_pred = self.rls_using_predicate(&schema, &qual, rls::RlsCommand::Select)?;
        let col_bindings: Vec<(Option<String>, String)> = schema
            .columns
            .iter()
            .map(|c| (Some(qual.clone()), c.name.clone()))
            .collect();
        let col_types: Vec<DataType> = schema.columns.iter().map(|c| c.data_type.clone()).collect();
        let view = self.base_view()?;
        let stats_lookup = self.stats_lookup();
        let planning = Planning {
            view: &view,
            env: &RowEnv::empty(params, &self.branch),
            interrupt: &self.interrupt,
            max_lookup_cost: u64::MAX,
            known_rows: &[],
            stats: Some(&stats_lookup),
        };
        // Bail out to `exec_select` -> `scan_table` if the RLS policy uses subqueries/UDFs OR if
        // any user `WHERE` conjunct is non-leakproof (preserving strict security-barrier evaluation
        // so leaky predicates like `1 / pin = 1` never run on hidden rows).
        let rls_split = if let Some(p) = &rls_pred {
            if rls::rls_needs_eval_row(p)
                || (rls::force_old_rls_eval() && sel.where_clause.is_some())
            {
                return Ok(None);
            }
            let in_subquery_budget = if run
                && sel.where_clause.as_ref().is_some_and(rls::has_in_subquery)
            {
                let empty_ctes = CteMap::new();
                let rls_res =
                    self.resolve_condition(p, "POLICY", &col_bindings, &col_types, &empty_ctes)?;
                self.rls_in_subquery_budget(
                    &planning,
                    &schema,
                    alias.as_deref(),
                    Some(&rls_res),
                    false,
                    params,
                    &[],
                )?
            } else {
                None
            };
            let ctx = rls::RlsSplitCtx {
                session: self,
                names: &col_bindings,
                types: &col_types,
                outer,
                params,
                ctes: Some(ctes),
                allow_subquery_eval: run,
                in_subquery_budget,
            };
            let split = rls::split_where_for_rls(sel.where_clause.as_ref(), &ctx)?;
            if split.has_barrier_user
                && (correlated || !run || !sel.where_clause.as_ref().is_some_and(has_real_subquery))
            {
                return Ok(None);
            }
            Some(split)
        } else {
            None
        };
        let resolved = self.resolve_select(sel, &col_bindings, &col_types, ctes)?;
        let sel = &*resolved;

        // For pure `SELECT DISTINCT e1, e2`, treat the projection expressions as the grouping keys.
        let (group_by, agg_exprs): (Vec<Expr>, Vec<Expr>) = if is_plain_distinct {
            let exprs: Vec<Expr> = sel
                .projection
                .iter()
                .filter_map(|item| match item {
                    SelectItem::Expr { expr, .. } => Some(expr.clone()),
                    _ => None,
                })
                .collect();
            (exprs, Vec::new())
        } else {
            // The general path reports errors, and knows about columns that depend on the primary key.
            let Ok(group_by) = resolve_group_by(sel, &col_bindings) else {
                return Ok(None);
            };
            let grouping = Grouping::new(&group_by, &col_bindings);
            if grouping.check_output(&sel.projection).is_err() {
                return Ok(None);
            }
            if let Some(h) = &sel.having
                && grouping.check(h).is_err()
            {
                return Ok(None);
            }
            let mut aggs = Vec::new();
            for item in &sel.projection {
                if let SelectItem::Expr { expr, .. } = item {
                    collect_aggregates(expr, &mut aggs);
                } else {
                    return Ok(None);
                }
            }
            if let Some(h) = &sel.having {
                collect_aggregates(h, &mut aggs);
            }
            (group_by, aggs)
        };
        let grouping = Grouping::new(&group_by, &col_bindings);

        let has_barrier_user = rls_split.as_ref().is_some_and(|s| s.has_barrier_user);
        let effective_user_where = match &rls_split {
            Some(split) if !split.has_barrier_user => split.leakproof_user.as_ref(),
            _ => sel.where_clause.as_ref(),
        };
        let (where_clause, plan_where, own_where_for_known, known, barrier_prefix) =
            if let Some(pred) = rls_pred.as_ref() {
                // Keep policy conjuncts strictly on the left and count them AFTER index/session
                // folding so `plan_ends` / `ordered::run` never reorder user predicates ahead of
                // the policy.
                let empty_ctes = CteMap::new();
                let rls_res =
                    self.resolve_condition(pred, "POLICY", &col_bindings, &col_types, &empty_ctes)?;
                let rls_idx = self.condition_for_indexes((&schema, &qual), &rls_res, params);
                let rls_folded = self.fold_stable_session(&rls_idx, params).into_owned();
                let prefix = rls::count_and_conjuncts(&rls_folded);
                let fold_user = |wc: &Expr| -> SqlResult<Expr> {
                    let user_res =
                        self.resolve_condition(wc, "WHERE", &col_bindings, &col_types, ctes)?;
                    let bound = if correlated {
                        Cow::Owned(bind_outer_refs(
                            &user_res,
                            &schema,
                            alias.as_deref(),
                            outer,
                            reads,
                        ))
                    } else {
                        user_res
                    };
                    let user_idx = self.condition_for_indexes((&schema, &qual), &bound, params);
                    Ok(self.fold_stable_session(&user_idx, params).into_owned())
                };
                let user_folded = effective_user_where.map(fold_user).transpose()?;
                let leakproof_folded = if has_barrier_user {
                    rls_split
                        .as_ref()
                        .and_then(|s| s.leakproof_user.as_ref())
                        .map(fold_user)
                        .transpose()?
                } else {
                    user_folded.clone()
                };
                let plan_wc =
                    rls::combine_rls_and_where(Some(rls_folded.clone()), leakproof_folded.as_ref())
                        .map(Cow::Owned);
                (
                    rls::combine_rls_and_where(Some(rls_folded), user_folded.as_ref())
                        .map(Cow::Owned),
                    plan_wc,
                    None,
                    None,
                    prefix,
                )
            } else {
                let resolved_where = match effective_user_where {
                    Some(wc) => Some(self.resolve_condition(
                        wc,
                        "WHERE",
                        &col_bindings,
                        &col_types,
                        ctes,
                    )?),
                    None => None,
                };
                let own_where = resolved_where.as_deref();
                let known = match own_where {
                    Some(wc) if !correlated && has_real_subquery(wc) => {
                        let target = Target {
                            table: &schema,
                            alias: alias.as_deref(),
                            names: &col_bindings,
                            types: &col_types,
                        };
                        self.with_known_values(&planning, target, wc, ctes, run)?
                    }
                    _ => None,
                };
                let for_indexes = |c: &Expr| -> Expr {
                    let bound = if correlated {
                        Cow::Owned(bind_outer_refs(c, &schema, alias.as_deref(), outer, reads))
                    } else {
                        Cow::Borrowed(c)
                    };
                    let c = self.condition_for_indexes((&schema, &qual), &bound, params);
                    match self.fold_stable_session(&c, params) {
                        Cow::Borrowed(_) => c.into_owned(),
                        Cow::Owned(folded) => folded,
                    }
                };
                let folded = known.as_ref().or(own_where).map(for_indexes);
                (
                    folded.clone().map(Cow::Owned),
                    folded.map(Cow::Owned),
                    resolved_where.map(Cow::into_owned),
                    known,
                    0,
                )
            };
        let filter = where_clause.as_deref();
        let plan_filter = plan_where.as_deref();
        let has_subquery = filter.is_some_and(has_real_subquery);
        // Plain `EXPLAIN` must not run subqueries.
        if has_subquery && !run {
            return Ok(None);
        }
        let alias = alias.as_deref();
        let count_only = !has_subquery
            && !has_barrier_user
            && index_count::is_count_only_agg(&schema, alias, plan_filter, &agg_exprs, &group_by);
        let mut mask = vec![false; schema.columns.len()];
        let (source, set_checks, ends) = if correlated {
            if has_subquery || has_barrier_user {
                return Ok(None);
            }
            let ic = if count_only {
                filter
                    .map(|f| index_count::plan_index_count(&planning, &schema, alias, f))
                    .transpose()?
                    .flatten()
                    .map(AggSource::IndexCount)
            } else {
                None
            };
            let ends = if ic.is_none() {
                self.plan_ends((&schema, alias), filter, barrier_prefix, &agg_exprs, None)?
            } else {
                None
            };
            (ic, None, ends)
        } else {
            let mut source =
                self.plan_agg_source(&schema, alias, plan_filter, count_only, params)?;
            let set_checks = if has_subquery {
                // Only materialize subquery sets when the non-subquery predicates still leave a large
                // table/PK-range scan. If another index or narrow PK range already found few rows
                // (e.g. `id <= 25 AND x IN (SELECT ...)`), defer to `scan_table` + `in_lookup`.
                let Some(AggSource::Scan(plan, (from, to))) = &source else {
                    return Ok(None);
                };
                let range_rows =
                    rough_size(&view, from.as_deref(), to.as_deref(), FEW_PENDING_WRITES)?;
                if range_rows < parallel_filter::MIN_ROWS {
                    return Ok(None);
                }
                let wc = filter.expect("has_subquery implies filter is Some");
                let mut conjuncts = Vec::new();
                split_and_conjuncts(wc, &mut conjuncts);
                let all = conjuncts.len();
                let ordered = self.try_compile_conditions_guarded(
                    conjuncts,
                    &col_bindings,
                    params,
                    ctes,
                    barrier_prefix,
                )?;
                let mut checks = Vec::with_capacity(all);
                for (_, c) in ordered {
                    let Some(check) = known_sets::Check::new(c, &col_bindings, params, true) else {
                        return Ok(None);
                    };
                    if check.has_exists() {
                        return Ok(None);
                    }
                    checks.push(check);
                }
                let checks = self.with_known_sets(
                    &schema,
                    checks,
                    (&col_bindings, &col_types),
                    params,
                    ctes,
                )?;
                if checks.len() < all {
                    return Ok(None);
                }
                let mut resolved_checks = Vec::with_capacity(all);
                for check in checks {
                    let Some(rc) = known_sets::ResolvedCheck::from_check(check) else {
                        return Ok(None);
                    };
                    rc.mark_columns(&col_bindings, &mut mask);
                    resolved_checks.push(rc);
                }
                // If any top-level AND conjunct is an empty positive `IN`/`= ANY` subquery and no
                // preceding conjunct can error (outside SERIALIZABLE/read-tracking so SSI ranges stay
                // exact), zero outer rows can match: short-circuit to `ScanPlan::NoRows` instead of
                // scanning the whole table just to reject every row.
                let is_serializable = (self.tx.as_ref())
                    .is_some_and(|tx| tx.isolation == IsolationLevel::Serializable);
                let empty_in_no_rows = !is_serializable
                    && !self.is_tracking_reads()
                    && resolved_checks.len() == 1
                    && matches!(
                        &resolved_checks[0],
                        known_sets::ResolvedCheck::Set {
                            negated: false,
                            known,
                        } if known.found.is_none()
                            && known.conditions.is_empty()
                            && known
                                .keys
                                .iter()
                                .all(|(c, _)| matches!(c, Some(CompiledExpr::Col(_))))
                    );
                if empty_in_no_rows {
                    source = Some(AggSource::Lookup(
                        ScanPlan::NoRows {
                            table: schema.name.clone(),
                        },
                        Expr::Literal(Value::Bool(false)),
                    ));
                } else if rls_pred.is_none() {
                    // Under RLS, leakproof `IN (SELECT ...)` subqueries were already rewritten into
                    // `plan_where` by `split_where_for_rls` and planned by `plan_agg_source` (matching
                    // `scan_table`, which also skips `plan_known_keys` when `rls_active`).
                    // Under SERIALIZABLE keep `plan_known_keys` uncapped so narrow key ranges stay
                    // narrow and never widen SSI conflict tracking to the whole table.
                    let found = if is_serializable {
                        self.plan_known_keys(
                            (&schema, &qual),
                            Some(plan),
                            filter,
                            None,
                            None,
                            params,
                            ctes,
                        )?
                    } else {
                        let caps = (
                            (range_rows / STREAMED_ROWS_PER_LOOKUP).max(FEW_LOOKUPS),
                            (range_rows / STREAMED_ROWS_PER_INDEX_ROW).max(FEW_LOOKUPS),
                        );
                        self.plan_known_keys_capped(
                            (&schema, &qual),
                            Some(plan),
                            filter,
                            caps,
                            params,
                            ctes,
                        )?
                    };
                    if let Some((key_plan, keys)) = found {
                        source = Some(AggSource::Lookup(key_plan, keys));
                    }
                }
                Some(resolved_checks)
            } else {
                None
            };
            if let Some(own) = known.as_ref().and(own_where_for_known.as_ref()).map(|c| {
                let c = self.condition_for_indexes((&schema, &qual), c, params);
                match self.fold_stable_session(&c, params) {
                    Cow::Borrowed(_) => c,
                    Cow::Owned(folded) => Cow::Owned(folded),
                }
            }) && let Some(AggSource::Scan(plan, _) | AggSource::Lookup(plan, _)) = &source
            {
                // The general path can use an index for the other conditions.
                let own = plan_table_scan(&planning, &schema, alias, Some(&own), &[], None)?;
                if !matches!(own, ScanPlan::SeqScan { .. })
                    && !self.is_worth_values(&planning, &schema, plan, &own)?
                {
                    source = None;
                }
            }
            let ends = match group_by.is_empty()
                && !has_subquery
                && !has_barrier_user
                && !matches!(source, Some(AggSource::IndexCount(_)))
            {
                true => self.plan_ends(
                    (&schema, alias),
                    plan_filter,
                    barrier_prefix,
                    &agg_exprs,
                    source.as_ref(),
                )?,
                false => None,
            };
            (source, set_checks, ends)
        };
        if source.is_none() && ends.is_none() {
            return Ok(None);
        }
        let where_c = if let Some(checks) = set_checks {
            StreamingWhere::SetChecks(checks)
        } else {
            match where_clause.as_deref() {
                Some(_) if matches!(source, Some(AggSource::IndexCount(_))) => StreamingWhere::None,
                Some(wc) => {
                    let mut conjuncts = Vec::new();
                    split_and_conjuncts(wc, &mut conjuncts);
                    let ordered = self.compile_conditions_guarded(
                        conjuncts,
                        &col_bindings,
                        params,
                        barrier_prefix,
                    );
                    let mut checks = Vec::with_capacity(ordered.len());
                    for (_, c) in &ordered {
                        let Some(check) = join_groups::row_expr(c, &col_bindings, params) else {
                            return Ok(None);
                        };
                        stream::mark_columns(&check.1, &col_bindings, &mut mask);
                        checks.push(check);
                    }
                    let all_compiled = checks.iter().all(|c| c.0.is_some());
                    // Every user conjunct here is proven leakproof (`!has_barrier_user`), and `checks`
                    // already has the RLS policy strictly on the left (`barrier_prefix`). Keeping
                    // `StreamingWhere::Compiled` preserves the compiled lone-worker fast path (#436).
                    if all_compiled
                        && let Some(combined) = checks
                            .iter()
                            .fold(None, |all, (_, c)| first_table::and(all, c.clone()))
                        && let Some(ce) = compile_expr(&combined, &col_bindings, params)
                    {
                        StreamingWhere::Compiled(ce)
                    } else {
                        StreamingWhere::Checks(checks)
                    }
                }
                None => StreamingWhere::None,
            }
        };
        let mut group_c = Vec::with_capacity(group_by.len());
        for ge in &group_by {
            let Some(c) = join_groups::row_expr(ge, &col_bindings, params) else {
                return Ok(None);
            };
            group_c.push(c);
        }
        let mut agg_args_c: Vec<Option<stream::Check>> = Vec::with_capacity(agg_exprs.len());
        let mut agg_filters_c: Vec<Option<stream::Check>> = Vec::with_capacity(agg_exprs.len());
        let empty_env = RowEnv::empty(params, &self.branch);
        for ae in &agg_exprs {
            if let Expr::Function {
                name,
                args,
                distinct,
                filter,
                order_by,
                ..
            } = ae
            {
                let arg_expr = if !order_by.is_empty() {
                    let l = name.to_ascii_lowercase();
                    let Some(expr) =
                        streaming_ordered_arg(&l, *distinct, args, order_by, &col_bindings)
                    else {
                        return Ok(None);
                    };
                    if matches!(l.as_str(), "percentile_cont" | "percentile_disc") {
                        let Some(fraction) = fraction_argument(ae) else {
                            return Ok(None);
                        };
                        let mut has_col = false;
                        for_each_column(fraction, &mut |_, _| has_col = true);
                        if has_col
                            || contains_subquery(fraction)
                            || contains_volatile(fraction)
                            || eval_expr(fraction, &empty_env).is_err()
                        {
                            return Ok(None);
                        }
                    }
                    Some(expr)
                } else {
                    args.first().filter(|e| !matches!(e, Expr::Wildcard))
                };
                match arg_expr {
                    None => agg_args_c.push(None),
                    Some(expr) => {
                        let Some(c) = join_groups::row_expr(expr, &col_bindings, params) else {
                            return Ok(None);
                        };
                        agg_args_c.push(Some(c));
                    }
                }
                match filter {
                    None => agg_filters_c.push(None),
                    Some(f) => {
                        let Some(c) = join_groups::row_expr(f, &col_bindings, params) else {
                            return Ok(None);
                        };
                        agg_filters_c.push(Some(c));
                    }
                }
            } else {
                return Ok(None);
            }
        }

        // Compute the columns of a group's first row that the select list or HAVING needs.
        let mut kept = Vec::new();
        if !group_by.is_empty() {
            let uses_whole = !is_plain_distinct
                && (grouping.may_use_whole_row(&sel.projection)
                    || sel
                        .having
                        .as_ref()
                        .is_some_and(|h| grouping.expr_may_use_whole_row(h)));
            if uses_whole {
                kept.extend(0..schema.columns.len());
            } else {
                let mut with_calls = col_bindings.clone();
                with_calls.extend((0..agg_exprs.len()).map(|i| (None, placeholder("agg", i))));
                let mut used = vec![false; with_calls.len()];
                for item in &sel.projection {
                    if let SelectItem::Expr { expr, .. } = item {
                        stream::mark_columns(
                            &rewrite_aggregates(expr, &agg_exprs),
                            &with_calls,
                            &mut used,
                        );
                    }
                }
                if let Some(h) = &sel.having {
                    stream::mark_columns(
                        &rewrite_aggregates(h, &agg_exprs),
                        &with_calls,
                        &mut used,
                    );
                }
                kept.extend((0..schema.columns.len()).filter(|c| used[*c]));
            }
        }

        // Compute exact projection-pushdown column mask!
        for gc in &group_c {
            stream::mark_columns(&gc.1, &col_bindings, &mut mask);
        }
        for ac in agg_args_c.iter().flatten() {
            stream::mark_columns(&ac.1, &col_bindings, &mut mask);
        }
        for fc in agg_filters_c.iter().flatten() {
            stream::mark_columns(&fc.1, &col_bindings, &mut mask);
        }
        for &c in &kept {
            mask[c] = true;
        }

        #[cfg(test)]
        if let Some(i) = (self.forget_column.as_ref()).and_then(|c| schema.col_index(c)) {
            mask[i] = false;
        }
        Ok(Some(StreamingAgg {
            schema,
            col_bindings,
            col_types,
            source,
            ends,
            agg_exprs,
            where_c,
            group_c,
            agg_args_c,
            agg_filters_c,
            kept,
            mask,
            is_plain_distinct,
            has_windows,
            sel: resolved,
        }))
    }

    /// Where to read the rows for aggregates that meet `filter`. `None` if the general path should.
    fn plan_agg_source(
        &self,
        table: &TableSchema,
        alias: Option<&str>,
        filter: Option<&Expr>,
        count_only: bool,
        params: &[Value],
    ) -> SqlResult<Option<AggSource>> {
        let start = row_prefix(table.id);
        let end = next_prefix(&start);
        let mut rows = (Some(start), end);
        let mut plan = ScanPlan::SeqScan {
            table: table.name.clone(),
            limit_pushdown: None,
        };
        let Some(filter) = filter else {
            return Ok(Some(AggSource::Scan(plan, rows)));
        };
        let view = self.base_view()?;
        let env = RowEnv::empty(params, &self.branch);
        let stats_lookup = self.stats_lookup();
        let planning = |max_lookup_cost| Planning {
            view: &view,
            env: &env,
            interrupt: &self.interrupt,
            max_lookup_cost,
            known_rows: &[],
            stats: Some(&stats_lookup),
        };
        if count_only
            && let Some(ic) =
                index_count::plan_index_count(&planning(u64::MAX), table, alias, filter)?
        {
            return Ok(Some(AggSource::IndexCount(ic)));
        }
        // In a transaction or at a pinned commit, the general path reads from indexes. That records
        // only what was read, so that fewer serializable transactions conflict.
        if !self.has_as_of_override() && (self.tx.is_some() || self.is_as_of_pinned()) {
            let plan = plan_table_scan(&planning(u64::MAX), table, alias, Some(filter), &[], None)?;
            let is_scan = matches!(plan, ScanPlan::SeqScan { .. });
            return Ok(is_scan.then_some(AggSource::Scan(plan, rows)));
        }
        // If a bound is no valid key, reading all rows tells what is wrong, if there are any.
        if let Some(range) = plan_primary_key_range(&planning(u64::MAX), table, alias, filter)?
            && let ScanPlan::IndexRangeScan { eq, low, high, .. } = &range
            && let Ok(keys) = index_range(table, None, eq, low, high, &env)
            && !has_odd_entries(&view, table, (None, eq), &keys, &env)?
        {
            (plan, rows) = (range, keys);
        }
        // A few rows are better looked up.
        let (from, to) = (rows.0.as_deref(), rows.1.as_deref());
        let size = rough_size(&view, from, to, FEW_PENDING_WRITES)?;
        let planning = planning((size / STREAMED_ROWS_PER_LOOKUP).max(FEW_LOOKUPS));
        let lookup = plan_table_scan(&planning, table, alias, Some(filter), &[], None)?;
        // Leave GIN / trigram index scans to the general path unless the GIN plan is selective
        // enough to fold directly in AggSource::Lookup (avoiding a second full plan_table_scan in
        // scan_table!).
        if matches!(lookup, ScanPlan::GinTrigramScan { .. }) {
            return Ok(None);
        }
        let is_cheap = || {
            estimate_cost(&planning, table, &lookup, false)
                .is_ok_and(|cost| cost <= (size / STREAMED_ROWS_PER_INDEX_ROW).max(FEW_LOOKUPS))
        };
        let is_faster = match &lookup {
            ScanPlan::KeyLookup(_) | ScanPlan::NoRows { .. } => true,
            ScanPlan::PkLookup { .. } | ScanPlan::IndexScan { .. } | ScanPlan::AnyOf(_) => {
                is_cheap()
            }
            ScanPlan::GinJsonbScan { est: Some(_), .. }
            | ScanPlan::GinTextScan { est: Some(_), .. } => {
                if !is_cheap() {
                    return Ok(None);
                }
                true
            }
            ScanPlan::GinJsonbScan { est: None, .. } | ScanPlan::GinTextScan { est: None, .. } => {
                return Ok(None);
            }
            // The estimate does not know how many keys of older versions there are.
            ScanPlan::IndexRangeScan {
                index,
                eq,
                low,
                high,
                ..
            } => {
                is_cheap() && {
                    let index = index.as_ref();
                    let keys = index_range(table, index, eq, low, high, &env)?;
                    !has_odd_entries(&view, table, (index, eq), &keys, &env)?
                }
            }
            _ => false,
        };
        Ok(Some(match is_faster {
            true => AggSource::Lookup(lookup, filter.clone()),
            false => AggSource::Scan(plan, rows),
        }))
    }

    /// Fold over the rows that `agg` reads, in the order of their keys. `fold` finds each one in
    /// what `row` returns.
    fn fold_agg_source<Acc: Send>(
        &self,
        (agg, source): (&StreamingAgg<'_>, &AggSource),
        params: &[Value],
        init: impl Fn() -> Acc + Sync,
        row: impl Fn(&mut Acc) -> &mut Vec<Value> + Sync,
        fold: impl Fn(&mut Acc) -> SqlResult<()> + Sync,
    ) -> SqlResult<Vec<Acc>> {
        let columns = Columns::new(agg.schema.id, agg.mask.clone());
        match source {
            AggSource::Scan(_, keys) => {
                let decoder = RowDecoder::new(&agg.schema);
                let max_col = agg.mask.iter().rposition(|&b| b).map_or(0, |i| i + 1);
                let has_interpreted = matches!(
                    agg.where_c,
                    StreamingWhere::Checks(_) | StreamingWhere::SetChecks(_)
                ) || agg.group_c.iter().any(|c| c.0.is_none())
                    || agg
                        .agg_args_c
                        .iter()
                        .any(|c| c.as_ref().is_some_and(|c| c.0.is_none()))
                    || agg
                        .agg_filters_c
                        .iter()
                        .any(|c| c.as_ref().is_some_and(|c| c.0.is_none()));
                if !has_interpreted {
                    self.fold_key_range(keys.clone(), Some(&columns), init, |acc, raw| {
                        decoder.decode_into_mask(raw, &agg.mask, max_col, row(acc))?;
                        fold(acc)
                    })
                } else {
                    let has_failed = std::sync::atomic::AtomicBool::new(false);
                    let fatal_error: OnceLock<SqlError> = OnceLock::new();
                    self.fold_keyed_range(
                        keys.clone(),
                        None,
                        Some(&columns),
                        parallel_filter::ROW_COST,
                        init,
                        |acc, _, raw| {
                            if has_failed.load(std::sync::atomic::Ordering::Relaxed) {
                                return Err(SqlError::internal("another thread has failed"));
                            }
                            let res = decoder
                                .decode_into_mask(raw, &agg.mask, max_col, row(acc))
                                .and_then(|()| fold(acc));
                            if let Err(e) = res {
                                has_failed.store(true, std::sync::atomic::Ordering::Relaxed);
                                if matches!(
                                    e,
                                    SqlError::ColumnNotRead { .. }
                                        | SqlError::Store(_)
                                        | SqlError::OutOfMemory(_)
                                ) {
                                    let _ = fatal_error.set(e);
                                    return Err(SqlError::internal("another thread has failed"));
                                }
                                return Err(e);
                            }
                            Ok(())
                        },
                    )
                    .map_err(|e| fatal_error.into_inner().unwrap_or(e))
                }
            }
            AggSource::Lookup(plan, filter) => {
                let view = self.base_view()?;
                let mut rows = run_table_scan(
                    plan.clone(),
                    &RowColumnsView::new(&view, &agg.schema, columns),
                    &agg.schema,
                    None,
                    Some(filter),
                    &[],
                    params,
                    &self.branch,
                    &self.interrupt,
                    &mut false,
                )?;
                rows.sort_unstable_by(|(a, _), (b, _)| a.cmp(b));
                let mut acc = init();
                for (_, found) in rows {
                    self.interrupt.tick()?;
                    *row(&mut acc) = found;
                    fold(&mut acc)?;
                }
                Ok(vec![acc])
            }
            AggSource::IndexCount(_) => unreachable!("IndexCount is counted without decoding rows"),
        }
    }

    /// True if any aggregate in `agg` can produce a different result or overflow depending on how
    /// the table is partitioned across parts (IEEE-754 float `sum`/`avg`, interval `sum`/`avg`, or
    /// untyped/mixed `sum`/`avg`). Those keep the fixed 8-part merge order regardless of load.
    fn streaming_agg_needs_fixed_parts(&self, agg: &StreamingAgg<'_>, ctes: &CteMap) -> bool {
        for (ae, ac) in agg.agg_exprs.iter().zip(agg.agg_args_c.iter()) {
            let Expr::Function { name, .. } = ae else {
                return true;
            };
            let lower = name.to_ascii_lowercase();
            if matches!(lower.as_str(), "sum" | "avg") {
                let ty = ac.as_ref().and_then(|check| {
                    self.with_types(&agg.col_bindings, &agg.col_types, ctes, |env| {
                        static_type(&check.1, env)
                    })
                });
                if !matches!(
                    ty,
                    Some(DataType::Int2 | DataType::Int4 | DataType::Int8 | DataType::Numeric)
                ) {
                    return true;
                }
            }
        }
        false
    }

    /// Like [`Self::fold_agg_source`], folding into a single accumulator when only one thread is
    /// granted and merging per-part accumulators in key order via `merge`.
    fn fold_agg_source_merged<Acc: Send>(
        &self,
        (agg, source): (&StreamingAgg<'_>, &AggSource),
        params: &[Value],
        init: impl Fn() -> Acc + Sync,
        row: impl Fn(&mut Acc) -> &mut Vec<Value> + Sync,
        fold: impl Fn(&mut Acc) -> SqlResult<()> + Sync,
        merge: impl FnMut(&mut Acc, Acc) -> SqlResult<()>,
    ) -> SqlResult<Option<Acc>> {
        let columns = Columns::new(agg.schema.id, agg.mask.clone());
        match source {
            AggSource::Scan(_, keys) => {
                let decoder = RowDecoder::new(&agg.schema);
                let max_col = agg.mask.iter().rposition(|&b| b).map_or(0, |i| i + 1);
                let has_interpreted = matches!(
                    agg.where_c,
                    StreamingWhere::Checks(_) | StreamingWhere::SetChecks(_)
                ) || agg.group_c.iter().any(|c| c.0.is_none())
                    || agg
                        .agg_args_c
                        .iter()
                        .any(|c| c.as_ref().is_some_and(|c| c.0.is_none()))
                    || agg
                        .agg_filters_c
                        .iter()
                        .any(|c| c.as_ref().is_some_and(|c| c.0.is_none()));
                if !has_interpreted {
                    self.fold_keyed_range_merged(
                        keys.clone(),
                        Some(&columns),
                        1,
                        init,
                        |acc, _, raw| {
                            decoder.decode_into_mask(raw, &agg.mask, max_col, row(acc))?;
                            fold(acc)
                        },
                        merge,
                    )
                } else {
                    let has_failed = std::sync::atomic::AtomicBool::new(false);
                    let fatal_error: OnceLock<SqlError> = OnceLock::new();
                    self.fold_keyed_range_merged(
                        keys.clone(),
                        Some(&columns),
                        parallel_filter::ROW_COST,
                        init,
                        |acc, _, raw| {
                            if has_failed.load(std::sync::atomic::Ordering::Relaxed) {
                                return Err(SqlError::internal("another thread has failed"));
                            }
                            let res = decoder
                                .decode_into_mask(raw, &agg.mask, max_col, row(acc))
                                .and_then(|()| fold(acc));
                            if let Err(e) = res {
                                has_failed.store(true, std::sync::atomic::Ordering::Relaxed);
                                if matches!(
                                    e,
                                    SqlError::ColumnNotRead { .. }
                                        | SqlError::Store(_)
                                        | SqlError::OutOfMemory(_)
                                ) {
                                    let _ = fatal_error.set(e);
                                    return Err(SqlError::internal("another thread has failed"));
                                }
                                return Err(e);
                            }
                            Ok(())
                        },
                        merge,
                    )
                    .map_err(|e| fatal_error.into_inner().unwrap_or(e))
                }
            }
            AggSource::Lookup(plan, filter) => {
                let view = self.base_view()?;
                let mut rows = run_table_scan(
                    plan.clone(),
                    &RowColumnsView::new(&view, &agg.schema, columns),
                    &agg.schema,
                    None,
                    Some(filter),
                    &[],
                    params,
                    &self.branch,
                    &self.interrupt,
                    &mut false,
                )?;
                rows.sort_unstable_by(|(a, _), (b, _)| a.cmp(b));
                let mut acc = init();
                for (_, found) in rows {
                    self.interrupt.tick()?;
                    *row(&mut acc) = found;
                    fold(&mut acc)?;
                }
                Ok(Some(acc))
            }
            AggSource::IndexCount(_) => unreachable!("IndexCount is counted without decoding rows"),
        }
    }

    /// `None` if the general path has to run it after all.
    #[allow(clippy::type_complexity)]
    fn run_streaming_agg(
        &self,
        agg: &StreamingAgg<'_>,
        outer_reads: OuterReads<'_>,
        params: &[Value],
        ctes: &CteMap,
        distinct_limit: Option<usize>,
    ) -> SqlResult<Option<(Vec<ColumnInfo>, Vec<Vec<Value>>)>> {
        let res = self.run_streaming_agg_inner(agg, params, ctes, distinct_limit)?;
        if res.is_none() {
            outer_reads.not_used();
        }
        Ok(res)
    }

    #[allow(clippy::type_complexity)]
    fn run_streaming_agg_inner(
        &self,
        agg: &StreamingAgg<'_>,
        params: &[Value],
        ctes: &CteMap,
        distinct_limit: Option<usize>,
    ) -> SqlResult<Option<(Vec<ColumnInfo>, Vec<Vec<Value>>)>> {
        let StreamingAgg {
            schema,
            sel,
            col_bindings,
            col_types,
            agg_exprs,
            where_c,
            group_c,
            agg_args_c,
            agg_filters_c,
            is_plain_distinct,
            ..
        } = agg;
        let outer = self.outer();
        let empty_env = RowEnv::empty(params, &self.branch);
        let row_env = RowEnv {
            col_names: col_bindings,
            types: col_types,
            ..empty_env
        };
        let num_cols = schema.columns.len();
        let set_checks = match where_c {
            StreamingWhere::SetChecks(checks) => Some(checks.as_slice()),
            _ => None,
        };
        let where_holds = |row: &[Value]| -> SqlResult<bool> {
            match where_c {
                StreamingWhere::None => Ok(true),
                StreamingWhere::Compiled(ce) => ce.eval_bool(row),
                StreamingWhere::Checks(checks) => {
                    for wc in checks {
                        let ok = match &wc.0 {
                            Some(compiled) => compiled.eval_bool(row)?,
                            None => {
                                join_groups::value_of(wc, row, &row_env)?.as_bool()? == Some(true)
                            }
                        };
                        if !ok {
                            return Ok(false);
                        }
                    }
                    Ok(true)
                }
                StreamingWhere::SetChecks(_) => unreachable!("SetChecks handled separately"),
            }
        };

        if group_c.is_empty() {
            // Parallel Multi-Core Global Aggregation (TPC-H Q6!): lock-free B+Tree subtrees -> register accumulators!
            let init_states: Vec<AggState> = agg_exprs
                .iter()
                .map(|ae| make_streaming_agg_state(ae, &empty_env))
                .collect();
            let agg_args_ref = agg_args_c;
            let at_ends = match &agg.ends {
                Some(ends) => self.read_ends(ends, schema, params, init_states.clone())?,
                None => None,
            };
            let states = match (at_ends, &agg.source) {
                (Some((states, seen)), _) => {
                    if !outer.is_empty() {
                        let view = self.base_view()?;
                        self.count_read(&view, schema.id, Some(seen))?;
                    }
                    states
                }
                (None, None) => return Ok(None),
                (None, Some(AggSource::IndexCount(ic))) => {
                    let mut total: i64 = 0;
                    for range in &ic.ranges {
                        let counts = if ic.est_entries < 4_096 {
                            self.fold_key_range_until_seq(
                                range.clone(),
                                None,
                                || 0i64,
                                |n, _| {
                                    *n += 1;
                                    Ok(true)
                                },
                            )?
                        } else {
                            self.fold_keyed_range(
                                range.clone(),
                                None,
                                None,
                                1,
                                || 0i64,
                                |n, _, _| {
                                    *n += 1;
                                    Ok(())
                                },
                            )?
                        };
                        total += counts.into_iter().sum::<i64>();
                    }
                    if !outer.is_empty() {
                        let view = self.base_view()?;
                        self.count_read(&view, schema.id, Some(total as usize))?;
                    }
                    let mut states = init_states;
                    for st in &mut states {
                        match st {
                            AggState::CountStar(c) => *c = total,
                            AggState::Count { count, .. } => *count = total,
                            _ => unreachable!("is_count_only_agg checked count"),
                        }
                    }
                    states
                }
                (None, Some(source)) => {
                    let has_agg_filter = agg_filters_c.iter().any(Option::is_some);
                    let track_global = memory::is_tracking_active()
                        && init_states.iter().any(AggState::grows_with_rows);
                    // Keep the common untracked closures byte-for-byte lean so LLVM inlines the
                    // hot global aggregation loop with zero extra captures or branches.
                    if !track_global {
                        // Dispatch `StreamingWhere::Compiled` directly so the hot global agg loop
                        // calls `ce.eval_bool(scratch)` with zero enum dispatch or extra captures.
                        let fold_res = if let Some(checks) = set_checks {
                            let interrupt = &self.interrupt;
                            let agg_filters_ref = agg_filters_c;
                            self.fold_agg_source(
                                (agg, source),
                                params,
                                || (row_not_loaded(schema.id, num_cols), init_states.clone()),
                                |(scratch, _)| scratch,
                                |(scratch, states)| {
                                    if !eval_set_checks(checks, scratch, &row_env, interrupt)? {
                                        return Ok(());
                                    }
                                    for ((st, ac), fc) in states
                                        .iter_mut()
                                        .zip(agg_args_ref.iter())
                                        .zip(agg_filters_ref.iter())
                                    {
                                        if let Some(f) = fc
                                            && !stream::holds(
                                                f.0.as_ref(),
                                                &f.1,
                                                scratch,
                                                &row_env,
                                            )?
                                        {
                                            continue;
                                        }
                                        match ac {
                                            None => st.update(&Value::Int64(1))?,
                                            Some(arg) => {
                                                if let Some(n) = arg
                                                    .0
                                                    .as_ref()
                                                    .and_then(|ce| ce.eval_i64(scratch))
                                                {
                                                    st.update(&Value::Int64(n))?;
                                                } else {
                                                    let v = join_groups::value_of(
                                                        arg, scratch, &row_env,
                                                    )?;
                                                    st.update(&v)?;
                                                }
                                            }
                                        }
                                    }
                                    Ok(())
                                },
                            )
                        } else if !has_agg_filter && let StreamingWhere::Compiled(ce) = where_c {
                            self.fold_agg_source(
                                (agg, source),
                                params,
                                || (row_not_loaded(schema.id, num_cols), init_states.clone()),
                                |(scratch, _)| scratch,
                                |(scratch, states)| {
                                    if !ce.eval_bool(scratch)? {
                                        return Ok(());
                                    }
                                    for (st, ac) in states.iter_mut().zip(agg_args_ref.iter()) {
                                        match ac {
                                            None => st.update(&Value::Int64(1))?,
                                            Some(arg) => {
                                                if let Some(n) = arg
                                                    .0
                                                    .as_ref()
                                                    .and_then(|ce| ce.eval_i64(scratch))
                                                {
                                                    st.update(&Value::Int64(n))?;
                                                } else {
                                                    let v = join_groups::value_of(
                                                        arg, scratch, &row_env,
                                                    )?;
                                                    st.update(&v)?;
                                                }
                                            }
                                        }
                                    }
                                    Ok(())
                                },
                            )
                        } else if !has_agg_filter {
                            self.fold_agg_source(
                                (agg, source),
                                params,
                                || (row_not_loaded(schema.id, num_cols), init_states.clone()),
                                |(scratch, _)| scratch,
                                |(scratch, states)| {
                                    if !where_holds(scratch)? {
                                        return Ok(());
                                    }
                                    for (st, ac) in states.iter_mut().zip(agg_args_ref.iter()) {
                                        match ac {
                                            None => st.update(&Value::Int64(1))?,
                                            Some(arg) => {
                                                if let Some(n) = arg
                                                    .0
                                                    .as_ref()
                                                    .and_then(|ce| ce.eval_i64(scratch))
                                                {
                                                    st.update(&Value::Int64(n))?;
                                                } else {
                                                    let v = join_groups::value_of(
                                                        arg, scratch, &row_env,
                                                    )?;
                                                    st.update(&v)?;
                                                }
                                            }
                                        }
                                    }
                                    Ok(())
                                },
                            )
                        } else {
                            let agg_filters_ref = agg_filters_c;
                            self.fold_agg_source(
                                (agg, source),
                                params,
                                || (row_not_loaded(schema.id, num_cols), init_states.clone()),
                                |(scratch, _)| scratch,
                                |(scratch, states)| {
                                    if !where_holds(scratch)? {
                                        return Ok(());
                                    }
                                    for ((st, ac), fc) in states
                                        .iter_mut()
                                        .zip(agg_args_ref.iter())
                                        .zip(agg_filters_ref.iter())
                                    {
                                        if let Some(f) = fc
                                            && !stream::holds(
                                                f.0.as_ref(),
                                                &f.1,
                                                scratch,
                                                &row_env,
                                            )?
                                        {
                                            continue;
                                        }
                                        match ac {
                                            None => st.update(&Value::Int64(1))?,
                                            Some(arg) => {
                                                if let Some(n) = arg
                                                    .0
                                                    .as_ref()
                                                    .and_then(|ce| ce.eval_i64(scratch))
                                                {
                                                    st.update(&Value::Int64(n))?;
                                                } else {
                                                    let v = join_groups::value_of(
                                                        arg, scratch, &row_env,
                                                    )?;
                                                    st.update(&v)?;
                                                }
                                            }
                                        }
                                    }
                                    Ok(())
                                },
                            )
                        };
                        let partials = match fold_res {
                            Ok(p) => p,
                            Err(e) => {
                                self.if_retry_may_help(e)?;
                                return Ok(None);
                            }
                        };
                        let mut states = init_states;
                        for (_, p_states) in partials {
                            for (dst, src) in states.iter_mut().zip(p_states) {
                                dst.merge(src)?;
                            }
                        }
                        states
                    } else {
                        struct GlobalPart {
                            scratch: Vec<Value>,
                            states: Vec<AggState>,
                            mem: MemoryReservation,
                            seen: usize,
                        }
                        let interrupt = &self.interrupt;
                        let agg_filters_ref = agg_filters_c;
                        let partials = match self.fold_agg_source(
                            (agg, source),
                            params,
                            || GlobalPart {
                                scratch: row_not_loaded(schema.id, num_cols),
                                states: init_states.clone(),
                                mem: MemoryReservation::new(),
                                seen: 0,
                            },
                            |part| &mut part.scratch,
                            |part| {
                                let passes = if let Some(checks) = set_checks {
                                    eval_set_checks(checks, &part.scratch, &row_env, interrupt)?
                                } else {
                                    where_holds(&part.scratch)?
                                };
                                if !passes {
                                    return Ok(());
                                }
                                for ((st, ac), fc) in part
                                    .states
                                    .iter_mut()
                                    .zip(agg_args_ref.iter())
                                    .zip(agg_filters_ref.iter())
                                {
                                    if let Some(f) = fc
                                        && !stream::holds(
                                            f.0.as_ref(),
                                            &f.1,
                                            &part.scratch,
                                            &row_env,
                                        )?
                                    {
                                        continue;
                                    }
                                    match ac {
                                        None => st.update(&Value::Int64(1))?,
                                        Some(arg) => {
                                            if let Some(n) = arg
                                                .0
                                                .as_ref()
                                                .and_then(|ce| ce.eval_i64(&part.scratch))
                                            {
                                                st.update(&Value::Int64(n))?;
                                            } else {
                                                let v = join_groups::value_of(
                                                    arg,
                                                    &part.scratch,
                                                    &row_env,
                                                )?;
                                                st.update(&v)?;
                                            }
                                        }
                                    }
                                }
                                part.seen += 1;
                                if part.seen <= 64 || part.seen.is_multiple_of(16) {
                                    let bytes: usize =
                                        part.states.iter().map(AggState::allocated_bytes).sum();
                                    let cur = part.mem.bytes();
                                    if bytes > cur {
                                        part.mem.try_grow(bytes - cur)?;
                                    }
                                }
                                Ok(())
                            },
                        ) {
                            Ok(p) => p,
                            // Let the sequential general path raise the exact error of the first
                            // failing row in table order (while propagating cancel/store/column bugs).
                            Err(e) => {
                                self.if_retry_may_help(e)?;
                                return Ok(None);
                            }
                        };
                        let mut states = init_states;
                        let mut merged_mem = MemoryReservation::new();
                        for part in partials {
                            for (dst, src) in states.iter_mut().zip(part.states) {
                                dst.merge(src)?;
                            }
                            drop(part.mem);
                            let bytes: usize = states.iter().map(AggState::allocated_bytes).sum();
                            let cur = merged_mem.bytes();
                            if bytes > cur {
                                merged_mem.try_grow(bytes - cur)?;
                            }
                        }
                        states
                    }
                }
            };

            let agg_results: Vec<Value> = if agg.has_windows {
                let row = vec![Value::Null; schema.columns.len()];
                let calls = (&agg_exprs[..], agg_exprs.len());
                let from = (&col_bindings[..], &col_types[..]);
                let (cols, rows) = self.rows_of_groups(
                    sel,
                    calls,
                    from,
                    None,
                    std::iter::once(Ok((row, states))),
                    params,
                    ctes,
                )?;
                #[cfg(test)]
                streaming_agg_tests::STREAMING_AGG_HITS
                    .set(streaming_agg_tests::STREAMING_AGG_HITS.get() + 1);
                return Ok(Some((cols, apply_distinct(sel, rows)?)));
            } else {
                states
                    .into_iter()
                    .map(AggState::finalize)
                    .collect::<SqlResult<_>>()?
            };
            let mut ext_names = col_bindings.clone();
            let mut ext_types = col_types.clone();
            let mut ext_vals = vec![Value::Null; schema.columns.len()];
            for (i, val) in agg_results.into_iter().enumerate() {
                let known = self.with_types(col_bindings, col_types, ctes, |env| {
                    static_type(&agg_exprs[i], env)
                });
                ext_names.push((None, placeholder("agg", i)));
                ext_types.push(known.unwrap_or_else(|| val.data_type()));
                ext_vals.push(val);
            }
            let env = RowEnv {
                col_names: &ext_names,
                values: &ext_vals,
                types: &ext_types,
                params,
                active_branch: &self.branch,
                outer: &outer,
            };
            let cols = self.select_columns(&sel.projection, col_bindings, col_types, ctes);
            if let Some(h) = &sel.having {
                let rewritten_h = rewrite_aggregates(h, agg_exprs);
                if self.eval_expr_full(&rewritten_h, &env, ctes)?.as_bool()? != Some(true) {
                    #[cfg(test)]
                    streaming_agg_tests::STREAMING_AGG_HITS
                        .set(streaming_agg_tests::STREAMING_AGG_HITS.get() + 1);
                    let mut rows = Vec::new();
                    return Ok(Some((settle_types(cols, &mut rows), rows)));
                }
            }
            let mut proj_row = Vec::with_capacity(sel.projection.len());
            for item in &sel.projection {
                if let SelectItem::Expr { expr, .. } = item {
                    let rewritten = rewrite_aggregates(expr, agg_exprs);
                    proj_row.push(self.eval_expr_full(&rewritten, &env, ctes)?);
                }
            }
            #[cfg(test)]
            streaming_agg_tests::STREAMING_AGG_HITS
                .set(streaming_agg_tests::STREAMING_AGG_HITS.get() + 1);
            let mut rows = vec![proj_row];
            let final_cols = settle_types(cols, &mut rows);
            return Ok(Some((final_cols, apply_distinct(sel, rows)?)));
        }

        let Some(source) = &agg.source else {
            return Ok(None);
        };
        // Parallel Multi-Core GROUP BY / DISTINCT streaming path using shared compact `Groups` /
        // `Totals`: stores only the `kept` columns of each group's first row and uses typed
        // zero-alloc key maps.
        let aggregates: Vec<join_groups::Aggregate> = agg_exprs
            .iter()
            .zip(agg_args_c.iter())
            .zip(agg_filters_c.iter())
            .map(|((ae, ac), fc)| {
                join_groups::streaming_aggregate_of(
                    ae,
                    ac.clone(),
                    fc.clone(),
                    col_types,
                    &empty_env,
                )
            })
            .collect();
        let kind = join_groups::KeyKind::of(group_c, col_types);
        let by = join_groups::GroupBy::Values {
            exprs: group_c.clone(),
            kept: agg.kept.clone(),
            kind,
        };
        let tracking = memory::is_tracking_active();

        let interrupt = &self.interrupt;
        let group_where_holds = |row: &[Value]| -> SqlResult<bool> {
            match where_c {
                StreamingWhere::SetChecks(checks) => {
                    eval_set_checks(checks, row, &row_env, interrupt)
                }
                _ => where_holds(row),
            }
        };

        // Early stop for `SELECT DISTINCT ... LIMIT k [OFFSET o]` without `ORDER BY`: probe the
        // first 4,096 rows sequentially and return as soon as `want` distinct groups are found.
        const DISTINCT_EARLY_MAX_WANT: usize = 256;
        const DISTINCT_EARLY_PROBE_ROWS: usize = 4_096;
        let early_groups = if *is_plain_distinct
            && let Some(want) = distinct_limit
            && want > 0
            && want <= DISTINCT_EARLY_MAX_WANT
            && let AggSource::Scan(_, keys) = source
        {
            let columns = Columns::new(schema.id, agg.mask.clone());
            let decoder = RowDecoder::new(schema);
            let max_col = agg.mask.iter().rposition(|&b| b).map_or(0, |i| i + 1);
            struct EarlyAcc {
                scratch: Vec<Value>,
                groups: join_groups::Groups,
                read: usize,
                hit_probe_cap: bool,
            }
            let mut parts = match self.fold_key_range_until_seq(
                keys.clone(),
                Some(&columns),
                || EarlyAcc {
                    scratch: row_not_loaded(schema.id, num_cols),
                    groups: join_groups::Groups::new(&by, &aggregates),
                    read: 0,
                    hit_probe_cap: false,
                },
                |acc, raw| {
                    if acc.read >= DISTINCT_EARLY_PROBE_ROWS {
                        acc.hit_probe_cap = true;
                        return Ok(false);
                    }
                    acc.read += 1;
                    decoder.decode_into_mask(raw, &agg.mask, max_col, &mut acc.scratch)?;
                    if !group_where_holds(&acc.scratch)? {
                        return Ok(true);
                    }
                    acc.groups
                        .find_row(&by, &aggregates, &acc.scratch, &row_env)?;
                    Ok(acc.groups.len < want)
                },
            ) {
                Ok(p) => p,
                Err(e) => {
                    self.if_retry_may_help(e)?;
                    return Ok(None);
                }
            };
            match parts.pop() {
                Some(acc) if acc.groups.len >= want || !acc.hit_probe_cap => Some(acc.groups),
                None => Some(join_groups::Groups::new(&by, &aggregates)),
                _ => None,
            }
        } else {
            None
        };

        let fixed_parts = self.streaming_agg_needs_fixed_parts(agg, ctes);
        let (mut groups, _merged_mem) = if let Some(found) = early_groups {
            if tracking {
                let mut mem = join_groups::GroupMemory::new();
                found.sync_group_memory(&mut mem)?;
                (found, Some(mem))
            } else {
                (found, None)
            }
        } else if !tracking {
            struct PartAcc {
                scratch: Vec<Value>,
                groups: join_groups::Groups,
            }
            if !fixed_parts {
                let groups = match self.fold_agg_source_merged(
                    (agg, source),
                    params,
                    || PartAcc {
                        scratch: row_not_loaded(schema.id, num_cols),
                        groups: join_groups::Groups::new(&by, &aggregates),
                    },
                    |acc| &mut acc.scratch,
                    |acc| {
                        if !group_where_holds(&acc.scratch)? {
                            return Ok(());
                        }
                        let group =
                            acc.groups
                                .find_row(&by, &aggregates, &acc.scratch, &row_env)?;
                        acc.groups
                            .add_row(group, &aggregates, &acc.scratch, &row_env)
                    },
                    |dst, src| dst.groups.merge(src.groups, &aggregates, interrupt, false),
                ) {
                    Ok(Some(acc)) => acc.groups,
                    Ok(None) => join_groups::Groups::new(&by, &aggregates),
                    Err(e) => {
                        self.if_retry_may_help(e)?;
                        return Ok(None);
                    }
                };
                (groups, None)
            } else {
                let partial_accs = match self.fold_agg_source(
                    (agg, source),
                    params,
                    || PartAcc {
                        scratch: row_not_loaded(schema.id, num_cols),
                        groups: join_groups::Groups::new(&by, &aggregates),
                    },
                    |acc| &mut acc.scratch,
                    |acc| {
                        if !group_where_holds(&acc.scratch)? {
                            return Ok(());
                        }
                        let group =
                            acc.groups
                                .find_row(&by, &aggregates, &acc.scratch, &row_env)?;
                        acc.groups
                            .add_row(group, &aggregates, &acc.scratch, &row_env)
                    },
                ) {
                    Ok(p) => p,
                    Err(e) => {
                        self.if_retry_may_help(e)?;
                        return Ok(None);
                    }
                };

                // Merge parts in table key order so discovery order and float sums stay deterministic.
                let mut parts = partial_accs.into_iter();
                let mut groups = match parts.next() {
                    Some(first) => first.groups,
                    None => join_groups::Groups::new(&by, &aggregates),
                };
                for part in parts {
                    groups.merge(part.groups, &aggregates, &self.interrupt, false)?;
                }
                (groups, None)
            }
        } else {
            struct PartAcc {
                scratch: Vec<Value>,
                groups: join_groups::Groups,
                mem: join_groups::GroupMemory,
            }
            if !fixed_parts {
                match self.fold_agg_source_merged(
                    (agg, source),
                    params,
                    || PartAcc {
                        scratch: row_not_loaded(schema.id, num_cols),
                        groups: join_groups::Groups::new(&by, &aggregates),
                        mem: join_groups::GroupMemory::new(),
                    },
                    |acc| &mut acc.scratch,
                    |acc| {
                        if !group_where_holds(&acc.scratch)? {
                            return Ok(());
                        }
                        let group = acc.groups.find_row_tracked(
                            &by,
                            &aggregates,
                            &acc.scratch,
                            &row_env,
                            &mut acc.mem,
                        )?;
                        acc.groups.add_row_tracked(
                            group,
                            &aggregates,
                            &acc.scratch,
                            &row_env,
                            &mut acc.mem,
                        )
                    },
                    |dst, src| {
                        let PartAcc {
                            groups: src_groups,
                            mem: src_mem,
                            ..
                        } = src;
                        dst.groups
                            .merge(src_groups, &aggregates, interrupt, false)?;
                        drop(src_mem);
                        dst.groups.sync_group_memory(&mut dst.mem)
                    },
                ) {
                    Ok(Some(mut acc)) => {
                        acc.groups.sync_group_memory(&mut acc.mem)?;
                        (acc.groups, Some(acc.mem))
                    }
                    Ok(None) => (join_groups::Groups::new(&by, &aggregates), None),
                    Err(e) => {
                        self.if_retry_may_help(e)?;
                        return Ok(None);
                    }
                }
            } else {
                let partial_accs = match self.fold_agg_source(
                    (agg, source),
                    params,
                    || PartAcc {
                        scratch: row_not_loaded(schema.id, num_cols),
                        groups: join_groups::Groups::new(&by, &aggregates),
                        mem: join_groups::GroupMemory::new(),
                    },
                    |acc| &mut acc.scratch,
                    |acc| {
                        if !group_where_holds(&acc.scratch)? {
                            return Ok(());
                        }
                        let group = acc.groups.find_row_tracked(
                            &by,
                            &aggregates,
                            &acc.scratch,
                            &row_env,
                            &mut acc.mem,
                        )?;
                        acc.groups.add_row_tracked(
                            group,
                            &aggregates,
                            &acc.scratch,
                            &row_env,
                            &mut acc.mem,
                        )
                    },
                ) {
                    Ok(p) => p,
                    Err(e) => {
                        self.if_retry_may_help(e)?;
                        return Ok(None);
                    }
                };

                // Merge parts in table key order so discovery order and float sums stay deterministic.
                let mut parts = partial_accs.into_iter();
                let (mut groups, mut merged_mem) = match parts.next() {
                    Some(mut first) => {
                        first.groups.sync_group_memory(&mut first.mem)?;
                        (first.groups, first.mem)
                    }
                    None => (
                        join_groups::Groups::new(&by, &aggregates),
                        join_groups::GroupMemory::new(),
                    ),
                };
                for part in parts {
                    let PartAcc {
                        groups: part_groups,
                        mem: part_mem,
                        ..
                    } = part;
                    groups.merge(part_groups, &aggregates, &self.interrupt, false)?;
                    drop(part_mem);
                    groups.sync_group_memory(&mut merged_mem)?;
                }
                (groups, Some(merged_mem))
            }
        };

        if agg.has_windows {
            let mut values = groups.take_values().into_iter();
            let width = agg.kept.len();
            let rows = (0..groups.len).map(|group| {
                let row: Vec<Value> = values.by_ref().take(width).collect();
                let states = groups
                    .totals
                    .iter_mut()
                    .zip(agg_exprs.iter())
                    .map(|(totals, call)| totals.take(group, call))
                    .collect();
                Ok((row, states))
            });
            let calls = (&agg_exprs[..], agg_exprs.len());
            let from = (&col_bindings[..], &col_types[..]);
            let (cols, rows) =
                self.rows_of_groups(sel, calls, from, Some(&agg.kept), rows, params, ctes)?;
            #[cfg(test)]
            streaming_agg_tests::STREAMING_AGG_HITS
                .set(streaming_agg_tests::STREAMING_AGG_HITS.get() + 1);
            return Ok(Some((cols, apply_distinct(sel, rows)?)));
        }

        let items: Vec<Expr> = (sel.projection.iter())
            .filter_map(|item| match item {
                SelectItem::Expr { expr, .. } => Some(rewrite_aggregates(expr, agg_exprs)),
                _ => None,
            })
            .collect();
        let kept = &agg.kept;
        let width = kept.len();
        let mut ext_names: Vec<(Option<String>, String)> =
            Vec::with_capacity(width + agg_exprs.len());
        let mut ext_types: Vec<DataType> = Vec::with_capacity(width + agg_exprs.len());
        for &c in kept {
            ext_names.push(col_bindings[c].clone());
            ext_types.push(col_types[c].clone());
        }
        for (i, ae) in agg_exprs.iter().enumerate() {
            let known = self.with_types(col_bindings, col_types, ctes, |env| static_type(ae, env));
            ext_names.push((None, placeholder("agg", i)));
            ext_types.push(known.unwrap_or(DataType::Text));
        }
        let direct_cols: Vec<Option<usize>> = items
            .iter()
            .map(|item| match compile_expr(item, &ext_names, params) {
                Some(CompiledExpr::Col(idx)) => Some(idx),
                _ => None,
            })
            .collect();
        let all_direct = direct_cols.iter().all(Option::is_some);
        let mut ref_counts = vec![0usize; ext_names.len()];
        if all_direct {
            for idx in direct_cols.iter().flatten() {
                ref_counts[*idx] += 1;
            }
        }

        let mut values = groups.take_values();
        let project_group = |ext_vals: &mut [Value]| -> SqlResult<Vec<Value>> {
            if all_direct {
                Ok(direct_cols
                    .iter()
                    .map(|idx| {
                        let i = idx.unwrap();
                        if ref_counts[i] == 1 {
                            std::mem::replace(&mut ext_vals[i], Value::Null)
                        } else {
                            ext_vals[i].clone()
                        }
                    })
                    .collect())
            } else {
                let env = RowEnv {
                    col_names: &ext_names,
                    values: ext_vals,
                    types: &ext_types,
                    params,
                    active_branch: &self.branch,
                    outer: &outer,
                };
                items
                    .iter()
                    .zip(&direct_cols)
                    .map(|(item, direct)| match direct {
                        Some(idx) => Ok(ext_vals[*idx].clone()),
                        None => self.eval_expr_full(item, &env, ctes),
                    })
                    .collect()
            }
        };

        let mut out_rows = if let Some(h) = &sel.having {
            // Evaluate `HAVING` across all groups before projecting any passing group, matching
            // `rows_of_groups` error ordering exactly while keeping only passing group numbers.
            let rewritten_h = rewrite_aggregates(h, agg_exprs);
            let compiled_h = compile_expr(&rewritten_h, &ext_names, params)
                .filter(|_| stream::only_needs_row(&rewritten_h));
            let mut ext_vals = vec![Value::Null; ext_names.len()];
            let mut passed: Vec<u32> = Vec::new();
            for group in 0..groups.len {
                self.interrupt.tick()?;
                let base = group * width;
                for k in 0..width {
                    std::mem::swap(&mut values[base + k], &mut ext_vals[k]);
                }
                for (i, (totals, call)) in groups.totals.iter().zip(agg_exprs.iter()).enumerate() {
                    ext_vals[width + i] = totals.peek(group, call)?;
                }
                let ok = match &compiled_h {
                    Some(c) => c.eval_bool(&ext_vals)?,
                    None => {
                        let env = RowEnv {
                            col_names: &ext_names,
                            values: &ext_vals,
                            types: &ext_types,
                            params,
                            active_branch: &self.branch,
                            outer: &outer,
                        };
                        self.eval_expr_full(&rewritten_h, &env, ctes)?.as_bool()? == Some(true)
                    }
                };
                for k in 0..width {
                    std::mem::swap(&mut values[base + k], &mut ext_vals[k]);
                }
                if ok {
                    passed.push(group as u32);
                }
            }
            let mut rows = Vec::with_capacity(passed.len());
            for group in passed {
                self.interrupt.tick()?;
                let group = group as usize;
                let base = group * width;
                for k in 0..width {
                    ext_vals[k] = std::mem::replace(&mut values[base + k], Value::Null);
                }
                for (i, (totals, call)) in
                    groups.totals.iter_mut().zip(agg_exprs.iter()).enumerate()
                {
                    ext_vals[width + i] = totals.take(group, call).finalize()?;
                }
                rows.push(project_group(&mut ext_vals)?);
            }
            rows
        } else {
            let mut values = values.into_iter();
            let mut ext_vals = Vec::with_capacity(ext_names.len());
            let mut rows = Vec::with_capacity(groups.len);
            for group in 0..groups.len {
                self.interrupt.tick()?;
                ext_vals.clear();
                ext_vals.extend(values.by_ref().take(width));
                for (totals, call) in groups.totals.iter_mut().zip(agg_exprs.iter()) {
                    ext_vals.push(totals.take(group, call).finalize()?);
                }
                rows.push(project_group(&mut ext_vals)?);
            }
            rows
        };
        let cols = self.select_columns(&sel.projection, col_bindings, col_types, ctes);
        let final_cols = settle_types(cols, &mut out_rows);
        let out_rows = if !*is_plain_distinct {
            apply_distinct(sel, out_rows)?
        } else {
            out_rows
        };
        #[cfg(test)]
        streaming_agg_tests::STREAMING_AGG_HITS
            .set(streaming_agg_tests::STREAMING_AGG_HITS.get() + 1);
        Ok(Some((final_cols, out_rows)))
    }

    /// Read a table without the rows that fail one of `conjuncts` on this table alone. Those that hold
    /// for all rows of the result are marked in `used_conjuncts`.
    #[allow(clippy::too_many_arguments)]
    fn try_streaming_filtered_scan(
        &self,
        (qual, schema): (&str, &TableSchema),
        used: Option<&UsedNames<'_>>,
        conjuncts: &[&Expr],
        used_conjuncts: &mut [bool],
        keys: &[KeyFilter],
        params: &[Value],
        ctes: &CteMap,
    ) -> SqlResult<Option<Relation>> {
        if self.is_tracking_reads() || self.needs_ctid.get() {
            return Ok(None);
        }
        let col_bindings = column_bindings(schema, qual);
        let col_types: Vec<DataType> = schema.columns.iter().map(|c| c.data_type.clone()).collect();

        // Compile every WHERE conjunct that references ONLY this table's columns!
        let mut local_preds: Vec<CompiledExpr> = Vec::new();
        let mut condition: Option<Expr> = None;
        for (ci, expr) in conjuncts.iter().enumerate() {
            if used_conjuncts[ci] || compile_expr(expr, &col_bindings, params).is_none() {
                continue;
            }
            let expr = self.resolve_condition(expr, "WHERE", &col_bindings, &col_types, ctes)?;
            if let Some(compiled) = compile_expr(&expr, &col_bindings, params) {
                local_preds.push(compiled);
                used_conjuncts[ci] = true;
                condition = and(condition, expr.into_owned());
            }
        }

        let from = (&col_bindings[..], &col_types[..]);
        let check = self.table_check(conjuncts, used_conjuncts, from, params, ctes);

        self.with_view(|view| self.count_read(view, schema.id, None))?;
        let decoder = RowDecoder::new(schema);
        let columns = used.and_then(|u| u.columns_of(qual, schema));
        let decode = |raw: &[u8]| match &columns {
            Some(c) => decoder.decode_columns(raw, c),
            None => decoder.decode(raw),
        };
        let mut out_rows: Vec<Vec<Value>> = Vec::new();
        if local_preds.is_empty() && check.is_empty() && keys.is_empty() {
            let chunks = self.fold_table(schema, columns.as_ref(), Vec::new, |buf, raw| {
                buf.push(decode(raw)?);
                Ok(())
            })?;
            let total: usize = chunks.iter().map(Vec::len).sum();
            out_rows.reserve(total);
            for c in chunks {
                out_rows.extend(c);
            }
        } else {
            let num_cols = schema.columns.len();
            let mut pred_mask = vec![false; num_cols];
            for p in &local_preds {
                p.mark_cols(&mut pred_mask);
            }
            check.mark_columns(&mut pred_mask);
            for column in keys.iter().flat_map(KeyFilter::columns) {
                pred_mask[column] = true;
            }
            let max_col = pred_mask.iter().rposition(|&b| b).map_or(0, |i| i + 1);
            let pred_mask_ref = &pred_mask;
            let preds_ref = &local_preds;
            let range = self.primary_key_range((qual, schema), condition.as_ref(), params)?;
            let chunks = self.fold_key_range(
                range,
                columns.as_ref(),
                || {
                    let scratch = row_not_loaded(schema.id, num_cols);
                    (scratch, KeyProbe::new(keys), Vec::new())
                },
                |(scratch, probe, buf), raw| {
                    let by_key = probe.is_on();
                    if by_key || !preds_ref.is_empty() || !check.is_empty() {
                        decoder.decode_into_mask(raw, pred_mask_ref, max_col, scratch)?;
                    }
                    // First the keys, so that a condition cannot fail for a row that they leave out.
                    if (!by_key || probe.may_match(scratch))
                        && matches_all(preds_ref, scratch)?
                        && check.may_match(scratch)?
                    {
                        buf.push(decode(raw)?);
                    }
                    Ok(())
                },
            )?;
            let total: usize = chunks.iter().map(|(_, _, b)| b.len()).sum();
            out_rows.reserve(total);
            for (_, _, c) in chunks {
                out_rows.extend(c);
            }
        }
        for place in check.checked() {
            used_conjuncts[place] = true;
        }
        drop(check);
        #[cfg(test)]
        joins::KEPT_ROWS.set(out_rows.len());
        Ok(Some((col_bindings, col_types, out_rows)))
    }

    /// `first` has rows of the first table, to be joined in place of all of them.
    #[allow(clippy::too_many_arguments, clippy::type_complexity)]
    fn exec_select(
        &self,
        sel: &SelectStmt,
        params: &[Value],
        ctes: &CteMap,
        order_by: &[OrderByExpr],
        limit_hint: Option<usize>,
        offer: Option<&Offer>,
        first: FirstTable<'_>,
    ) -> SqlResult<(Vec<ColumnInfo>, Vec<Vec<Value>>)> {
        let makes_set = self.makes_set.take();
        let sel = self.with_enum_order(sel, params, ctes)?;
        let (sel, outer_aggs) = self.take_outer_aggregates(sel, ctes)?;
        let sel = &*sel;
        // Fast path 0: Streaming Zero-Copy Single-Table Vectorized Aggregation (TPC-H Q1/Q6)!
        let outer = self.outer();
        let distinct_limit = limit_hint.filter(|_| {
            order_by.is_empty()
                && sel.distinct
                && sel.distinct_on.is_empty()
                && !has_aggregates(sel)
        });
        if outer_aggs.is_empty()
            && !(makes_set && !has_aggregates(sel))
            && let Some((agg, reads)) = self.plan_streaming_agg(sel, &outer, params, ctes, true)?
            && let Some(res) = self.run_streaming_agg(&agg, reads, params, ctes, distinct_limit)?
        {
            return Ok(res);
        }
        if outer_aggs.is_empty()
            && sel.joins.is_empty()
            && has_aggregates(sel)
            && (!sel.is_plain_group_by() || has_grouping_funcs(sel))
            && let Some(res) = self.try_streaming_grouping_sets(sel, params, ctes)?
        {
            return Ok(res);
        }
        // The same for a large join.
        if !sel.joins.is_empty()
            && outer_aggs.is_empty()
            && first.rows.is_none()
            && has_aggregates(sel)
            && let Some(found) = self.try_join_groups(sel, params, ctes)?
        {
            return Ok(found);
        }

        let reordered = if !sel.joins.is_empty()
            && first.rows.is_none()
            && !first.is_sorted
            && first.prefetched.is_none()
        {
            self.reorder_inner_joins(sel, params, ctes)?
        } else {
            None
        };
        let sel = reordered.as_ref().map_or(sel, |r| &r.sel);

        // Split WHERE into AND-conjuncts so single-table filters push down BEFORE Hash Joins!
        let mut conjuncts: Vec<&Expr> = Vec::new();
        if let Some(wc) = &sel.where_clause {
            split_and_conjuncts(wc, &mut conjuncts);
        }
        let mut used_conjuncts = vec![false; conjuncts.len()];

        let is_selected = Cell::new(false);
        let where_resolved = Cell::new(false);
        // 1. Scan FROM + JOINs (with single-table predicate pushdown for Inner joins!)
        let (col_bindings, col_types, rows) = if sel.from.is_empty() {
            (Vec::new(), Vec::new(), vec![Vec::new()])
        } else {
            let used =
                (!self.read_all_columns.get()).then(|| UsedNames::of(sel, order_by, &outer_aggs));
            #[cfg(test)]
            let used = used.map(|u| u.without(self.forget_column.as_deref()));
            let used = used.as_ref();
            let where_may_srf = sel
                .where_clause
                .as_ref()
                .is_some_and(|w| self.expr_may_contain_srf(w));
            let can_use_where_hint = sel.joins.is_empty() && !where_may_srf;
            let limit_hint =
                limit_hint.filter(|_| outer_aggs.is_empty() && !self.select_may_contain_srf(sel));
            // A live query has to know all rows that may belong to its result at a later time.
            let join_limit = limit_hint.filter(|_| !self.is_tracking_reads());
            let join_limit = JoinLimit::new(sel, order_by, join_limit);
            // If only the first rows may be joined for this query, those that tie must not depend on
            // it, or another page could miss some.
            let keeps_order = first.is_sorted;
            let limit_hint = scan_limit(sel, limit_hint);
            let commas = self.leading_commas(&sel.joins);
            // Of a product, the first rows only need the first rows of each table.
            let table_limit = join_limit.before(&sel.joins[commas..], &used_conjuncts);
            let skip_row_fetch = sel.joins.is_empty()
                && order_by.is_empty()
                && outer_aggs.is_empty()
                && !has_aggregates(sel)
                && !sel.distinct
                && sel.distinct_on.is_empty()
                && sel.group_by.is_empty()
                && sel.having.is_none()
                && !self.needs_ctid.get()
                && !self.read_all_columns.get()
                && !sel.projection.is_empty()
                && sel.projection.iter().all(|item| {
                    matches!(
                        item,
                        SelectItem::Expr {
                            expr: Expr::Literal(_),
                            ..
                        }
                    )
                });
            let asked = Asked {
                offer: offer.filter(|_| sel.joins.is_empty()),
                where_done: Cell::new(false),
                where_resolved: Cell::new(false),
                skip_row_fetch,
                select: (makes_set
                    && sel.joins.is_empty()
                    && order_by.is_empty()
                    && limit_hint.is_none()
                    && outer_aggs.is_empty()
                    && !has_aggregates(sel))
                .then_some(&sel.projection),
                is_selected: Cell::new(false),
            };
            // RIGHT and FULL joins make up rows for those that are missing on the left.
            let makes_rows = |j: &Join| matches!(j.join_type, JoinType::Right | JoinType::Full);
            let early =
                (!sel.joins.is_empty() && !where_may_srf && !sel.joins.iter().any(makes_rows))
                    .then(|| EarlyWhere {
                        keeps_order,
                        budget: first.rows.as_ref().and_then(|f| f.budget),
                        ..self.early_where(sel, &conjuncts, &outer, params, ctes)
                    });
            let mut read = match &early {
                Some(early) => self.read_catalog_tables(early, used, ctes)?,
                None => ReadBefore::default(),
            };
            let mut prefetched_key_filter = None;
            if let Some(prefetched) = first.prefetched {
                for ci in prefetched.checked {
                    if ci < used_conjuncts.len() {
                        used_conjuncts[ci] = true;
                    }
                }
                read.extend(prefetched.tables);
                prefetched_key_filter = prefetched.key_filter;
            }
            if let Some(first) = first.rows {
                read.insert(0, first.rows);
            } else if let Some(early) = &early
                && table_limit.is_none()
                // With a primary key, `ctid` is the position in a full scan.
                && !self.needs_ctid.get()
            {
                self.read_filtered_first(
                    early,
                    used,
                    &mut used_conjuncts,
                    &mut read,
                    prefetched_key_filter,
                    ctes,
                )?;
            }
            let (mut names, mut types, mut cur_rows) = if let Some(first) = read.take(0) {
                first
            } else if let Some(early) = &early
                // With a primary key, `ctid` is the position in a full scan.
                && !self.needs_ctid.get()
            {
                self.scan_first_table(early, used, &mut used_conjuncts, table_limit, ctes)?
            } else {
                let mode = match first.is_sorted {
                    true => ScanMode::TableOrder,
                    false => ScanMode::Any,
                };
                self.scan_in_mode(mode, || {
                    self.scan_table_factor(
                        &sel.from[0],
                        used,
                        if can_use_where_hint {
                            sel.where_clause.as_ref()
                        } else {
                            None
                        },
                        order_by,
                        limit_hint,
                        params,
                        ctes,
                        Some(&asked),
                        &[],
                    )
                })?
            };
            // The first table of a join has only seen the conditions that need no other table.
            if asked.where_done.get() && sel.joins.is_empty() {
                used_conjuncts.fill(true);
            }
            is_selected.set(asked.is_selected.get());
            where_resolved.set(asked.where_resolved.get());

            if let Some(early) = early.as_ref().filter(|_| commas > 0) {
                let mut tables = vec![(names, types, cur_rows)];
                for (i, join) in sel.joins[..commas].iter().enumerate() {
                    if let Some(table) = read.take(i + 1) {
                        tables.push(table);
                        continue;
                    }
                    let table = self.scan_joined_table(
                        &tables,
                        join,
                        Some(early),
                        used,
                        (table_limit.is_none())
                            .then_some((&conjuncts[..], &mut used_conjuncts[..])),
                        table_limit,
                        params,
                        ctes,
                    )?;
                    tables.push(table);
                }
                let limit = (join_limit, &sel.joins[commas..]);
                (names, types, cur_rows) =
                    self.join_commas(tables, early, &mut used_conjuncts, limit, params, ctes)?;
            }

            let mut is_joined = false;
            for (join_idx, join) in sel.joins.iter().enumerate().skip(commas) {
                if std::mem::take(&mut is_joined) {
                    continue;
                }
                if is_lateral(&join.right) {
                    let left = (names, types, cur_rows);
                    (names, types, cur_rows) = self.join_lateral_of(
                        (sel, join_idx),
                        left,
                        (&conjuncts, &used_conjuncts),
                        (order_by, &outer_aggs, join_limit),
                        params,
                        ctes,
                    )?;
                    continue;
                }

                // Never push WHERE filters or equijoins below a subsequent RIGHT or FULL join,
                // which would later re-introduce rows that WHERE was supposed to eliminate.
                let has_later_right_or_full = sel.joins[join_idx + 1..]
                    .iter()
                    .any(|j| matches!(j.join_type, JoinType::Right | JoinType::Full));

                let can_filter = join.join_type == JoinType::Inner
                    && !has_later_right_or_full
                    && !join.has_using();
                let pre_read = read.take(join_idx + 1);
                if pre_read.is_none()
                    && join.join_type == JoinType::Left
                    && !has_later_right_or_full
                    && !join.has_using()
                    && early.as_ref().is_none_or(|e| e.budget.is_none())
                    && let Some(anti) = self.try_streaming_anti_join(
                        (&names, &types, &cur_rows),
                        join,
                        &sel.joins[join_idx + 1..],
                        &conjuncts,
                        &mut used_conjuncts,
                        join_limit,
                        params,
                        ctes,
                    )?
                {
                    (names, types, cur_rows) = anti;
                    continue;
                }
                let left = [(names, types, cur_rows)];
                let (rnames, rtypes, rrows) = match pre_read {
                    Some(right) => right,
                    None => self.scan_joined_table(
                        &left,
                        join,
                        early.as_ref(),
                        used,
                        can_filter.then_some((&conjuncts[..], &mut used_conjuncts[..])),
                        None,
                        params,
                        ctes,
                    )?,
                };
                [(names, types, cur_rows)] = left;
                // For comma joins (Cross) and Inner joins with no later RIGHT/FULL join, extract
                // WHERE equi-join predicates (`a.k = b.k`) into the hash join for O(N+M) speed!
                let mut extra_keys: Vec<JoinKey> = Vec::new();
                let mut extra_equal: Vec<usize> = Vec::new();
                if matches!(join.join_type, JoinType::Inner | JoinType::Cross)
                    && !has_later_right_or_full
                    && !join.has_using()
                {
                    for (ci, c_expr) in conjuncts.iter().enumerate() {
                        if used_conjuncts[ci] {
                            continue;
                        }
                        if let Expr::Binary {
                            left,
                            op: BinaryOp::Eq,
                            right,
                        } = c_expr
                            && let Some((l, r)) =
                                resolve_equi_join_cols(&names, &rnames, left, right)
                        {
                            let keys = JoinKeys::for_columns(&cur_rows, l, &rrows, r)?;
                            extra_keys.push((l, r, keys));
                            used_conjuncts[ci] = true;
                        } else {
                            extra_equal.push(ci);
                        }
                    }
                }
                let right = (rnames, rtypes, rrows);
                let is_plain =
                    |j: &Join| j.join_type == JoinType::Inner && j.on.is_some() && !j.has_using();
                let next = match (sel.joins.get(join_idx + 1)).zip(early.as_ref()) {
                    Some((next, early))
                        if is_plain(join)
                            && is_plain(next)
                            && !is_lateral(&next.right)
                            && join_limit.is_none()
                            && !keeps_order
                            && !self.is_tracking_reads() =>
                    {
                        Some(NextJoin {
                            join: next,
                            place: join_idx + 2,
                            read: &mut read,
                            early,
                            columns: used,
                            is_done: &mut is_joined,
                        })
                    }
                    _ => None,
                };
                (names, types, cur_rows) = self.apply_join_with_extra(
                    (names, types, cur_rows),
                    right,
                    join,
                    WhereOfJoin {
                        keys: extra_keys,
                        conditions: &conjuncts,
                        // RIGHT and FULL joins make up rows that these do not hold for.
                        drop_rows: early.is_some(),
                        equal: extra_equal,
                        used: &mut used_conjuncts,
                        limit: (join_limit, &sel.joins[join_idx + 1..]),
                        next,
                    },
                    keeps_order,
                    params,
                    ctes,
                )?;
            }
            (names, types, cur_rows)
        };
        let (mut col_bindings, mut col_types, mut rows) = (col_bindings, col_types, rows);
        let reorder_meta = reordered.as_deref().or(first.rotated);
        if let Some(meta) = reorder_meta
            && sel
                .projection
                .iter()
                .any(|item| matches!(item, SelectItem::Wildcard))
        {
            joins::restore_reordered_columns(meta, &mut col_bindings, &mut col_types, &mut rows);
        }

        if !sel.joins.is_empty() {
            let items = sel.projection.iter().filter_map(|i| match i {
                SelectItem::Expr { expr, .. } => Some(expr),
                _ => None,
            });
            for e in items.chain(&sel.where_clause).chain(&sel.having) {
                check_unambiguous(e, &col_bindings)?;
            }
            sel.try_for_each_group_expr(&mut |e| check_unambiguous(e, &col_bindings))?;
        }

        // 2. Apply any remaining (unpushed) WHERE conjuncts (compiled when possible!)
        if let Some(wc) = &sel.where_clause
            && self.expr_contains_srf(wc, &col_bindings, &col_types, ctes)
        {
            return Err(SqlError::feature_not_supported(
                "set-returning functions are not allowed in WHERE",
            ));
        }
        let mut remaining_preds = Vec::new();
        for (e, used) in conjuncts.iter().zip(&used_conjuncts) {
            // Single-table scans that already resolved and proved WHERE need not resolve it again.
            if *used && sel.joins.is_empty() && where_resolved.get() {
                continue;
            }
            // Those that a join has used have to be valid, too.
            let e = self.resolve_condition(e, "WHERE", &col_bindings, &col_types, ctes)?;
            if !used {
                remaining_preds.push(e);
            }
        }
        if !remaining_preds.is_empty() && !rows.is_empty() {
            let from = (col_bindings.as_slice(), col_types.as_slice());
            // As for joins, a live query has to know all rows.
            let enough = rows_limit(sel, limit_hint).filter(|_| {
                order_by.is_empty()
                    && outer_aggs.is_empty()
                    && !self.is_tracking_reads()
                    && !self.select_may_contain_srf(sel)
            });
            rows = self.filter_rows(rows, from, &remaining_preds, enough, params, ctes)?;
        }
        let sel = &*self.resolve_select(sel, &col_bindings, &col_types, ctes)?;

        // 3. Check for Aggregation (GROUP BY or aggregate functions in projection/HAVING)
        if !outer_aggs.is_empty() || has_aggregates(sel) {
            let from = (col_bindings, col_types, rows);
            return self.group_rows(sel, &outer_aggs, &from, params, ctes);
        }

        if is_selected.get() {
            let columns = self.select_columns(&sel.projection, &col_bindings, &col_types, ctes);
            return Ok((settle_types(columns, &mut rows), apply_distinct(sel, rows)?));
        }

        // 4. Window functions, set-returning functions and plain expressions
        let (out_cols, out_rows) = self.project_items(
            &sel.projection,
            &col_bindings,
            &col_types,
            rows,
            limit_hint.filter(|_| order_by.is_empty() && !sel.distinct),
            params,
            ctes,
        )?;
        Ok((out_cols, apply_distinct(sel, out_rows)?))
    }

    /// `eval_lateral_join` for the join of `sel` at position `at`, without the values and rows that
    /// nothing needs afterwards.
    ///
    /// Not a part of `exec_select` for the same reason as `filter_rows`.
    #[inline(never)]
    fn join_lateral_of(
        &self,
        (sel, at): (&SelectStmt, usize),
        left: Relation,
        (conditions, applied): (&[&Expr], &[bool]),
        (order_by, outer_aggs, limit): (&[OrderByExpr], &[Expr], JoinLimit),
        params: &[Value],
        ctes: &CteMap,
    ) -> SqlResult<Relation> {
        let keep = (!self.read_all_columns.get()).then(|| {
            let left_conditions = (conditions.iter().zip(applied))
                .filter(|(_, applied)| !**applied)
                .map(|(c, _)| *c);
            let used = UsedNames::after_join(sel, at, left_conditions, order_by, outer_aggs);
            let is_used = |(table, name): &(Option<String>, String)| {
                (table.as_ref()).is_none_or(|t| t.starts_with('\0') || used.uses(t, name))
            };
            left.0.iter().map(is_used).collect::<Vec<bool>>()
        });
        let limit = limit.before(&sel.joins[at + 1..], applied);
        self.eval_lateral_join(left, &sel.joins[at], keep.as_deref(), limit, params, ctes)
    }

    /// The rows for which all conditions are true, or the first of them if `limit` are enough.
    ///
    /// `conditions` has at least one. Not a part of `exec_select`, which needs a small stack frame for
    /// nested views.
    fn filter_rows(
        &self,
        mut rows: Vec<Vec<Value>>,
        (names, types): (&[(Option<String>, String)], &[DataType]),
        conditions: &[Cow<'_, Expr>],
        limit: Option<usize>,
        params: &[Value],
        ctes: &CteMap,
    ) -> SqlResult<Vec<Vec<Value>>> {
        let conditions = conditions.iter().map(|e| &**e).collect();
        // For a few rows, running the subqueries takes no longer than finding out if they can wait.
        let conditions = if rows.len() > 4 {
            self.try_compile_conditions(conditions, names, params, ctes)?
        } else {
            self.compile_conditions(conditions, names, params)
        };
        // An `EXISTS` (or positive `IN` that may run as one) is checked alone, so that it is known
        // for how many rows it runs. With a limit, nobody knows that.
        let is_alone = |(_, e): &Condition| {
            limit.is_none() && (is_exists(e) || in_lookup::positive_in_subquery(e).is_some())
        };
        debug_assert!(!conditions.is_empty());
        for step in conditions.chunk_by(|a, b| !is_alone(a) && !is_alone(b)) {
            rows = self.filter_step(rows, (names, types), step, limit, params, ctes)?;
        }
        Ok(rows)
    }

    /// `filter_rows` for conditions that are checked together, in this order.
    fn filter_step(
        &self,
        rows: Vec<Vec<Value>>,
        (names, types): (&[(Option<String>, String)], &[DataType]),
        conditions: &[Condition<'_>],
        limit: Option<usize>,
        params: &[Value],
        ctes: &CteMap,
    ) -> SqlResult<Vec<Vec<Value>>> {
        let counts = limit.is_none()
            && (is_exists(conditions[0].1)
                || in_lookup::positive_in_subquery(conditions[0].1).is_some());
        let outer = &self.outer()[..];
        let limit = limit.unwrap_or(usize::MAX);
        let mut kept = Vec::with_capacity(rows.len().min(limit));
        let is_worth_it = rows.len() > known_values::FEW_ROWS;
        let all = rows.len() as u64;
        let mut rows = (0..).zip(rows);
        'known: loop {
            let filled: Vec<_> = (conditions.iter())
                .map(|(_, e)| match is_worth_it {
                    true => self.with_known_results(e),
                    false => Cow::Borrowed(*e),
                })
                .collect();
            let mut unknown = Vec::new();
            // Conditions before the first one that needs a subquery.
            let mut plain = filled.len();
            for (i, e) in filled.iter().enumerate().filter(|_| is_worth_it) {
                known_values::collect_values(e, true, &mut unknown);
                if !unknown.is_empty() {
                    plain = plain.min(i);
                }
            }
            let compiled;
            let conditions = match filled.iter().any(|e| matches!(e, Cow::Owned(_))) {
                true => {
                    // This keeps the order as long as one needs a subquery.
                    let filled = filled.iter().map(|e| &**e).collect();
                    compiled = self.compile_conditions(filled, names, params);
                    &compiled[..]
                }
                false => conditions,
            };
            let (plain, others) = conditions.split_at(plain);
            for (i, r) in rows.by_ref() {
                self.interrupt.tick()?;
                if kept.len() >= limit {
                    break;
                }
                if counts {
                    self.set_current_row(i, all);
                }
                let env = RowEnv {
                    col_names: names,
                    values: &r,
                    types,
                    params,
                    active_branch: &self.branch,
                    outer,
                };
                if !self.all_true_for(plain, Some(all), &env, ctes)? {
                    continue;
                }
                if self.all_true_for(others, Some(all), &env, ctes)? {
                    kept.push(r);
                }
                // This row was the first one that needed a subquery.
                if unknown.iter().any(|q| self.known_value(q).is_some()) {
                    continue 'known;
                }
            }
            if counts {
                self.set_current_row(0, 0);
            }
            return Ok(kept);
        }
    }

    /// The result of a query with aggregates or `GROUP BY` for the rows of its `FROM`.
    ///
    /// Not a part of `exec_select` for the same reason as `filter_rows`.
    fn group_rows(
        &self,
        sel: &SelectStmt,
        outer_aggs: &[Expr],
        (names, types, rows): &Relation,
        params: &[Value],
        ctes: &CteMap,
    ) -> SqlResult<(Vec<ColumnInfo>, Vec<Vec<Value>>)> {
        let outer_aggs = (outer_aggs.iter())
            .map(|e| Ok(self.resolve_expr(e, names, types, ctes)?.into_owned()))
            .collect::<SqlResult<Vec<Expr>>>()?;
        self.check_group_srf_placement(sel, &outer_aggs, names, types, ctes)?;
        let has_outer_grouping = outer_aggs.iter().any(is_grouping_call);
        let (columns, rows) =
            if sel.is_plain_group_by() && !has_grouping_funcs(sel) && !has_outer_grouping {
                let mut group_by = resolve_group_by(sel, names)?;
                self.check_grouping(sel, &group_by, &group_by, &outer_aggs, names, ctes)?;
                if group_by
                    .iter()
                    .any(|g| self.expr_contains_srf(g, names, types, ctes))
                {
                    self.exec_vectorized_aggregation_with_srfs(
                        sel,
                        &mut group_by,
                        &outer_aggs,
                        names,
                        types,
                        rows,
                        params,
                        ctes,
                    )?
                } else {
                    self.exec_vectorized_aggregation(
                        sel,
                        &group_by,
                        &outer_aggs,
                        names,
                        types,
                        rows,
                        params,
                        ctes,
                    )?
                }
            } else {
                let mut expanded = expand_grouping_sets(sel, names)?;
                let common_exprs: Vec<Expr> = (0..expanded.all_exprs.len())
                    .filter(|idx| expanded.sets.iter().all(|s| s.contains(idx)))
                    .map(|idx| expanded.all_exprs[idx].clone())
                    .collect();
                self.check_grouping(
                    sel,
                    &expanded.all_exprs,
                    &common_exprs,
                    &outer_aggs,
                    names,
                    ctes,
                )?;
                if expanded
                    .all_exprs
                    .iter()
                    .any(|g| self.expr_contains_srf(g, names, types, ctes))
                {
                    self.exec_grouping_sets_aggregation_with_srfs(
                        sel,
                        &mut expanded,
                        &outer_aggs,
                        names,
                        types,
                        rows,
                        params,
                        ctes,
                    )?
                } else {
                    self.exec_grouping_sets_aggregation(
                        sel,
                        &expanded,
                        &outer_aggs,
                        names,
                        types,
                        rows,
                        params,
                        ctes,
                    )?
                }
            };
        Ok((columns, apply_distinct(sel, rows)?))
    }

    #[inline(never)]
    #[allow(clippy::too_many_arguments, clippy::type_complexity)]
    fn exec_vectorized_aggregation_with_srfs(
        &self,
        sel: &SelectStmt,
        group_by: &mut [Expr],
        outer_aggs: &[Expr],
        names: &[(Option<String>, String)],
        types: &[DataType],
        rows: &[Vec<Value>],
        params: &[Value],
        ctes: &CteMap,
    ) -> SqlResult<(Vec<ColumnInfo>, Vec<Vec<Value>>)> {
        let (rewritten_sel, ext_names, ext_types, ext_rows) =
            self.expand_group_by_srfs(sel, group_by, names, types, rows, params, ctes)?;
        self.exec_vectorized_aggregation(
            &rewritten_sel,
            group_by,
            outer_aggs,
            &ext_names,
            &ext_types,
            &ext_rows,
            params,
            ctes,
        )
    }

    #[inline(never)]
    #[allow(clippy::too_many_arguments, clippy::type_complexity)]
    fn exec_grouping_sets_aggregation_with_srfs(
        &self,
        sel: &SelectStmt,
        expanded: &mut ExpandedGroupingSets,
        outer_aggs: &[Expr],
        names: &[(Option<String>, String)],
        types: &[DataType],
        rows: &[Vec<Value>],
        params: &[Value],
        ctes: &CteMap,
    ) -> SqlResult<(Vec<ColumnInfo>, Vec<Vec<Value>>)> {
        let (rewritten_sel, ext_names, ext_types, ext_rows) = self.expand_group_by_srfs(
            sel,
            &mut expanded.all_exprs,
            names,
            types,
            rows,
            params,
            ctes,
        )?;
        expanded.all_canon = expanded
            .all_exprs
            .iter()
            .map(|e| canonical(e, &ext_names))
            .collect();
        self.exec_grouping_sets_aggregation(
            &rewritten_sel,
            expanded,
            outer_aggs,
            &ext_names,
            &ext_types,
            &ext_rows,
            params,
            ctes,
        )
    }

    fn apply_join(
        &self,
        left: Relation,
        right: Relation,
        join: &Join,
        params: &[Value],
        ctes: &CteMap,
    ) -> SqlResult<Relation> {
        let no_where = WhereOfJoin::default();
        self.apply_join_with_extra(left, right, join, no_where, false, params, ctes)
    }

    /// If `keeps_order`, the rows of an inner join come in the order of `left`.
    #[allow(clippy::too_many_arguments)]
    fn apply_join_with_extra(
        &self,
        mut left: Relation,
        mut right: Relation,
        join: &Join,
        mut where_: WhereOfJoin<'_>,
        keeps_order: bool,
        params: &[Value],
        ctes: &CteMap,
    ) -> SqlResult<Relation> {
        let (names, types, cur_rows) = &mut left;
        let (rnames, rtypes, rrows) = &mut right;

        // Synthesize ON expression for `JOIN ... USING (c1, c2)` and `NATURAL JOIN`
        let natural_cols;
        let using_cols: &[String] = if join.natural {
            natural_cols = natural_common_columns(names, rnames)?;
            &natural_cols
        } else {
            &join.using
        };
        let synth_using_on: Option<Expr> = if !using_cols.is_empty() {
            let mut cond: Option<Expr> = None;
            for ucol in using_cols {
                let find = |side: &str, cols: &[(Option<String>, String)]| {
                    let found = cols.iter().position(|(_, c)| c.eq_ignore_ascii_case(ucol));
                    found.ok_or_else(|| SqlError::Pg {
                        code: "42703",
                        message: format!(
                            "column \"{ucol}\" specified in USING clause does not exist in {side} table"
                        ),
                    })
                };
                let (l, r) = (find("left", names)?, find("right", rnames)?);
                if !comparable(&types[l], &rtypes[r]) {
                    return Err(undefined_operator(&types[l], BinaryOp::Eq, &rtypes[r]));
                }
                let (lqual, rqual) = (names[l].0.clone(), rnames[r].0.clone());
                let le = match lqual {
                    Some(q) => Expr::CompoundIdent(vec![q, ucol.clone()]),
                    None => Expr::Identifier(ucol.clone()),
                };
                let re = match rqual {
                    Some(q) => Expr::CompoundIdent(vec![q, ucol.clone()]),
                    None => Expr::Identifier(ucol.clone()),
                };
                let eq = Expr::Binary {
                    left: Box::new(le),
                    op: BinaryOp::Eq,
                    right: Box::new(re),
                };
                cond = Some(match cond {
                    None => eq,
                    Some(prev) => Expr::Binary {
                        left: Box::new(prev),
                        op: BinaryOp::And,
                        right: Box::new(eq),
                    },
                });
            }
            cond
        } else {
            None
        };
        let all_names = [&names[..], rnames].concat();
        let all_types = [&types[..], rtypes].concat();
        let on = match &join.on {
            Some(on) => {
                check_unambiguous(on, &all_names)?;
                Some(self.resolve_condition(on, "JOIN/ON", &all_names, &all_types, ctes)?)
            }
            None => None,
        };
        let effective_on = on.as_deref().or(synth_using_on.as_ref());

        // Check for single- or multi-key Equi-Join fast path -> Vectorized Hash Join!
        let mut keys = std::mem::take(&mut where_.keys);
        let mut residual_on: Vec<&Expr> = Vec::new();
        if let Some(on_expr) = effective_on {
            let mut on_conjuncts = Vec::new();
            split_and_conjuncts(on_expr, &mut on_conjuncts);
            for c in on_conjuncts {
                if let Expr::Binary {
                    left,
                    op: BinaryOp::Eq,
                    right,
                } = c
                    && let Some((l, r)) = resolve_equi_join_cols(names, rnames, left, right)
                {
                    if !keys.iter().any(|k| (k.0, k.1) == (l, r)) {
                        keys.push((l, r, JoinKeys::for_columns(cur_rows, l, rrows, r)?));
                    }
                } else {
                    residual_on.push(c);
                }
            }
        }
        let added = self.add_computed_keys(
            (&mut left, &mut right),
            join.join_type,
            &mut residual_on,
            &mut where_,
            &mut keys,
            params,
            ctes,
        )?;
        if let Some(next) = where_.next.take()
            && !keys.is_empty()
            && residual_on.is_empty()
            && added.is_empty()
        {
            let widths = (left.0.len(), right.0.len());
            match self.join_unless_many(&left.2, &right.2, &keys, widths)? {
                Ok(rows) => {
                    left.0.append(&mut right.0);
                    left.1.append(&mut right.1);
                    return Ok((left.0, left.1, rows));
                }
                Err(pairs) => {
                    let (tables, keys) = ([left, right], (&keys[..], pairs));
                    match self.join_next_first(tables, keys, next, &mut where_, params, ctes)? {
                        Ok(joined) => return Ok(joined),
                        Err(tables) => [left, right] = tables,
                    }
                }
            }
        }
        let (limit, later) = where_.limit;
        let limit = limit.before(later, where_.used);
        added.hide(&mut left, &mut right);
        let ((names, types, mut cur_rows), (rnames, rtypes, rrows)) = (left, right);
        let (lwidth, rwidth) = (names.len(), rnames.len());
        let names = [names, rnames].concat();
        let types = [types, rtypes].concat();
        if join.join_type == JoinType::Left
            && using_cols.is_empty()
            && where_.drop_rows
            && added.failed.is_none()
            && !keys.is_empty()
            && let Some(anti_rows) = self.try_hash_anti_join(
                (&names[..lwidth], &names[lwidth..]),
                (&names, &types),
                (&cur_rows, &rrows),
                &keys,
                &residual_on,
                join,
                &mut where_,
                params,
                ctes,
            )?
        {
            #[cfg(test)]
            joins::MOST_ROWS.set(joins::MOST_ROWS.get().max(anti_rows.len()));
            return Ok((names, types, anti_rows));
        }
        let eff_join_type = if join.join_type == JoinType::Cross && !keys.is_empty() {
            JoinType::Inner
        } else {
            join.join_type
        };
        // The nested loop looks up the keys as well, and can stop.
        let can_hash_join = !keys.is_empty()
            && limit.is_none()
            && !matches!(eff_join_type, JoinType::Cross)
            && (residual_on.is_empty() || eff_join_type == JoinType::Inner);

        if can_hash_join {
            for (_, _, keys) in &mut keys {
                keys.keep_left_order = keeps_order;
            }
            let mut join_pair = self.pair_joiner(
                (lwidth, rwidth),
                &residual_on,
                (&names, &types),
                params,
                ctes,
            );
            cur_rows = vectorized_hash_join_multi(
                &cur_rows,
                &rrows,
                &keys,
                lwidth,
                rwidth,
                eff_join_type,
                &mut join_pair,
                &self.interrupt,
            )?;
        } else {
            let index = RowIndex::new(keys, &rrows, &self.interrupt)?;
            let join_rows = |left: &[Vec<Value>], right: &[Vec<Value>], join_type| {
                // An outer join has to check all of `ON` before it knows which rows have no match.
                self.nested_loop_join(
                    left,
                    right,
                    lwidth,
                    rwidth,
                    join_type,
                    &residual_on,
                    index.as_ref(),
                    limit,
                    &names,
                    &types,
                    params,
                    ctes,
                )
            };
            // This tries all pairs. If it is going to fail, that should not take long. With a limit, it
            // may be done before that.
            if index.is_none()
                && limit.is_none()
                && let Some((side, row)) = added.failed
            {
                match side {
                    0 => join_rows(&cur_rows[row..=row], &rrows, JoinType::Inner)?,
                    _ => join_rows(&cur_rows, &rrows[row..=row], JoinType::Inner)?,
                };
            }
            cur_rows = join_rows(&cur_rows, &rrows, join.join_type)?;
        }
        #[cfg(test)]
        joins::MOST_ROWS.set(joins::MOST_ROWS.get().max(cur_rows.len()));
        let joined = (names, types, cur_rows);
        Ok(match using_cols.is_empty() {
            true => joined,
            false => merge_using_columns_for(joined, join.join_type, using_cols, lwidth),
        })
    }

    fn scan_from_and_joins(
        &self,
        from: &[TableFactor],
        joins: &[Join],
        params: &[Value],
        ctes: &CteMap,
    ) -> SqlResult<Relation> {
        if from.is_empty() {
            return Ok((Vec::new(), Vec::new(), vec![Vec::new()]));
        }
        let (mut names, mut types, mut cur_rows) =
            self.scan_table_factor(&from[0], None, None, &[], None, params, ctes, None, &[])?;
        for join in joins {
            if is_lateral(&join.right) {
                let left = (names, types, cur_rows);
                (names, types, cur_rows) =
                    self.eval_lateral_join(left, join, None, None, params, ctes)?;
                continue;
            }
            let right = self.scan_table_factor(
                &join.right,
                None,
                None,
                &[],
                None,
                params,
                ctes,
                None,
                &[],
            )?;
            (names, types, cur_rows) =
                self.apply_join((names, types, cur_rows), right, join, params, ctes)?;
        }
        Ok((names, types, cur_rows))
    }

    /// `keep` tells which columns of the left side are used afterwards. The others are left out: a
    /// large value would be there once for each of its elements. With a `limit`, only the first rows.
    fn eval_lateral_join(
        &self,
        (left_names, left_types, left_rows): Relation,
        join: &Join,
        keep: Option<&[bool]>,
        limit: Option<usize>,
        params: &[Value],
        ctes: &CteMap,
    ) -> SqlResult<Relation> {
        let (left_names, left_types) = (&left_names[..], &left_types[..]);
        let outer = self.outer();
        if join.has_using() {
            return Err(SqlError::feature_not_supported(
                "JOIN LATERAL ... USING: use ON",
            ));
        }
        if matches!(join.join_type, JoinType::Right | JoinType::Full) {
            return Err(SqlError::Pg {
                code: "42P10",
                message: "the combining JOIN type must be INNER or LEFT for a LATERAL reference"
                    .into(),
            });
        }
        let lwidth = left_names.len();
        let (rnames, rtypes) = self.lateral_columns(&join.right, left_names, left_types, ctes)?;
        let rwidth = rnames.len();
        let comb_names = [left_names, &rnames].concat();
        let comb_types = [left_types, &rtypes].concat();
        let on = (join.on.as_ref())
            .map(|on| self.resolve_condition(on, "JOIN/ON", &comb_names, &comb_types, ctes))
            .transpose()?;
        let mut join_mem = MemoryReservation::new();
        let mut out_rows = Vec::new();
        let wanted = limit.unwrap_or(usize::MAX);

        for mut lrow in left_rows {
            // Every row runs a query or a function of its own, so `tick` is not enough.
            self.interrupt.tick()?;
            self.interrupt.check()?;
            if out_rows.len() >= wanted {
                break;
            }
            let row = OuterRow {
                names: left_names.to_vec(),
                values: lrow.clone(),
                types: left_types.to_vec(),
                was_read: WasRead::default(),
                chose_rows: WasRead::default(),
            };
            // `ON` may drop some.
            let limit = limit.filter(|_| on.is_none()).map(|l| l - out_rows.len());
            let (rres, _) = self.with_outer_row(&outer, row, || {
                self.scan_table_factor(&join.right, None, None, &[], limit, params, ctes, None, &[])
            });
            let (_, _, rrows) = rres?;
            for (column, _) in (keep.into_iter().flatten().enumerate()).filter(|(_, k)| !**k) {
                lrow[column] = Value::NotLoaded {
                    table_id: 0,
                    column: column as u16,
                };
            }
            let mut matched = false;
            for rrow in rrows {
                // Not `tick`: a row can be large, and there can be many of them.
                self.interrupt.check()?;
                if out_rows.len() >= wanted {
                    break;
                }
                let mut comb = Vec::with_capacity(lwidth + rwidth);
                comb.extend_from_slice(&lrow);
                comb.extend(rrow);
                let ok = if let Some(cond) = &on {
                    let env = RowEnv {
                        col_names: &comb_names,
                        values: &comb,
                        types: &comb_types,
                        params,
                        active_branch: &self.branch,
                        outer: &outer,
                    };
                    self.eval_expr_full(cond, &env, ctes)?.as_bool()? == Some(true)
                } else {
                    true
                };
                if ok {
                    matched = true;
                    join_mem.try_grow_row(&comb)?;
                    out_rows.push(comb);
                }
            }
            if !matched && join.join_type == JoinType::Left {
                let mut comb = Vec::with_capacity(lwidth + rwidth);
                comb.extend(lrow);
                comb.resize(lwidth + rwidth, Value::Null);
                join_mem.try_grow_row(&comb)?;
                out_rows.push(comb);
            }
        }

        Ok((comb_names, comb_types, out_rows))
    }

    #[inline(never)]
    #[allow(clippy::too_many_arguments, clippy::type_complexity)]
    fn scan_generate_series(
        &self,
        start: &Expr,
        stop: &Expr,
        step: &Option<Expr>,
        alias: &Option<String>,
        column: &Option<String>,
        where_clause: Option<&Expr>,
        order_by: &[OrderByExpr],
        limit_hint: Option<usize>,
        params: &[Value],
        ctes: &CteMap,
    ) -> SqlResult<(
        Vec<(Option<String>, String)>,
        Vec<DataType>,
        Vec<Vec<Value>>,
    )> {
        let outer = self.outer();
        let env = RowEnv {
            col_names: &[],
            values: &[],
            types: &[],
            params,
            active_branch: &self.branch,
            outer: &outer,
        };
        let args: Vec<&Expr> = [Some(start), Some(stop), step.as_ref()]
            .into_iter()
            .flatten()
            .collect();
        let limit = limit_hint.filter(|_| where_clause.is_none() && order_by.is_empty());
        let (data_type, values) = self.generate_series(&args, &env, &[], limit, ctes)?;
        let rows = values.into_iter().map(|v| vec![v]).collect();
        Ok((vec![series_name(alias, column)], vec![data_type], rows))
    }

    #[allow(clippy::too_many_arguments, clippy::type_complexity)]
    fn scan_table_factor(
        &self,
        tf: &TableFactor,
        // Leaves out the columns of a table that are not used. `None` reads all of them.
        used: Option<&UsedNames<'_>>,
        where_clause: Option<&Expr>,
        order_by: &[OrderByExpr],
        limit_hint: Option<usize>,
        params: &[Value],
        ctes: &CteMap,
        // This and the rest are only for `tf` itself, not for what a view or subquery in its place
        // reads.
        asked: Option<&Asked<'_>>,
        known_rows: &[KnownRows],
    ) -> SqlResult<(
        Vec<(Option<String>, String)>,
        Vec<DataType>,
        Vec<Vec<Value>>,
    )> {
        if let Some((from, joins)) = tf.as_joins() {
            return self.scan_from_and_joins(from, joins, params, ctes);
        }
        match tf {
            TableFactor::GenerateSeries {
                start,
                stop,
                step,
                alias,
                column,
                ..
            } => self.scan_generate_series(
                start,
                stop,
                step,
                alias,
                column,
                where_clause,
                order_by,
                limit_hint,
                params,
                ctes,
            ),
            TableFactor::Unnest {
                exprs,
                is_call: true,
                with_ordinality,
                alias,
                col_aliases,
                col_defs,
                ..
            } => {
                let Some(Expr::Function { name, args, .. }) = exprs.first() else {
                    return Err(SqlError::internal("expected a function call"));
                };
                let names = (alias, &col_aliases[..]);
                self.scan_function(name, args, names, col_defs, *with_ordinality, params, ctes)
            }
            TableFactor::Unnest {
                exprs,
                is_call: false,
                without_unnest: true,
                with_ordinality,
                alias,
                col_aliases,
                col_defs,
                ..
            } if matches!(
                exprs.as_slice(),
                [Expr::Function { name, .. }] if srf::is_builtin_srf(name)
            ) =>
            {
                let Some(Expr::Function { name, args, .. }) = exprs.first() else {
                    return Err(SqlError::internal("expected a function call"));
                };
                self.scan_builtin_srf(
                    name,
                    args,
                    alias,
                    col_aliases,
                    col_defs,
                    *with_ordinality,
                    params,
                    ctes,
                )
            }
            TableFactor::Unnest {
                exprs,
                without_unnest,
                with_ordinality,
                alias,
                col_aliases,
                col_defs,
                ..
            } => self.scan_unnest(
                exprs,
                *without_unnest,
                *with_ordinality,
                alias,
                col_aliases,
                col_defs,
                params,
                ctes,
            ),
            TableFactor::Subquery {
                query,
                alias,
                col_aliases,
                lateral,
            } => {
                let derived = Derived {
                    query,
                    qualifier: alias.as_deref(),
                    columns: col_aliases,
                };
                let limit = limit_hint.filter(|_| !*lateral && asked.is_some());
                let order = if limit.is_some() { order_by } else { &[] };
                let qr = self.exec_derived(derived, where_clause, order, limit, params, ctes)?;
                let names = qr
                    .columns
                    .iter()
                    .enumerate()
                    .map(|(i, c)| {
                        let cname = col_aliases
                            .get(i)
                            .cloned()
                            .unwrap_or_else(|| c.name.clone());
                        (alias.clone(), cname)
                    })
                    .collect();
                let types = qr.columns.iter().map(|c| c.data_type.clone()).collect();
                Ok((names, types, qr.rows))
            }
            TableFactor::Table {
                schema,
                name,
                as_of,
                alias,
            } => {
                let qual = alias.clone().unwrap_or_else(|| name.clone());

                // Check CTEs first (only when unqualified and no as_of)
                if schema.is_none()
                    && as_of.is_none()
                    && let Some(cte) = ctes.get(&name.to_ascii_lowercase())
                {
                    if cte.is_unreadable {
                        return Err(SqlError::feature_not_supported(format!(
                            "WITH query \"{name}\" does not have a RETURNING clause"
                        )));
                    }
                    let names = (cte.columns)
                        .iter()
                        .map(|c| (Some(qual.clone()), c.name.clone()))
                        .collect();
                    let types = cte.columns.iter().map(|c| c.data_type.clone()).collect();
                    return Ok((names, types, cte.rows.to_vec()));
                }

                // Resolve which snapshot view to read (`AS OF`, active tx, pinned commit, or this branch)
                let is_as_of = as_of.is_some() || self.has_as_of_override();
                let time_snap: Option<Arc<ReadSnapshot>> = if let Some(as_of_str) = as_of {
                    let ts_ms = parse_as_of_timestamp_ms(as_of_str, self.statement_now_ms())?;
                    Some(Arc::new(self.store.read_branch_as_of(&self.branch, ts_ms)?))
                } else {
                    self.current_view_snapshot()?
                };

                let tracking_snap = time_snap
                    .as_deref()
                    .filter(|_| self.tx.is_none() && self.track_reads && !is_as_of)
                    .map(|snap| TrackingSnapshotView {
                        snap,
                        read_set: &self.last_read_set,
                    });
                let before = self.overlay_before();
                let tx_view = self.tx.as_ref().map(|tx| TxView {
                    tx,
                    overlay: before.as_deref().unwrap_or(&tx.overlay),
                });
                let root_view: &dyn KvView = match (&tx_view, &time_snap, &tracking_snap) {
                    (_, _, Some(tv)) => tv,
                    (_, Some(s), None) => &**s,
                    (Some(tx), None, None) => tx,
                    (None, None, None) => unreachable!(),
                };
                let scoped_view = DbScopedView {
                    inner: root_view,
                    prefix: &self.db_prefix,
                };

                // Virtual `pg_catalog` / `information_schema` tables
                if is_system_name(schema.as_deref(), name) {
                    let views = (&scoped_view as &dyn KvView, root_view);
                    let as_name = (schema.as_deref(), name.as_str(), qual.as_str());
                    if let Some(table) = self.scan_one_catalog_table(
                        views,
                        as_name,
                        is_as_of,
                        used,
                        where_clause,
                        params,
                        ctes,
                    )? {
                        return Ok(table);
                    }
                }

                // The check of the statement has looked the table up already. A live query has to note
                // that it reads the catalog.
                let can_be_cached = !is_as_of
                    && !self.is_tracking_reads()
                    && (self.in_statement || self.tx.is_some())
                    && self.has_catalog_version();
                let cached = can_be_cached
                    .then(|| self.cached_table(&table_cache_key(schema.as_deref(), name)))
                    .flatten();
                let before_view = QueryId::default();
                let relation = match cached {
                    Some(table) => Some(Named::Table(table)),
                    None => {
                        let path = self.search_path();
                        find_relation_in(&scoped_view, schema.as_deref(), name, &path)?
                    }
                };
                // Versioned SQL Views (`CREATE VIEW`)
                if let Some(Named::View(vs)) = relation {
                    let _as_of = self.suspend_as_of_snap();
                    let vs = self.with_offsets(*vs)?;
                    let depth = self.view_depth.get();
                    // A few levels can fill the stack of a debug build.
                    if depth >= MAX_VIEW_DEPTH || self.check_stack().is_err() {
                        return Err(describe::view_too_deep(name));
                    }
                    let _view_depth = CellGuard::set(&self.view_depth, depth + 1);
                    let _outer_needs_ctid = CellGuard::set(&self.needs_ctid, self.needs_ctid.get());
                    let outer_ctid_use = self.set_ctid_use(query_uses_ctid(&vs.query));
                    // The view cannot see the `WITH` queries around it.
                    let derived = Derived {
                        query: &vs.query,
                        qualifier: Some(&qual),
                        columns: &[],
                    };
                    let condition = where_clause.filter(|_| !is_as_of);
                    let limit = limit_hint.filter(|_| !is_as_of && asked.is_some());
                    let order = if limit.is_some() { order_by } else { &[] };
                    let res =
                        self.exec_derived(derived, condition, order, limit, params, &CteMap::new());
                    self.set_ctid_use(outer_ctid_use);
                    drop(_outer_needs_ctid);
                    drop(_view_depth);
                    // Reading the view again gives its subqueries new ids.
                    (self.subqueries.borrow_mut()).retain(|id, _| *id < before_view);
                    let qr = res?;
                    let names = qr
                        .columns
                        .iter()
                        .map(|c| (Some(qual.clone()), c.name.clone()))
                        .collect();
                    let types = qr.columns.iter().map(|c| c.data_type.clone()).collect();
                    return Ok((names, types, qr.rows));
                }

                let Some(Named::Table(mut tbl)) = relation else {
                    let _as_of = self.suspend_as_of_snap();
                    let Some(seq) = self.lookup_sequence(schema.as_deref(), name)? else {
                        return Err(SqlError::undefined_table(name));
                    };
                    let (names, types) = (sequence_columns().into_iter())
                        .map(|c| ((Some(qual.clone()), c.name), c.data_type))
                        .unzip();
                    return Ok((names, types, vec![self.sequence_row(&seq)?]));
                };
                if is_as_of || self.is_as_of_pinned() {
                    // Prevent time-travel queries from bypassing RLS enabled, forced, or tightened
                    // after the historical snapshot: apply current branch HEAD's RLS policies.
                    tbl = self.with_head_rls(tbl)?;
                }
                let alias = alias.as_deref();
                self.scan_table(
                    &scoped_view,
                    time_snap.as_ref(),
                    tracking_snap.is_some(),
                    is_as_of,
                    &tbl,
                    &qual,
                    alias,
                    used,
                    where_clause,
                    order_by,
                    limit_hint,
                    params,
                    ctes,
                    asked,
                    known_rows,
                )
            }
        }
    }

    /// Stream GIN JSONB or FTS postings in small batches and stop as soon as `limit` rows pass
    /// `where_clause` (only used when there is no `ORDER BY` and no post-barrier RLS split).
    #[allow(clippy::too_many_arguments)]
    fn scan_gin_limit(
        &self,
        plan: &ScanPlan,
        view: &dyn KvView,
        schema: &TableSchema,
        names: &[(Option<String>, String)],
        types: &[DataType],
        where_clause: Option<&Expr>,
        limit: usize,
        params: &[Value],
        outer: &[OuterRow],
        ctes: &CteMap,
        barrier_prefix: usize,
    ) -> SqlResult<Option<ordered::Walked>> {
        if limit == 0 {
            return Ok(Some(ordered::Walked {
                rows: Vec::new(),
                seen: 0,
                full_scan: false,
            }));
        }
        // When planning already pre-fetched all candidate keys for a rare token (<= FEW_LOOKUPS)
        // or skipped cost-based streaming on a small table (`est: None`), let the standard
        // `run_table_scan` + `filter_rows` path handle it directly without cursor setup overhead.
        if matches!(
            plan,
            ScanPlan::GinJsonbScan {
                prefetched_keys: Some(_),
                ..
            } | ScanPlan::GinJsonbScan { est: None, .. }
                | ScanPlan::GinTextScan {
                    prefetched_keys: Some(_),
                    ..
                }
                | ScanPlan::GinTextScan { est: None, .. }
        ) {
            return Ok(None);
        }
        let eval_env = RowEnv::empty(params, &self.branch);
        let page_hint = limit.clamp(16, 64);
        let exact_postings = match plan {
            ScanPlan::GinJsonbScan { est, .. } | ScanPlan::GinTextScan { est, .. } => {
                est.is_none_or(|e| e.exact_postings)
            }
            _ => false,
        };
        let mut cursor = match plan {
            ScanPlan::GinJsonbScan {
                index_id,
                needle_expr,
                ranked_tokens,
                ..
            } => {
                if !ranked_tokens.is_empty() {
                    GinCursor::for_contains_ranked(schema.id, *index_id, ranked_tokens, page_hint)
                } else {
                    let needle_val =
                        eval_expr(needle_expr, &eval_env)?.cast_to(&DataType::Jsonb)?;
                    let Value::Jsonb(needle_json) = needle_val else {
                        return Ok(Some(ordered::Walked {
                            rows: Vec::new(),
                            seen: 0,
                            full_scan: false,
                        }));
                    };
                    let Some(c) = GinCursor::for_contains(
                        view,
                        schema.id,
                        *index_id,
                        &needle_json,
                        page_hint,
                    )?
                    else {
                        return Ok(None);
                    };
                    c
                }
            }
            ScanPlan::GinTextScan {
                index_id,
                query_expr,
                term_estimates,
                ..
            } => {
                let Value::TsQuery(query) =
                    eval_expr(query_expr, &eval_env)?.cast_to(&DataType::TsQuery)?
                else {
                    return Ok(Some(ordered::Walked {
                        rows: Vec::new(),
                        seen: 0,
                        full_scan: false,
                    }));
                };
                let ests = (!term_estimates.is_empty()).then_some(term_estimates.as_slice());
                let Some(c) = GinCursor::for_tsquery_with_estimates(
                    view, schema.id, *index_id, &query, ests, page_hint,
                )?
                else {
                    return Ok(None);
                };
                c
            }
            _ => return Ok(None),
        };

        let mut conjuncts = Vec::new();
        if let Some(wc) = where_clause {
            split_and_conjuncts(wc, &mut conjuncts);
        }
        let conditions = self.compile_conditions_guarded(conjuncts, names, params, barrier_prefix);
        let mut mask = if exact_postings {
            // Exact GIN postings almost always pass `WHERE`, so decode each row once instead of
            // partial-decoding the JSONB/text column and decoding the whole row again on acceptance.
            None
        } else {
            Some(vec![false; names.len()])
        };
        for (compiled, _) in &conditions {
            mask = mask.zip(compiled.as_ref()).map(|(mut mask, c)| {
                c.mark_cols(&mut mask);
                mask
            });
        }
        if mask.as_ref().is_some_and(|m| m.iter().all(|&b| b)) {
            mask = None;
        }
        let max_col = mask
            .as_ref()
            .map_or(0, |m| m.iter().rposition(|&b| b).map_or(0, |i| i + 1));

        let rows_dec = RowDecoder::new(schema);
        let mut row_buf = row_not_loaded(schema.id, names.len());
        let mut out = Vec::with_capacity(limit.min(64));
        let mut scan_mem = MemoryReservation::new();
        let mut batch = Vec::new();
        let mut ahead = ReadAhead::default();
        let mut seen = 0usize;
        let mut batch_size = limit.clamp(1, 64);

        loop {
            self.interrupt.check()?;
            batch.clear();
            let want = batch_size.max(limit.saturating_sub(out.len()).min(256));
            let has_more = cursor.next_batch(view, want, &self.interrupt, &mut batch)?;
            let matched_before = out.len();
            for i in 0..batch.len() {
                self.interrupt.tick()?;
                ahead.before(view, batch[i..].iter().map(Vec::as_slice));
                let Some(raw) = view.kv_get(&batch[i])? else {
                    continue;
                };
                seen += 1;
                let accepted = if conditions.is_empty() {
                    rows_dec.decode(&raw)?
                } else {
                    if let Some(m) = &mask {
                        rows_dec.decode_into_mask(&raw, m, max_col, &mut row_buf)?;
                    } else {
                        row_buf = rows_dec.decode(&raw)?;
                    }
                    let row_env = RowEnv {
                        col_names: names,
                        values: &row_buf,
                        types,
                        params,
                        active_branch: &self.branch,
                        outer,
                    };
                    if !self.all_true(&conditions, &row_env, ctes)? {
                        continue;
                    }
                    if mask.is_some() {
                        rows_dec.decode(&raw)?
                    } else {
                        std::mem::take(&mut row_buf)
                    }
                };
                let rk = std::mem::take(&mut batch[i]);
                scan_mem.try_grow_with(|| rk.len() + estimate_row_bytes(&accepted))?;
                out.push((rk, accepted));
                if out.len() >= limit {
                    return Ok(Some(ordered::Walked {
                        rows: out,
                        seen,
                        full_scan: false,
                    }));
                }
            }
            if !has_more {
                break;
            }
            if out.len() == matched_before {
                batch_size = batch_size.saturating_mul(2).min(256);
            }
        }
        Ok(Some(ordered::Walked {
            rows: out,
            seen,
            full_scan: false,
        }))
    }

    /// With a primary key, `ctid` is the position in a full scan. If the query uses it, the scan must
    /// return all rows in the order of their keys, or else the same row would have several.
    fn has_positional_ctid(&self, table: &TableSchema, name: &str) -> bool {
        table.has_pk_row_key() && self.ctid_use.borrow().may_be_of(name)
    }

    /// Returns the previous one.
    fn set_ctid_use(&self, ctid_use: CtidUse) -> CtidUse {
        self.needs_ctid.set(ctid_use.anywhere);
        self.ctid_use.replace(ctid_use)
    }

    /// `scan_table_factor` for a table. It is a function of its own to need less stack for views.
    #[allow(clippy::too_many_arguments, clippy::type_complexity)]
    fn scan_table(
        &self,
        view: &dyn KvView,
        snapshot: Option<&Arc<ReadSnapshot>>,
        track_standalone: bool,
        is_as_of: bool,
        tbl: &TableSchema,
        qual: &str,
        alias: Option<&str>,
        used: Option<&UsedNames<'_>>,
        where_clause: Option<&Expr>,
        order_by: &[OrderByExpr],
        limit_hint: Option<usize>,
        params: &[Value],
        ctes: &CteMap,
        // These are only for `tf` itself, not for what a view or subquery in its place reads.
        asked: Option<&Asked<'_>>,
        known_rows: &[KnownRows],
    ) -> SqlResult<(
        Vec<(Option<String>, String)>,
        Vec<DataType>,
        Vec<Vec<Value>>,
    )> {
        if tbl.is_unpopulated_matview() {
            return Err(SqlError::matview_not_populated(&tbl.name));
        }
        let mode = self.scan_mode.take();
        let mut names = column_bindings(tbl, qual);
        let mut types = column_types(tbl);
        let rls_pred = self.rls_using_predicate(tbl, qual, rls::RlsCommand::Select)?;
        let rls_active = rls_pred.is_some();
        let rls_needs_eval = rls_pred
            .as_ref()
            .is_some_and(|p| rls::rls_needs_eval_row(p) || rls::rls_and_may_lose_error(p));
        // Fast short-circuit for default-deny (`false`) when RLS is active with no permissive policy.
        if matches!(rls_pred, Some(Expr::Literal(Value::Bool(false)))) {
            if let Some(asked) = asked {
                asked.where_done.set(true);
            }
            if self.needs_ctid.get() {
                system_columns::bind(&mut names, &mut types, qual);
            }
            return Ok((names, types, Vec::new()));
        }
        // When RLS is active, keep all columns decoded so policy predicates never see pruned NULLs,
        // and disable streaming (`offer`) so unfiltered rows are never streamed to the client.
        let used = used.filter(|_| !rls_active);
        // Bind outer-row column values (for correlated subqueries / LATERAL) into literals
        // so `plan_table_scan` can use PK/secondary indexes instead of O(N*M) SeqScans.
        let outer = self.outer();
        let binds = self.may_use_outer(&outer);
        let stats_lookup = self.stats_lookup();
        let planning = Planning {
            view,
            env: &RowEnv::empty(params, &self.branch),
            interrupt: &self.interrupt,
            max_lookup_cost: u64::MAX,
            known_rows,
            stats: (!is_as_of).then_some(&stats_lookup as _),
        };
        let empty_ctes_scan = CteMap::new();
        let rls_resolved = match rls_pred.as_ref().filter(|_| !rls_needs_eval) {
            Some(pred) => {
                Some(self.resolve_condition(pred, "POLICY", &names, &types, &empty_ctes_scan)?)
            }
            None => None,
        };
        // Security barrier: split user `WHERE` conjuncts into leakproof vs barrier predicates.
        // Only leakproof user conjuncts may join `rls_pred` (policy strictly on the LEFT) for
        // index selection, ordered/LIMIT walks, top-K, and parallel scans. Any non-leakproof user
        // conjunct (or subquery/UDF policy) stays behind the barrier and runs strictly AFTER RLS.
        let rls_split = if rls_active {
            let split_outer: &[OuterRow] = if binds { &outer } else { &[] };
            let in_subquery_budget =
                if outer.is_empty() && where_clause.is_some_and(rls::has_in_subquery) {
                    self.rls_in_subquery_budget(
                        &planning,
                        tbl,
                        alias,
                        rls_resolved.as_deref(),
                        rls_needs_eval,
                        params,
                        split_outer,
                    )?
                } else {
                    None
                };
            let ctx = rls::RlsSplitCtx {
                session: self,
                names: &names,
                types: &types,
                outer: split_outer,
                params,
                ctes: Some(ctes),
                allow_subquery_eval: true,
                in_subquery_budget,
            };
            Some(rls::split_where_for_rls(where_clause, &ctx)?)
        } else {
            None
        };
        let has_barrier_user = rls_split.as_ref().is_some_and(|s| s.has_barrier_user);
        let barrier_split = rls_active
            && (rls_needs_eval
                || has_barrier_user
                || (rls::force_old_rls_eval() && where_clause.is_some()));
        // When RLS is active without `rls_needs_eval`, fold policy + leakproof user WHERE ONCE so
        // `barrier_prefix` is the exact top-level AND conjunct count of the policy after index
        // folding, keeping policy strictly left of all user predicates without double resolution.
        let (rls_combined_idx, barrier_prefix) =
            if let (Some(rls_res), Some(split)) = (&rls_resolved, &rls_split) {
                let rls_for_idx = if matches!(
                    &**rls_res,
                    Expr::Binary {
                        left,
                        op: BinaryOp::Eq
                            | BinaryOp::Neq
                            | BinaryOp::Lt
                            | BinaryOp::Lte
                            | BinaryOp::Gt
                            | BinaryOp::Gte,
                        right,
                    } if matches!(&**left, Expr::Identifier(_) | Expr::CompoundIdent(_))
                        && matches!(&**right, Expr::Literal(_))
                ) {
                    rls_res.as_ref().clone()
                } else {
                    self.condition_for_indexes((tbl, qual), rls_res, params)
                        .into_owned()
                };
                let prefix = rls::count_and_conjuncts(&rls_for_idx);
                let user_for_idx = match &split.leakproof_user {
                    Some(uw) => {
                        let user_res =
                            self.resolve_condition(uw, "WHERE", &names, &types, &empty_ctes_scan)?;
                        Some(
                            self.condition_for_indexes((tbl, qual), &user_res, params)
                                .into_owned(),
                        )
                    }
                    None => None,
                };
                (
                    rls::combine_rls_and_where(Some(rls_for_idx), user_for_idx.as_ref()),
                    prefix,
                )
            } else {
                (None, 0)
            };
        let resolved_other = if rls_combined_idx.is_none() {
            let src = match &rls_split {
                Some(split) => split.leakproof_user.as_ref(),
                None => where_clause,
            };
            match src {
                Some(wc) => Some(self.resolve_condition(
                    wc,
                    "WHERE",
                    &names,
                    &types,
                    if rls_active { &empty_ctes_scan } else { ctes },
                )?),
                None => None,
            }
        } else {
            None
        };
        let own_where = rls_combined_idx.as_ref().or(resolved_other.as_deref());
        if let Some(asked) = asked
            && !barrier_split
        {
            asked.where_resolved.set(true);
        }
        let limit_hint = limit_hint.filter(|_| {
            !barrier_split && {
                !self.limit_depends_on_time(own_where, order_by, (tbl, alias), params)
            }
        });
        let by_position = self.has_positional_ctid(tbl, qual);
        let target = Target {
            table: tbl,
            alias,
            names: &names,
            types: &types,
        };
        let known_where = match own_where {
            Some(wc) if !by_position && !rls_active => {
                self.with_known_values(&planning, target, wc, ctes, true)?
            }
            _ => None,
        };
        // An index could have used the value, but the table is read. All cores do that sooner than one
        // that sends the rows in parts.
        let is_known_for_key = known_where.is_some()
            && own_where.is_some_and(|wc| known_values::has_operand(wc, target));
        let for_indexes = |c| self.condition_for_indexes((tbl, qual), c, params);
        let where_clause = if rls_combined_idx.is_some() {
            rls_combined_idx.as_ref().map(Cow::Borrowed)
        } else {
            (known_where.as_ref().or(own_where)).map(for_indexes)
        };
        let where_clause = where_clause.as_deref();
        let reads = OuterReads::default();
        let bind = |e: &Expr| bind_outer_refs(e, tbl, alias, &outer, &reads);
        let bound_where = where_clause.filter(|_| binds).map(|wc| {
            let bound = bind(wc);
            if !reads.is_empty() {
                self.condition_for_indexes((tbl, qual), &bound, params)
                    .into_owned()
            } else {
                bound
            }
        });
        let resolved_order_by =
            self.order_by_for_indexes((tbl, qual), (&names, &types), order_by, ctes)?;
        let bound_order_by: Option<Vec<OrderByExpr>> = binds.then(|| {
            let bind = |o: &OrderByExpr| OrderByExpr {
                expr: bind(&o.expr),
                ..o.clone()
            };
            resolved_order_by.iter().map(bind).collect()
        });
        let effective_where = bound_where.as_ref().or(where_clause);
        let where_uses_sys = effective_where.is_some_and(|w| expr_uses_ctid(w).anywhere);
        let mut columns = used.and_then(|u| u.columns_of(qual, tbl));

        let filter = effective_where.filter(|_| used.is_some() && !by_position && !where_uses_sys);
        if let Some(where_clause) = filter {
            let all = || Columns::new(tbl.id, vec![true; tbl.columns.len()]);
            columns = Some(columns.unwrap_or_else(all).with_filter(LazyFilter {
                where_clause,
                table: tbl,
                names: &names,
                params,
                made: OnceLock::new(),
            }));
        }
        let columns_view = columns.map(|c| RowColumnsView::new(view, tbl, c));
        let row_view: &dyn KvView = match &columns_view {
            Some(v) => v,
            None => view,
        };
        let mut was_full_scan = false;
        let own_order_by = order_by;
        let order_by = bound_order_by
            .as_deref()
            .unwrap_or(resolved_order_by.as_ref());
        let limit = limit_hint.filter(|_| !by_position && !where_uses_sys);
        let plan = |wc, order_by| plan_table_scan(&planning, tbl, alias, wc, order_by, limit);
        let (wc, order_by) = match by_position {
            true => (None, &[][..]),
            false => (effective_where, order_by),
        };
        let mut base = plan(wc, order_by)?;
        // HNSW's internal `NearestRows::passes` uses `eval_expr` without session state, so it
        // cannot evaluate unfolded session functions (`current_user`, `current_setting`) or RLS
        // subqueries/UDFs reliably; fall back to SeqScan when RLS is active on the table.
        if rls_active && matches!(base, ScanPlan::HnswVectorScan { .. }) {
            base = ScanPlan::SeqScan {
                table: tbl.name.clone(),
                limit_pushdown: None,
            };
        }
        let mut planned_where = where_clause;
        let own_where = (known_where.as_ref().and(own_where)).map(for_indexes);
        if let Some(own) = own_where.as_deref() {
            let bound = binds.then(|| bind(own));
            let wc = Some(bound.as_ref().unwrap_or(own));
            let own_base = plan_table_scan(&planning, tbl, alias, wc, order_by, limit)?;
            if !self.is_worth_values(&planning, tbl, &base, &own_base)? {
                // A walk that stops at the limit can still use the values.
                (base, planned_where) = (own_base, Some(own));
            }
        }
        // If the plan alone tells which rows it reads, it can be compared.
        let bound_plan = (reads.are_news() && base.decides_rows()).then(|| format!("{base:?}"));
        let tracks_reads = self.is_tracking_reads()
            || (self.tx.as_ref()).is_some_and(|tx| tx.isolation == IsolationLevel::Serializable);
        let allow_exists = limit.is_some()
            && !by_position
            && !barrier_split
            && !tracks_reads
            && match wc {
                Some(w) if ordered::expr_has_exists(w) => self.all_exists_read_only(w)?,
                _ => false,
            };
        let mut ordered = if !by_position && !where_uses_sys {
            if allow_exists {
                ordered::plan_ordered_scan_with_exists(
                    Some(&planning),
                    tbl,
                    alias,
                    wc,
                    order_by,
                    limit,
                    &base,
                )?
            } else {
                plan_ordered_scan(Some(&planning), tbl, alias, wc, order_by, limit, &base)?
            }
        } else {
            None
        };
        if let (ScanMode::FirstRows(max_waste), Some(scan)) = (mode, &mut ordered) {
            scan.may_give_up(max_waste);
        }
        // The rows that match, if all of the table has to be read for them. Conditions with values of
        // an enclosing query run later, which notes that the result depends on these.
        let own_where = if barrier_split && rls_needs_eval {
            None
        } else {
            where_clause.filter(|_| !by_position && !where_uses_sys)
        };
        let select = (asked.and_then(|a| a.select))
            .filter(|_| {
                !rls_active
                    && !by_position
                    && !is_as_of
                    && !self.needs_ctid.get()
                    && outer.is_empty()
            })
            .and_then(|items| parallel_filter::Selected::new(items, &names));
        let matching = |max_bytes, force_sets: bool| match &base {
            ScanPlan::SeqScan {
                limit_pushdown: None,
                ..
            } if own_where.is_some() || select.is_some() => {
                let columns = columns_view.as_ref().map(|v| &v.columns);
                let from = (tbl, &names[..], &types[..]);
                let may_have_sets =
                    !is_as_of && (force_sets || limit.is_none() || !own_order_by.is_empty());
                let empty_ctes = CteMap::new();
                let match_ctes = if rls_active { &empty_ctes } else { ctes };
                self.scan_matching(
                    from,
                    own_where,
                    select.as_ref(),
                    columns,
                    snapshot,
                    max_bytes,
                    params,
                    match_ctes,
                    may_have_sets,
                    barrier_prefix,
                )
            }
            _ => Ok(None),
        };
        let offer = (asked.and_then(|a| a.offer)).filter(|_| {
            let is_scan = matches!(base, ScanPlan::SeqScan { .. });
            !rls_active && !by_position && !self.needs_ctid.get() && !(is_scan && is_known_for_key)
        });
        // Only a large result is worth sending in parts.
        let few = match offer {
            Some(_) if limit.is_none() && stream::is_key_order(tbl, alias, order_by) => {
                matching(Some(stream::few_bytes()), false)?
            }
            _ => None,
        };
        let first_part = match offer.filter(|_| few.is_none()) {
            None => None,
            Some(offer) => self.scan_first_part(
                offer,
                &base,
                &stream::FirstPart {
                    view,
                    table: tbl,
                    alias,
                    names: &names,
                    types: &types,
                    where_clause: wc,
                    order_by,
                    limit,
                    params,
                    columns: columns_view.as_ref().map(|v| &v.columns),
                    snapshot,
                    is_as_of,
                },
            )?,
        };
        let allow_skip_row_fetch = !rls_active
            && !by_position
            && !tracks_reads
            && !self.needs_ctid.get()
            && !self.read_all_columns.get()
            && asked.is_some_and(|a| a.skip_row_fetch);
        let walked = match &ordered {
            _ if barrier_split || first_part.is_some() || few.is_some() => None,
            // Rows that are read before a walk gives up count as read, too.
            Some(scan) if !tracks_reads || scan.other.is_none() || scan.starts_at_lookup() => self
                .try_plan(|| {
                    ordered::run(
                        self,
                        scan,
                        row_view,
                        tbl,
                        alias,
                        wc,
                        params,
                        ctes,
                        barrier_prefix,
                        allow_skip_row_fetch,
                    )
                })?,
            _ => None,
        };
        let walked = if walked.is_none()
            && first_part.is_none()
            && few.is_none()
            && !barrier_split
            && !rls_needs_eval
            && !tracks_reads
            && order_by.is_empty()
            && mode == ScanMode::Any
            && let Some(cap) = limit
            && matches!(
                &base,
                ScanPlan::GinJsonbScan { .. } | ScanPlan::GinTextScan { .. }
            ) {
            self.scan_gin_limit(
                &base,
                row_view,
                tbl,
                &names,
                &types,
                wc,
                cap,
                params,
                &outer,
                ctes,
                barrier_prefix,
            )?
        } else {
            walked
        };
        let mut where_done = walked.is_some();
        let mut rls_checked_by_matching = false;
        let mut is_selected = false;
        if matches!(mode, ScanMode::FirstRows(_)) {
            let Some(walked) = &walked else {
                reads.not_used();
                return Ok((names, types, Vec::new()));
            };
            self.first_rows_read.set(walked.seen);
        }
        let base_at_most_one = plan_is_at_most_one_row(&base, tbl);
        let mut scanned = match (first_part, walked) {
            (Some(rows), _) => rows,
            (None, Some(walked)) => {
                was_full_scan = walked.full_scan;
                // This has applied WHERE with the outer values in it. If a row passed, they were
                // needed. If none did, that may have other reasons.
                if walked.rows.is_empty() {
                    reads.chose_rows();
                } else {
                    drop(reads);
                }
                self.count_read(view, tbl.id, Some(walked.seen))?;
                walked.rows
            }
            (None, None) => {
                // Not for each row of an enclosing query again.
                let known_keys = match wc {
                    Some(_) if !rls_active && outer.is_empty() && few.is_none() => {
                        let target = (tbl, qual);
                        self.plan_known_keys(target, Some(&base), wc, None, None, params, ctes)?
                    }
                    _ => None,
                };
                // Early-stopping sequential scan for `WHERE ... IN (SELECT ...) LIMIT k` (and
                // `ORDER BY pk LIMIT k`), avoiding full-table materialization.
                let limited_order = if let Some(cap) = limit
                    && cap > 0
                    && few.is_none()
                    && known_keys.is_none()
                    && !is_as_of
                    && !self.is_as_of_pinned()
                    && !tracks_reads
                    && !by_position
                    && !self.needs_ctid.get()
                    && outer.is_empty()
                    && !barrier_split
                    && matches!(
                        base,
                        ScanPlan::SeqScan {
                            limit_pushdown: None,
                            ..
                        }
                    )
                    && own_where.is_some_and(has_real_subquery)
                {
                    if own_order_by.is_empty() {
                        Some((cap, false))
                    } else if let Some(backwards) = stream::key_order(tbl, alias, own_order_by) {
                        let has_odd = match tbl.primary_key.first() {
                            Some(&c) => ordered::has_odd_keys(
                                view,
                                &row_prefix(tbl.id),
                                &tbl.columns[c].data_type,
                            )?,
                            None => false,
                        };
                        (!has_odd).then_some((cap, backwards))
                    } else {
                        None
                    }
                } else {
                    None
                };
                let limited = if let Some((cap, backwards)) = limited_order {
                    let columns = columns_view.as_ref().map(|v| &v.columns);
                    let empty_ctes = CteMap::new();
                    let match_ctes = if rls_active { &empty_ctes } else { ctes };
                    self.scan_matching_limit(
                        (tbl, &names[..], &types[..]),
                        own_where.expect("own_where checked above"),
                        columns,
                        row_view,
                        snapshot,
                        cap,
                        backwards,
                        params,
                        match_ctes,
                        barrier_prefix,
                    )?
                } else {
                    parallel_filter::LimitedMatch::None
                };
                if let parallel_filter::LimitedMatch::Done(rows) = limited {
                    where_done = true;
                    self.count_read(view, tbl.id, Some(rows.len()))?;
                    reads.not_used();
                    rows
                } else {
                    let force_sets =
                        matches!(limited, parallel_filter::LimitedMatch::FallbackParallel);
                    // If many match, reading them for the first ones alone needs less memory.
                    let is_top_k = mode == ScanMode::Any && !order_by.is_empty();
                    let max_bytes = limit.filter(|_| is_top_k).map(|_| stream::few_bytes());
                    let found = match (few, &known_keys) {
                        (None, None) => matching(max_bytes, force_sets)?,
                        (few, _) => few,
                    };
                    let (base, wc) = match &known_keys {
                        Some((plan, keys)) => (plan.clone(), Some(keys)),
                        None => (base, wc),
                    };
                    let streamed = match limit {
                        Some(cap) if is_top_k && found.is_none() => {
                            self.scan_top_k(topk::TopKScanParams {
                                view,
                                row_view,
                                snapshot,
                                track_standalone,
                                is_as_of,
                                table: tbl,
                                alias,
                                names: &names,
                                types: &types,
                                columns: columns_view.as_ref().map(|v| &v.columns),
                                base: &base,
                                where_clause: wc,
                                barrier_prefix,
                                order_by,
                                limit: cap,
                                in_table_order: ordered.as_ref().is_some_and(|scan| scan.sorted),
                                params,
                                ctes,
                            })?
                        }
                        _ => None,
                    };
                    if let Some(topk_scan) = streamed {
                        was_full_scan = topk_scan.full_scan;
                        where_done = true;
                        if topk_scan.rows.is_empty() {
                            reads.chose_rows();
                        } else {
                            drop(reads);
                        }
                        self.count_read(view, tbl.id, (!was_full_scan).then_some(topk_scan.seen))?;
                        topk_scan.rows
                    } else {
                        let rows = if let Some(found) = found {
                            was_full_scan = true;
                            where_done = found.is_checked;
                            // Under `barrier_split`, `own_where` is the exact resolved `rls_pred`
                            // (when `!rls_needs_eval && !by_position`). If `scan_matching` checked
                            // every conjunct of it, skip re-evaluating the same predicate per row.
                            rls_checked_by_matching = found.is_checked
                                && barrier_split
                                && own_where.is_some()
                                && !rls_needs_eval
                                && !by_position
                                && !rls::force_old_rls_eval();
                            is_selected = found.is_selected;
                            found.rows
                        } else {
                            let scan_cover = if !by_position
                                && !barrier_split
                                && known_keys.is_none()
                                && known_where.is_none()
                            {
                                wc.and_then(|w| {
                                    index_count::scan_covers_where(
                                        &base,
                                        tbl,
                                        alias,
                                        w,
                                        &RowEnv::empty(params, &self.branch),
                                    )
                                })
                            } else {
                                None
                            };
                            let mut rows = run_table_scan(
                                base,
                                row_view,
                                tbl,
                                alias,
                                wc,
                                order_by,
                                params,
                                &self.branch,
                                &self.interrupt,
                                &mut was_full_scan,
                            )?;
                            if let Some(cover) = scan_cover
                                && !was_full_scan
                            {
                                if let index_count::WhereCover::VerifyCols(checks) = cover {
                                    rows.retain(|(_, row)| {
                                        checks.iter().all(|(c, want)| {
                                            row.get(*c).is_some_and(|v| {
                                                !v.is_null()
                                                    && v.cmp_sql(want)
                                                        == Some(std::cmp::Ordering::Equal)
                                            })
                                        })
                                    });
                                }
                                where_done = true;
                            }
                            rows
                        };
                        self.count_read(view, tbl.id, (!was_full_scan).then_some(rows.len()))?;
                        if where_done && !barrier_split && !was_full_scan {
                            if rows.is_empty() {
                                reads.chose_rows();
                            } else {
                                drop(reads);
                            }
                        } else {
                            // Outer values that only take part in WHERE are looked up when it runs. Here those
                            // count that may decide what to read from the index.
                            let own =
                                || plan(planned_where, own_order_by).map(|own| format!("{own:?}"));
                            if was_full_scan
                                || bound_plan.is_some_and(|b| own().is_ok_and(|own| own == b))
                            {
                                reads.not_used();
                            } else {
                                reads.chose_rows();
                            }
                        }
                        rows
                    }
                }
            }
        };
        let is_sorted = ordered.is_some_and(|scan| scan.sorted);
        if mode != ScanMode::Any || known_where.is_some() || is_sorted {
            // Rows that tie in `ORDER BY` stay in this order, whichever way they were found.
            scanned.sort_by(|(a, _), (b, _)| a.cmp(b));
        }
        // Always enforce RLS before returning from `scan_table` unless the scan already checked
        // the exact RLS predicate (`where_done` without barrier split, or `scan_matching` checking
        // the exact `rls_pred` under `barrier_split`).
        let rls_already_checked =
            !rls_needs_eval && ((where_done && !barrier_split) || rls_checked_by_matching);
        if let Some(asked) = asked {
            asked.where_done.set(where_done && !barrier_split);
            asked.is_selected.set(is_selected);
        }
        if was_full_scan && self.is_tracking_reads() {
            self.record_full_table_scan(&tbl.name);
        }
        let rls_to_check = rls_pred.as_ref().filter(|_| !rls_already_checked);
        // Hardly any query uses it, and it would be a text for each row.
        if !self.needs_ctid.get() {
            let mut rows = Vec::with_capacity(scanned.len());
            if let Some(pred) = rls_to_check
                && !scanned.is_empty()
            {
                if base_at_most_one || scanned.len() <= rls::RLS_PREPARE_AFTER {
                    for (_, r) in scanned {
                        if self.eval_rls_row(tbl, qual, pred, &r, params)? {
                            rows.push(r);
                        }
                    }
                } else {
                    let mut iter = scanned.into_iter();
                    for (_, r) in iter.by_ref().take(rls::RLS_PREPARE_AFTER) {
                        if self.eval_rls_row(tbl, qual, pred, &r, params)? {
                            rows.push(r);
                        }
                    }
                    let mut check = rls::PreparedRlsCheck::new(tbl, qual, pred);
                    let _guard = check.begin_loop(self, params)?;
                    for (_, r) in iter {
                        if check.check_row_in_loop(self, &r, params)? {
                            rows.push(r);
                        }
                    }
                }
            } else {
                for (_, r) in scanned {
                    rows.push(r);
                }
            }
            return Ok((names, types, rows));
        }
        system_columns::bind(&mut names, &mut types, qual);
        let mut rows = Vec::with_capacity(scanned.len());
        if let Some(pred) = rls_to_check
            && !scanned.is_empty()
        {
            if base_at_most_one || scanned.len() <= rls::RLS_PREPARE_AFTER {
                for (i, (rk, mut r)) in scanned.into_iter().enumerate() {
                    if !self.eval_rls_row(tbl, qual, pred, &r, params)? {
                        continue;
                    }
                    self.append_system_columns(view, tbl, &rk, i, &mut r)?;
                    rows.push(r);
                }
            } else {
                let mut iter = scanned.into_iter().enumerate();
                for (i, (rk, mut r)) in iter.by_ref().take(rls::RLS_PREPARE_AFTER) {
                    if !self.eval_rls_row(tbl, qual, pred, &r, params)? {
                        continue;
                    }
                    self.append_system_columns(view, tbl, &rk, i, &mut r)?;
                    rows.push(r);
                }
                let mut check = rls::PreparedRlsCheck::new(tbl, qual, pred);
                let _guard = check.begin_loop(self, params)?;
                for (i, (rk, mut r)) in iter {
                    if !check.check_row_in_loop(self, &r, params)? {
                        continue;
                    }
                    self.append_system_columns(view, tbl, &rk, i, &mut r)?;
                    rows.push(r);
                }
            }
        } else {
            for (i, (rk, mut r)) in scanned.into_iter().enumerate() {
                self.append_system_columns(view, tbl, &rk, i, &mut r)?;
                rows.push(r);
            }
        }
        Ok((names, types, rows))
    }

    /// The values of `generate_series(start, stop [, step])`, and their type. With a `limit`, only
    /// the first ones.
    fn generate_series(
        &self,
        args: &[&Expr],
        env: &RowEnv<'_>,
        types: &[DataType],
        limit: Option<usize>,
        ctes: &CteMap,
    ) -> SqlResult<(DataType, Vec<Value>)> {
        let bad = |message: &str| SqlError::Pg {
            code: "22023",
            message: message.into(),
        };
        let zero_step = || bad("step size cannot equal zero");
        let (vals, known) = self.with_types(env.col_names, types, ctes, |tenv| {
            let known: Vec<_> = args.iter().map(|e| static_type(e, tenv)).collect();
            let vals = args.iter().map(|e| self.eval_expr_full(e, env, ctes));
            (vals.collect::<SqlResult<Vec<_>>>(), known)
        });
        let vals = vals?;
        let known: Vec<_> = (known.into_iter().zip(&vals))
            .map(|(t, v)| {
                t.or_else(|| (!matches!(v, Value::Null | Value::Text(_))).then(|| v.data_type()))
            })
            .collect();
        let data_type = series_type(&known);
        let mut series_mem = MemoryReservation::new();
        let mut out = Vec::new();
        // Whether there may be another value.
        let goes_on = |out: &Vec<Value>| {
            self.interrupt.tick()?;
            if limit.is_some_and(|l| out.len() >= l) {
                return Ok(false);
            }
            if out.len() < MAX_SERIES {
                return Ok(true);
            }
            Err(SqlError::Pg {
                code: "54000",
                message: format!("generate_series() can have at most {MAX_SERIES} rows"),
            }
            .with_hint("Use a LIMIT, or several shorter series."))
        };
        if vals.iter().any(Value::is_null) {
            return Ok((data_type, out));
        }
        let [start, stop, step @ ..] = &vals[..] else {
            return Err(SqlError::Pg {
                code: "42883",
                message: "function generate_series() needs a start and a stop".into(),
            });
        };
        let (start, stop) = (start.cast_to(&data_type)?, stop.cast_to(&data_type)?);
        if let (Some(mut cur), Some(end)) = (start.as_timestamp_us(), stop.as_timestamp_us()) {
            let step_and_zone = step;
            let step = match step.first() {
                Some(v) => match v.cast_to(&DataType::Interval)? {
                    Value::Interval(iv) => iv,
                    _ => return Err(zero_step()),
                },
                None => {
                    return Err(SqlError::Pg {
                        code: "42883",
                        message: "generate_series() of timestamps needs a step".into(),
                    });
                }
            };
            if step.infinity().is_some() {
                return Err(bad("step size cannot be infinite"));
            }
            let dir = step.total_micros_for_cmp().signum();
            if dir == 0 {
                return Err(zero_step());
            }
            let _zone = match step_and_zone.get(1) {
                Some(zone) => Some(time_zone::use_named(zone)?),
                None => None,
            };
            while (if dir > 0 { cur <= end } else { cur >= end }) && goes_on(&out)? {
                series_mem.try_grow(std::mem::size_of::<Value>())?;
                out.push(match data_type {
                    DataType::Timestamp => Value::LocalTimestamp(cur),
                    _ => Value::Timestamp(cur),
                });
                cur = match data_type {
                    DataType::Timestamp => step.add_to_timestamp_us(cur)?,
                    _ => time_zone::add_interval(cur, step)?,
                };
            }
            return Ok((data_type, out));
        }
        let one = Value::Int64(1);
        let step = step.first().unwrap_or(&one).cast_to(&data_type)?;
        if let (Value::Int64(start), Value::Int64(stop), Value::Int64(step)) =
            (&start, &stop, &step)
        {
            let (start, stop, step) = (*start, *stop, *step);
            if step == 0 {
                return Err(zero_step());
            }
            let mut next = Some(start);
            while let Some(cur) = next.filter(|c| if step > 0 { *c <= stop } else { *c >= stop })
                && goes_on(&out)?
            {
                series_mem.try_grow(std::mem::size_of::<Value>())?;
                out.push(Value::Int64(cur));
                next = cur.checked_add(step);
            }
            return Ok((data_type, out));
        }
        let num = |v: &Value| Ok::<_, SqlError>(v.as_numeric()?.unwrap_or_else(PgNumeric::zero));
        let (mut cur, stop, step) = (num(&start)?, num(&stop)?, num(&step)?);
        if ![&cur, &stop, &step].iter().all(|n| n.is_finite()) {
            return Err(bad("start, stop and step values cannot be NaN or infinity"));
        }
        if step.is_zero() {
            return Err(zero_step());
        }
        let up = step > PgNumeric::zero();
        while (if up { cur <= stop } else { cur >= stop }) && goes_on(&out)? {
            let val = Value::Numeric(cur.clone());
            series_mem.try_grow_with(|| estimate_value_bytes(&val))?;
            out.push(val);
            cur = cur.add(&step)?;
        }
        Ok((data_type, out))
    }

    /// The conditions of `WHERE` for use before the joins of `sel`.
    fn early_where<'a>(
        &self,
        sel: &'a SelectStmt,
        conjuncts: &[&'a Expr],
        outer: &Arc<Vec<OuterRow>>,
        params: &'a [Value],
        ctes: &CteMap,
    ) -> EarlyWhere<'a> {
        // Compute `'t'::regclass` and the like once. If that fails, `WHERE` reports it.
        let fold = |side: &Expr| -> Option<Box<Expr>> {
            if !is_constant_cast(side) {
                return Some(Box::new(side.clone()));
            }
            let env = RowEnv::empty(params, &self.branch);
            let value = self.eval_expr_full(side, &env, ctes).ok()?;
            Some(Box::new(Expr::Literal(value)))
        };
        let fold_all = |conditions: &[&'a Expr]| {
            let folded = conditions.iter().map(|&c| match c {
                Expr::Binary { left, op, right }
                    if is_constant_cast(left) || is_constant_cast(right) =>
                {
                    match (fold(left), fold(right)) {
                        (Some(left), Some(right)) => Cow::Owned(Expr::Binary {
                            left,
                            op: *op,
                            right,
                        }),
                        _ => Cow::Borrowed(c),
                    }
                }
                _ => self.fold_unresolved(c, params, ctes),
            });
            folded.collect()
        };
        EarlyWhere {
            sel,
            conjuncts: fold_all(conjuncts),
            of_joins: fold_all(&on_one_table(sel)),
            outer: Arc::clone(outer),
            params,
            keeps_order: false,
            budget: None,
        }
    }

    /// The conditions in `early` for the last `width` columns of `names`, except for those in
    /// `used`, which have been checked.
    fn early_filter<'a>(
        &self,
        early: &'a EarlyWhere<'_>,
        (names, types): (&[(Option<String>, String)], &[DataType]),
        width: usize,
        used: &[bool],
        ctes: &CteMap,
    ) -> SqlResult<EarlyFilter<'a>> {
        let start = names.len() - width;
        let conditions = early.on_last_indexed(names, width, used);
        let (names, types) = (&names[start..], &types[start..]);
        let mut filter = EarlyFilter::default();
        for (i, c) in conditions {
            // An invalid condition is reported when `WHERE` runs. The types of outer columns are
            // only known before their values are filled in.
            match self.resolve_condition(c, "WHERE", names, types, ctes) {
                Ok(c) => {
                    filter.add_indexed(early, &c, names, (i < used.len()).then_some(i));
                }
                Err(e) if e.is_needs_offload() => return Err(e),
                Err(_) => {}
            }
        }
        Ok(filter)
    }

    /// How many of the first joins are commas (or `CROSS JOIN`s) that [`Self::join_commas`] can do.
    fn leading_commas(&self, joins: &[Join]) -> usize {
        // RIGHT and FULL joins make up rows for those that are missing on the left.
        if (joins.iter()).any(|j| matches!(j.join_type, JoinType::Right | JoinType::Full)) {
            return 0;
        }
        let is_comma = |j: &&Join| j.join_type == JoinType::Cross && !is_lateral(&j.right);
        joins.iter().take_while(is_comma).count()
    }

    /// Join the tables of `FROM a, b, c` from left to right. Before building a product, look for a
    /// connected table that [`may_go_first`]. Columns, and rows if the order changed, come out as if
    /// joined from left to right. Conditions that need no further check are marked in `used`. The
    /// limit comes with the joins that follow.
    fn join_commas(
        &self,
        mut tables: Vec<Relation>,
        early: &EarlyWhere<'_>,
        used: &mut [bool],
        (limit, later): (JoinLimit, &[Join]),
        params: &[Value],
        ctes: &CteMap,
    ) -> SqlResult<Relation> {
        let (mut names, mut types) = (Vec::new(), Vec::new());
        let mut starts = Vec::new();
        let mut filters = Vec::new();
        let mut checked = Vec::new();
        for (table_names, table_types, rows) in &mut tables {
            starts.push(names.len());
            let width = table_names.len();
            names.append(table_names);
            types.append(table_types);
            let filter = self.early_filter(early, (&names, &types), width, used, ctes)?;
            filter.keep_own_checked(rows, &self.interrupt, &mut checked)?;
            filters.push(filter);
        }
        // If a table has no rows anyway, it does not matter what outer values leave out.
        for (i, filter) in filters.into_iter().enumerate() {
            if tables.iter().any(|t| t.2.is_empty()) {
                filter.outer_reads.not_used();
            } else {
                filter.keep_by_outer_checked(
                    &mut tables[i].2,
                    &self.interrupt,
                    Some(&mut checked),
                )?;
            }
        }
        if tables.iter().any(|t| t.2.is_empty()) {
            return Ok((names, types, Vec::new()));
        }
        for i in checked {
            used[i] = true;
        }
        // (table, column in it) of both sides
        let place = |column: usize| {
            let table = starts.partition_point(|s| *s <= column) - 1;
            (table, column - starts[table])
        };
        let mut equal = Vec::new();
        for (i, a, b) in equal_columns(early, &names) {
            let (a, b) = (place(a), place(b));
            if a.0 == b.0 {
                continue;
            }
            let keys = JoinKeys::for_columns(&tables[a.0].2, a.1, &tables[b.0].2, b.1)?;
            equal.push((a, b, keys));
            used[i] = true;
        }
        let ends = (starts[1..].iter().copied()).chain([names.len()]);
        let widths: Vec<usize> = ends.zip(&starts).map(|(end, start)| end - start).collect();
        let columns = (&names[..], &types[..], &starts[..]);
        self.add_comma_keys(&mut tables, columns, early, &mut equal, used, params, ctes)?;
        for (_, _, keys) in &mut equal {
            keys.keep_left_order = early.keeps_order;
        }
        // The names of real columns are in `names` by now, those of the tables are for added keys. These
        // come after the real columns, and the result does not have them.
        let row_widths: Vec<usize> = (tables.iter().zip(&widths))
            .map(|(table, width)| width + table.0.len())
            .collect();
        let has_added = row_widths != widths;
        // Where a joined row has its real columns.
        let real_columns = |of: &Joined| -> Vec<usize> {
            (of.at.iter())
                .flat_map(|&(table, start)| start..start + widths[table])
                .collect()
        };
        let limit = limit.before(later, used);
        let edges: Vec<(usize, usize)> = equal.iter().map(|(a, b, _)| (a.0, b.0)).collect();

        // The conditions between two sets of tables, given where the columns of each start.
        let keys_between = |left: &[(usize, usize)], right: &[(usize, usize)]| -> Vec<JoinKey> {
            let find = |at: &[(usize, usize)], (table, column): (usize, usize)| {
                (at.iter().find(|(t, _)| *t == table)).map(|(_, start)| start + column)
            };
            (equal.iter())
                .filter_map(|&(a, b, keys)| {
                    let (l, r) = (find(left, a).zip(find(right, b)))
                        .or_else(|| find(left, b).zip(find(right, a)))?;
                    Some((l, r, keys))
                })
                .collect()
        };
        // The `last` join leaves out the added keys, if it looks up pairs by hash.
        let join = |left: Joined,
                    right: Joined,
                    limit: Option<usize>,
                    last: bool|
         -> SqlResult<Joined> {
            let keys = keys_between(&left.at, &right.at);
            let (lrows, rrows) = (&left.rows, &right.rows);
            let (lwidth, rwidth) = (left.width, right.width);
            let int = &self.interrupt;
            let rows = if keys.is_empty() || limit.is_some() {
                let cross = JoinType::Cross;
                let index = RowIndex::new(keys, rrows, int)?;
                self.nested_loop_join(
                    lrows,
                    rrows,
                    lwidth,
                    rwidth,
                    cross,
                    &[],
                    index.as_ref(),
                    limit,
                    &[],
                    &[],
                    params,
                    ctes,
                )?
            } else {
                let inner = JoinType::Inner;
                let real = (last && has_added).then(|| [&left, &right].map(&real_columns));
                let mut join_pair = |l: &[Value], r: &[Value]| {
                    let row = match &real {
                        None => joined_row(l, r),
                        Some([from_left, from_right]) => {
                            let mut row = Vec::with_capacity(from_left.len() + from_right.len());
                            row.extend(from_left.iter().map(|i| l[*i].clone()));
                            row.extend(from_right.iter().map(|i| r[*i].clone()));
                            row
                        }
                    };
                    #[cfg(test)]
                    joins::COPIED_VALUES.set(joins::COPIED_VALUES.get() + row.len());
                    Ok(Some(row))
                };
                let pair = &mut join_pair;
                vectorized_hash_join_multi(lrows, rrows, &keys, lwidth, rwidth, inner, pair, int)?
            };
            #[cfg(test)]
            joins::MOST_ROWS.set(joins::MOST_ROWS.get().max(rows.len()));
            Ok(left.with(&right, rows))
        };
        // Groups of connected tables, so that only whole groups are multiplied.
        let mut tables: Vec<Vec<Vec<Value>>> = tables.into_iter().map(|t| t.2).collect();
        let mut done: Option<Joined> = None;
        let mut group = Joined::new(0, row_widths[0], std::mem::take(&mut tables[0]));
        let mut left: Vec<usize> = (1..tables.len()).collect();
        let mut reordered = false;
        while let Some(&first) = left.first() {
            let in_group: Vec<usize> = group.at.iter().map(|(t, _)| *t).collect();
            let candidates = connected(&edges, &in_group, &left);
            let mut next = first;
            if !candidates.contains(&first) {
                for &t in &candidates {
                    let (at, next_at) = ([(t, 0)], [(first, 0)]);
                    let keys = keys_between(&at, &group.at);
                    let next_keys = keys_between(&at, &next_at);
                    let next_rows = tables[first].len();
                    let int = &self.interrupt;
                    if may_go_first(&tables[t], &group.rows, keys, next_rows, &next_keys, int)? {
                        next = t;
                        break;
                    }
                }
            }
            if next != first && !reordered {
                // From here on, rows have to remember their place.
                reordered = true;
                done.iter_mut().for_each(Joined::number_rows);
                group.number_rows();
            }
            left.retain(|t| *t != next);
            let mut table = Joined::new(next, row_widths[next], std::mem::take(&mut tables[next]));
            if reordered {
                table.number_rows();
            }
            if candidates.is_empty() {
                let finished = std::mem::replace(&mut group, table);
                // No condition is left for `done`: all its rows, in this order, start those of the
                // result. Once rows have to be sorted, the first ones are not known.
                let limit = limit.filter(|_| !reordered);
                done = Some(match done {
                    Some(done) => join(done, finished, limit, false)?,
                    None => finished,
                });
            } else {
                let last = !reordered && left.is_empty() && done.is_none();
                group = join(group, table, limit.filter(|_| last), last)?;
            }
            if group.rows.is_empty() {
                return Ok((names, types, Vec::new()));
            }
        }
        let all = match done {
            Some(done) => join(done, group, limit.filter(|_| !reordered), false)?,
            None => group,
        };
        let real = real_columns(&all);
        let mut rows = all.into_rows(&widths, &self.interrupt)?;
        if rows.first().is_some_and(|row| row.len() > names.len()) {
            for row in &mut rows {
                self.interrupt.tick()?;
                let take = |i: &usize| std::mem::replace(&mut row[*i], Value::Null);
                *row = real.iter().map(take).collect();
            }
        }
        Ok((names, types, rows))
    }

    /// Join the pairs of rows that meet `conditions`. With `index`, only try the pairs it finds. With a
    /// `limit`, only the first rows.
    #[allow(clippy::too_many_arguments)]
    fn nested_loop_join(
        &self,
        left_rows: &[Vec<Value>],
        right_rows: &[Vec<Value>],
        lwidth: usize,
        rwidth: usize,
        join_type: JoinType,
        conditions: &[&Expr],
        index: Option<&RowIndex>,
        limit: Option<usize>,
        combined_names: &[(Option<String>, String)],
        combined_types: &[DataType],
        params: &[Value],
        ctes: &CteMap,
    ) -> SqlResult<Vec<Vec<Value>>> {
        let mut out = Vec::new();
        let mut join_mem = MemoryReservation::new();
        let mut matched_right = vec![false; right_rows.len()];
        let wanted = limit.unwrap_or(usize::MAX);
        let widths = (lwidth, rwidth);
        let names = (combined_names, combined_types);
        let mut join_pair = self.pair_joiner(widths, conditions, names, params, ctes);

        for lrow in left_rows {
            self.interrupt.tick()?;
            let mut matched = false;
            let hits = index.map(|index| index.matches(lrow));
            for i in 0..hits.map_or(right_rows.len(), <[usize]>::len) {
                self.interrupt.tick()?;
                if out.len() >= wanted {
                    return Ok(out);
                }
                let ri = hits.map_or(i, |h| h[i]);
                if index.is_some_and(|index| !index.equal(lrow, &right_rows[ri])) {
                    continue;
                }
                if let Some(joined) = join_pair(lrow, &right_rows[ri])? {
                    matched = true;
                    matched_right[ri] = true;
                    join_mem.try_grow_row(&joined)?;
                    out.push(joined);
                }
            }
            if !matched && matches!(join_type, JoinType::Left | JoinType::Full) {
                let mut comb = Vec::with_capacity(lwidth + rwidth);
                comb.extend_from_slice(&lrow[..lwidth]);
                comb.resize(lwidth + rwidth, Value::Null);
                join_mem.try_grow_row(&comb)?;
                out.push(comb);
            }
        }

        if matches!(join_type, JoinType::Right | JoinType::Full) {
            for (ri, rrow) in right_rows.iter().enumerate() {
                if !matched_right[ri] {
                    let mut comb = vec![Value::Null; lwidth];
                    comb.extend_from_slice(&rrow[..rwidth]);
                    join_mem.try_grow_row(&comb)?;
                    out.push(comb);
                }
            }
        }
        Ok(out)
    }

    /// Makes the joined row of a left and a right one, or none if they do not meet `conditions`. The
    /// rows must stay where they are in memory between the calls. Any columns after those that `names`
    /// has are left out.
    fn pair_joiner<'a>(
        &'a self,
        (left_width, right_width): (usize, usize),
        conditions: &'a [&'a Expr],
        (names, types): (&'a [(Option<String>, String)], &'a [DataType]),
        params: &'a [Value],
        ctes: &'a CteMap,
    ) -> impl FnMut(&[Value], &[Value]) -> SqlResult<Option<Vec<Value>>> + 'a {
        let outer = self.outer();
        let compiled: Option<Vec<CompiledExpr>> = (conditions.iter())
            .map(|c| compile_expr(c, names, params))
            .collect();
        // A pair with only the columns that the conditions need, to try them before copying rows.
        let mut is_needed = vec![false; left_width + right_width];
        (compiled.iter().flatten()).for_each(|c| c.mark_cols(&mut is_needed));
        let (from_left, from_right): (Vec<usize>, Vec<usize>) = (0..is_needed.len())
            .filter(|i| is_needed[*i])
            .partition(|i| *i < left_width);
        let mut pair = vec![Value::Null; is_needed.len()];
        // Often many pairs in a row have the same left one.
        let mut last_left = std::ptr::null();
        move |left, right| {
            if let Some(compiled) = &compiled {
                if left.as_ptr() != last_left {
                    last_left = left.as_ptr();
                    from_left.iter().for_each(|i| pair[*i] = left[*i].clone());
                }
                for &i in &from_right {
                    pair[i] = right[i - left_width].clone();
                }
                for c in compiled {
                    if !c.eval_bool(&pair)? {
                        return Ok(None);
                    }
                }
            }
            let joined = joined_row(&left[..left_width], &right[..right_width]);
            #[cfg(test)]
            joins::COPIED_VALUES.set(joins::COPIED_VALUES.get() + joined.len());
            if compiled.is_none() {
                let env = RowEnv {
                    col_names: names,
                    values: &joined,
                    types,
                    params,
                    active_branch: &self.branch,
                    outer: &outer,
                };
                for c in conditions {
                    if self.eval_expr_full(c, &env, ctes)?.as_bool()? != Some(true) {
                        return Ok(None);
                    }
                }
            }
            Ok(Some(joined))
        }
    }

    /// `conjuncts` in the order to check them. Those that compare a column with a constant come
    /// first: some plans leave out the rows that do not meet them, and with other plans, the rest
    /// must not fail for such a row either.
    fn compile_conditions<'e>(
        &self,
        conjuncts: Vec<&'e Expr>,
        names: &[(Option<String>, String)],
        params: &[Value],
    ) -> Vec<Condition<'e>> {
        self.compile_conditions_guarded(conjuncts, names, params, 0)
    }

    /// Like [`Self::compile_conditions`], keeping the first `barrier_prefix` conjuncts (an active
    /// RLS policy) strictly in front so cheap-first reordering never moves any user predicate ahead
    /// of the policy.
    fn compile_conditions_guarded<'e>(
        &self,
        conjuncts: Vec<&'e Expr>,
        names: &[(Option<String>, String)],
        params: &[Value],
        barrier_prefix: usize,
    ) -> Vec<Condition<'e>> {
        let mut conditions: Vec<Condition> = (conjuncts.into_iter())
            .map(|e| (compile_expr(e, names, params), e))
            .collect();
        let split = barrier_prefix.min(conditions.len());
        let rest = &mut conditions[split..];
        let can_wait = |(compiled, e): &Condition| {
            compiled.is_some() || only_needs_row(e) && has_names(e, names)
        };
        if rest.len() >= 2 && rest.iter().all(can_wait) {
            rest.sort_by_cached_key(|(_, e)| !self.is_comparison(e, params));
        }
        conditions
    }

    /// Like [`Self::compile_conditions`], also checking whether subqueries can wait (propagating
    /// store/offload errors unchanged).
    fn try_compile_conditions<'e>(
        &self,
        conjuncts: Vec<&'e Expr>,
        names: &[(Option<String>, String)],
        params: &[Value],
        ctes: &CteMap,
    ) -> SqlResult<Vec<Condition<'e>>> {
        self.try_compile_conditions_guarded(conjuncts, names, params, ctes, 0)
    }

    /// Like [`Self::compile_conditions_guarded`], also checking whether subqueries can wait and
    /// propagating `NeedsOffload` / store errors unchanged.
    fn try_compile_conditions_guarded<'e>(
        &self,
        conjuncts: Vec<&'e Expr>,
        names: &[(Option<String>, String)],
        params: &[Value],
        ctes: &CteMap,
        barrier_prefix: usize,
    ) -> SqlResult<Vec<Condition<'e>>> {
        let mut conditions: Vec<Condition> = (conjuncts.into_iter())
            .map(|e| (compile_expr(e, names, params), e))
            .collect();
        if barrier_prefix > 0 {
            let split = barrier_prefix.min(conditions.len());
            let rest = &mut conditions[split..];
            if rest.len() >= 2
                && rest
                    .iter()
                    .all(|(c, e)| c.is_some() || only_needs_row(e) && has_names(e, names))
            {
                rest.sort_by_cached_key(|(_, e)| !self.is_comparison(e, params));
            }
            return Ok(conditions);
        }
        let can_wait = |(compiled, e): &Condition| {
            compiled.is_some() || only_needs_row(e) && has_names(e, names)
        };
        if conditions.len() < 2 {
            return Ok(conditions);
        }
        if conditions.iter().all(can_wait) {
            conditions.sort_by_cached_key(|(_, e)| !self.is_comparison(e, params));
        } else if self.names_exist.get() {
            let is_late = |(_, e): &Condition| !self.is_comparison(e, params);
            if !conditions.is_sorted_by_key(is_late) {
                let mut all_can_wait = true;
                for c in &conditions {
                    if can_wait(c) {
                        continue;
                    }
                    match self.subqueries_can_wait(c.1, names, ctes) {
                        Ok(true) => {}
                        Ok(false) => {
                            all_can_wait = false;
                            break;
                        }
                        Err(e) if e.is_needs_offload() || matches!(e, SqlError::Store(_)) => {
                            return Err(e);
                        }
                        Err(_) => {
                            all_can_wait = false;
                            break;
                        }
                    }
                }
                if all_can_wait {
                    conditions.sort_by_cached_key(is_late);
                }
            }
        }
        Ok(conditions)
    }

    /// Does this compare a column with a constant?
    fn is_comparison(&self, condition: &Expr, params: &[Value]) -> bool {
        let is_column = |e: &Expr| matches!(e, Expr::Identifier(_) | Expr::CompoundIdent(_));
        let is_value = |e: &Expr| match e {
            Expr::Literal(_) | Expr::Param(_) => true,
            _ => is_const_or_param(e) && eval_expr(e, &RowEnv::empty(params, &self.branch)).is_ok(),
        };
        let compares = |condition: &Expr| match condition {
            Expr::Binary {
                left,
                op: BinaryOp::Eq | BinaryOp::Lt | BinaryOp::Lte | BinaryOp::Gt | BinaryOp::Gte,
                right,
            } => is_column(left) && is_value(right) || is_column(right) && is_value(left),
            Expr::Between {
                expr, low, high, ..
            } => is_column(expr) && is_value(low) && is_value(high),
            _ => false,
        };
        // Folding takes longer than all the rest for most conditions.
        compares(condition) || compares(&self.fold_values(condition, params))
    }

    fn all_true(
        &self,
        conditions: &[Condition<'_>],
        env: &RowEnv<'_>,
        ctes: &CteMap,
    ) -> SqlResult<bool> {
        self.all_true_for(conditions, None, env, ctes)
    }

    fn all_true_for(
        &self,
        conditions: &[Condition<'_>],
        outer_rows: Option<u64>,
        env: &RowEnv<'_>,
        ctes: &CteMap,
    ) -> SqlResult<bool> {
        for (compiled, expr) in conditions {
            let holds = match compiled {
                Some(c) => c.eval_bool(env.values)?,
                None => {
                    #[cfg(test)]
                    known_values::INTERPRETED.set(known_values::INTERPRETED.get() + 1);
                    match (outer_rows, in_lookup::positive_in_subquery(expr)) {
                        (Some(rows), Some((left, sq))) => {
                            self.eval_in_where(left, sq, rows, env, ctes)?
                        }
                        _ => self.eval_expr_full(expr, env, ctes)?.as_bool()? == Some(true),
                    }
                }
            };
            if !holds {
                return Ok(false);
            }
        }
        Ok(true)
    }

    /// The value of an expression that belongs to a table, for one of its rows.
    #[inline(never)]
    fn eval_table_expr(&self, expr: &Expr, env: &RowEnv<'_>) -> SqlResult<Value> {
        match functions::has_user_call(expr) || uses_session(expr) {
            true => self.eval_expr_full(expr, env, &CteMap::new()),
            false => eval_expr(expr, env),
        }
    }

    #[inline(never)]
    fn safe_lookup(&self, name: &str, vals: &[Value]) -> SqlResult<Value> {
        let [arg] = vals else {
            return Err(crate::extensions::undefined_function(name, vals));
        };
        if arg.is_null() {
            return Ok(Value::Null);
        }
        let text = arg.to_pg_text();
        let text = text.trim();
        // Unlike a reg* cast, a lookup expects an object name, never a numeric OID.
        if text.is_empty() || text == "-" || text.parse::<i64>().is_ok() {
            return Ok(Value::Null);
        }
        let found = match name {
            "to_regtype" => {
                self.with_catalog(|c, v| self.type_oid_lookup(text, c.enums(v)?, false))
            }
            "to_regnamespace" => self.resolve_namespace_oid_lookup(text, false),
            "to_regrole" => resolve_role_lookup(text),
            "to_regproc" | "to_regprocedure" => {
                self.function_with_name(text, name == "to_regprocedure")
            }
            _ => self.relation_oid(text),
        };
        match found {
            Ok(oid) if name == "__kvist_to_regclass_text" => {
                self.visible_relation_name(oid).map(Value::Text)
            }
            Ok(oid) => Ok(Value::Int64(oid)),
            Err(e)
                if matches!(
                    e.sqlstate(),
                    "42P01" | "3F000" | "42704" | "42883" | "42725" | "22P02"
                ) =>
            {
                Ok(Value::Null)
            }
            Err(e) => Err(e),
        }
    }

    fn eval_session_function(
        &self,
        name: &str,
        args: &[Expr],
        env: &RowEnv<'_>,
        ctes: &CteMap,
    ) -> SqlResult<Value> {
        let lname = name.to_ascii_lowercase();
        let mut vals = Vec::with_capacity(args.len());
        for a in args {
            vals.push(self.eval_expr_full(a, env, ctes)?);
        }
        match lname.as_str() {
            "to_regclass"
            | "__kvist_to_regclass_text"
            | "__kvist_to_regclass_oid"
            | "to_regtype"
            | "to_regnamespace"
            | "to_regproc"
            | "to_regprocedure"
            | "to_regrole" => self.safe_lookup(&lname, &vals),
            "pg_backend_pid" => {
                if !vals.is_empty() {
                    return Err(crate::extensions::undefined_function(&lname, &vals));
                }
                Ok(Value::Int64(i64::from(self.backend_pid)))
            }
            "pg_blocking_pids" => {
                count_volatile_call();
                let [pid_val] = vals.as_slice() else {
                    return Err(crate::extensions::undefined_function(&lname, &vals));
                };
                let Some(pid_i64) = pid_val.cast_to(&DataType::Int4)?.as_i64()? else {
                    return Ok(Value::Null);
                };
                let Ok(target_pid) = i32::try_from(pid_i64) else {
                    return Ok(Value::Array(Vec::new()));
                };
                let blockers = self.blocking_pids_for(target_pid);
                Ok(Value::Array(
                    blockers
                        .into_iter()
                        .map(|p| Value::Int64(i64::from(p)))
                        .collect(),
                ))
            }
            "txid_current" | "pg_current_xact_id" => {
                interrupt::before_side_effect("txid_current")?;
                count_volatile_call();
                Ok(Value::Int64(self.xid().into()))
            }
            "obj_description" | "col_description" => self.description(&lname, &vals),
            "pg_get_indexdef" => {
                let oid = vals
                    .first()
                    .and_then(|v| v.as_i64().ok().flatten())
                    .unwrap_or(0);
                let colno = vals
                    .get(1)
                    .and_then(|v| v.as_i64().ok().flatten())
                    .filter(|&n| n > 0)
                    .map(|n| n as usize);
                let def = self.with_catalog(|c, v| c.indexdef(v, oid, colno))?;
                Ok(def.map(Value::Text).unwrap_or(Value::Null))
            }
            "pg_get_serial_sequence" => {
                let tbl = match vals.first() {
                    Some(v) if !v.is_null() => v.to_pg_text(),
                    _ => return Ok(Value::Null),
                };
                let col = match vals.get(1) {
                    Some(v) if !v.is_null() => v.to_pg_text(),
                    _ => return Ok(Value::Null),
                };
                self.serial_sequence(&tbl, &col)
            }
            "pg_get_constraintdef" => {
                let oid = vals
                    .first()
                    .and_then(|v| v.as_i64().ok().flatten())
                    .unwrap_or(0);
                let def = self.with_catalog(|c, v| c.constraintdef(v, oid))?;
                Ok(def.map(Value::Text).unwrap_or(Value::Null))
            }
            "pg_get_viewdef" => self.viewdef(vals.first()),
            "format_type" => {
                let toid = vals
                    .first()
                    .and_then(|v| v.as_i64().ok().flatten())
                    .unwrap_or(25) as i32;
                let typmod = vals
                    .get(1)
                    .and_then(|v| v.as_i64().ok().flatten())
                    .unwrap_or(-1) as i32;
                if let Some(name) = self.format_domain_oid(toid.into())? {
                    return Ok(Value::Text(name));
                }
                if let Some(ty) = self.composite_with_oid(toid.into())? {
                    return Ok(Value::Text(ty.pg_display_name()));
                }
                self.with_catalog(|c, v| Ok(Value::Text(format_pg_type(toid, typmod, c.enums(v)?))))
            }
            "current_database" => Ok(Value::Text(self.database.clone())),
            "current_user" | "current_role" => {
                if !self.settings_are_fixed() {
                    count_volatile_call();
                }
                Ok(Value::Text(self.current_role()))
            }
            "session_user" => Ok(Value::Text("postgres".into())),
            "current_schema" => {
                if !self.settings_are_fixed() {
                    count_volatile_call();
                }
                Ok(Value::Text(self.default_create_schema()))
            }
            "current_schemas" => {
                if !self.settings_are_fixed() {
                    count_volatile_call();
                }
                let inc_implicit = vals
                    .first()
                    .and_then(|v| v.as_bool().ok().flatten())
                    .unwrap_or(false);
                let mut list: Vec<Value> =
                    self.search_path().into_iter().map(Value::Text).collect();
                if inc_implicit {
                    list.insert(0, Value::Text("pg_catalog".into()));
                }
                Ok(Value::Array(list))
            }
            "current_setting" => {
                if !self.settings_are_fixed() {
                    count_volatile_call();
                }
                self.eval_current_setting(&vals)
            }
            "pg_is_in_recovery" => {
                if !vals.is_empty() {
                    return Err(crate::extensions::undefined_function(
                        "pg_is_in_recovery",
                        &vals,
                    ));
                }
                count_volatile_call();
                Ok(Value::Bool(self.store.is_in_recovery()))
            }
            "set_config" => {
                interrupt::before_side_effect("set_config")?;
                count_volatile_call();
                let Some(key_v) = vals.first().filter(|v| !v.is_null()) else {
                    return Ok(Value::Null);
                };
                let key = key_v.to_pg_text().to_ascii_lowercase();
                let raw_opt = match vals.get(1) {
                    Some(v) if !v.is_null() => Some(v.to_pg_text()),
                    _ => None,
                };
                let is_local = vals
                    .get(2)
                    .and_then(|v| v.as_bool().ok().flatten())
                    .unwrap_or(false);
                if key == "kvist.as_of_commit" {
                    self.ensure_tx_can_move("kvist.as_of_commit")?;
                }
                if key == "transaction_read_only" {
                    let desired = match raw_opt.as_deref() {
                        Some(raw) => parse_bool_setting(raw.trim().trim_matches('\''))?,
                        None => self.default_read_only(),
                    };
                    if !desired && self.store.is_in_recovery() {
                        return Err(SqlError::Pg {
                            code: "25006",
                            message: "cannot set transaction read-write mode during recovery"
                                .into(),
                        });
                    }
                    let canonical = if desired || self.is_read_only_tx() {
                        "on"
                    } else {
                        "off"
                    };
                    self.pending_settings.borrow_mut().push((
                        key,
                        Some(canonical.to_string()),
                        is_local,
                    ));
                    return Ok(Value::Text(canonical.into()));
                }
                // Checked before any changes of the statement are committed.
                let raw_opt = match raw_opt {
                    Some(raw) => Some(self.checked_setting(&key, &raw)?),
                    None => self.initial_setting(&key),
                };
                let returned = if is_capped_timeout(&key) {
                    self.effective_timeout_display(&key, raw_opt.as_deref())
                } else if key == "work_mem" {
                    self.effective_work_mem_display(raw_opt.as_deref())
                } else {
                    raw_opt.clone().unwrap_or_default()
                };
                if raw_opt.is_some() && key.contains('.') && !key.starts_with("kvist.") {
                    self.known_custom_settings.borrow_mut().insert(key.clone());
                }
                self.pending_settings
                    .borrow_mut()
                    .push((key, raw_opt, is_local));
                Ok(Value::Text(returned))
            }
            "pg_get_functiondef"
            | "pg_get_function_arguments"
            | "pg_get_function_identity_arguments"
            | "pg_get_function_result" => self.function_text(&lname, vals.first()),
            "pg_get_triggerdef" => self.trigger_text(&vals),
            "pg_trigger_depth" => Ok(Value::Int64(self.trigger_depth.get())),
            "pg_sleep" => self.sleep(&vals),
            "pg_notify" => self.eval_pg_notify(&vals),
            "pg_basetype" => self.eval_pg_basetype(&vals),
            "pg_relation_is_updatable" => self.eval_pg_relation_is_updatable(&vals),
            "set_limit" => {
                interrupt::before_side_effect("set_limit")?;
                let [limit] = &vals[..] else {
                    return Err(crate::extensions::undefined_function(&lname, &vals));
                };
                let Value::Float64(limit) = limit.cast_to(&DataType::Float4)? else {
                    return Ok(Value::Null);
                };
                let value = trgm::set_limit(limit)?;
                let key = trgm::SIMILARITY_THRESHOLD.to_string();
                (self.pending_settings.borrow_mut()).push((key, Some(value), false));
                Ok(trgm::show_limit())
            }
            "pg_advisory_unlock_all" => {
                interrupt::before_side_effect("pg_advisory_unlock_all")?;
                self.changed_session_locks.set(true);
                self.session_advisory_locks.set(0);
                count_volatile_call();
                self.store.advisory_unlock_all(self.lock_owner);
                Ok(Value::Text(String::new()))
            }
            "pg_advisory_unlock"
            | "pg_advisory_lock"
            | "pg_advisory_xact_lock"
            | "pg_try_advisory_lock"
            | "pg_try_advisory_xact_lock" => {
                interrupt::before_side_effect("pg_advisory_lock")?;
                count_volatile_call();
                let Some(key) = self.advisory_key(&vals)? else {
                    return Ok(Value::Null);
                };
                let name = name.to_ascii_lowercase();
                let for_tx = name.contains("_xact_");
                let owner = self.lock_owner;
                if !for_tx {
                    self.changed_session_locks.set(true);
                }
                Ok(match name.as_str() {
                    "pg_advisory_unlock" => {
                        let unlocked = self.store.advisory_unlock(&key, owner);
                        if unlocked {
                            self.session_advisory_locks
                                .set(self.session_advisory_locks.get().saturating_sub(1));
                        }
                        Value::Bool(unlocked)
                    }
                    "pg_advisory_lock" | "pg_advisory_xact_lock" => {
                        self.locker().lock_advisory(&key, for_tx)?;
                        if for_tx {
                            if let Some(tx) = &self.tx {
                                tx.has_xact_advisory_locks.set(true);
                            }
                        } else {
                            self.session_advisory_locks
                                .set(self.session_advisory_locks.get().saturating_add(1));
                        }
                        Value::Text(String::new())
                    }
                    _ => {
                        let acquired = self.store.try_advisory_lock(&key, owner, for_tx);
                        if acquired {
                            if for_tx {
                                if let Some(tx) = &self.tx {
                                    tx.has_xact_advisory_locks.set(true);
                                }
                            } else {
                                self.session_advisory_locks
                                    .set(self.session_advisory_locks.get().saturating_add(1));
                            }
                        }
                        Value::Bool(acquired)
                    }
                })
            }
            _ => Err(SqlError::internal(format!(
                "unhandled session function: {lname}"
            ))),
        }
    }

    #[inline(never)]
    fn eval_cast_full(
        &self,
        v: Value,
        data_type: &DataType,
        numeric_precision: Option<u16>,
        numeric_scale: Option<u16>,
        type_name: Option<&str>,
    ) -> SqlResult<Value> {
        if let Some(name) = type_name
            && let Some(domain) = self.find_domain_in_search_path(name)?
        {
            let is_array = matches!(data_type, DataType::Array(_))
                && !matches!(domain.base_type, DataType::Array(_));
            return self.check_domain_value(v, &domain, is_array);
        }
        let v = crate::eval::eval_cast(v, data_type, numeric_precision, numeric_scale)?;
        if self.check_enum_casts.get()
            && let Some(name) = type_name
        {
            let is_array = matches!(data_type, DataType::Array(_));
            if let Some(enum_ty) = self.cast_enum_type(name, is_array)? {
                enum_ty.check(&v)?;
            }
        }
        Ok(v)
    }

    fn eval_expr_full(&self, expr: &Expr, env: &RowEnv<'_>, ctes: &CteMap) -> SqlResult<Value> {
        match expr {
            Expr::Subquery(sq) => {
                let qr = self.exec_subquery(sq, env, ctes)?;
                check_columns(&qr, 1)?;
                if qr.rows.len() > 1 {
                    return Err(SqlError::Pg {
                        code: "21000",
                        message: "more than one row returned by a subquery used as an expression"
                            .into(),
                    });
                }
                Ok(qr
                    .rows
                    .first()
                    .and_then(|r| r.first())
                    .cloned()
                    .unwrap_or(Value::Null))
            }
            Expr::Exists { subquery, negated } => {
                let found = self.eval_exists(subquery, env, ctes)?;
                Ok(Value::Bool(found != *negated))
            }
            Expr::InSubquery {
                expr,
                subquery,
                negated,
            } => {
                // `(a, b) IN (SELECT ...)` compares several columns.
                let wanted = match &**expr {
                    Expr::Function { name, args, .. } if name == "__kvist_row" => args.as_slice(),
                    e => std::slice::from_ref(e),
                };
                let wanted = (wanted.iter())
                    .map(|e| self.eval_expr_full(e, env, ctes))
                    .collect::<SqlResult<Vec<_>>>()?;
                let found = self.is_in_subquery(&wanted, subquery, env, ctes)?;
                Ok(found.map_or(Value::Null, |found| Value::Bool(found != *negated)))
            }
            Expr::Case {
                operand,
                when_then,
                else_expr,
            } if contains_subquery(expr) => {
                if let Some(op_e) = operand {
                    let ov = self.eval_expr_full(op_e, env, ctes)?;
                    for (w, t) in when_then {
                        let wv = self.eval_expr_full(w, env, ctes)?;
                        if !ov.is_null()
                            && !wv.is_null()
                            && crate::eval::eval_binary(BinaryOp::Eq, ov.clone(), wv)?.as_bool()?
                                == Some(true)
                        {
                            return self.eval_expr_full(t, env, ctes);
                        }
                    }
                } else {
                    for (w, t) in when_then {
                        if self.eval_expr_full(w, env, ctes)?.as_bool()? == Some(true) {
                            return self.eval_expr_full(t, env, ctes);
                        }
                    }
                }
                match else_expr {
                    Some(e) => self.eval_expr_full(e, env, ctes),
                    None => Ok(Value::Null),
                }
            }
            Expr::AnyAll {
                expr,
                op,
                all,
                right,
            } => {
                let lv = self.eval_expr_full(expr, env, ctes)?;
                // The same as `IN` and `NOT IN`.
                let negated = match (op, all) {
                    (BinaryOp::Eq, false) => Some(false),
                    (BinaryOp::Neq, true) => Some(true),
                    _ => None,
                };
                if let (Some(negated), Some(sq)) = (negated, array_query(right)) {
                    return self.eval_in_array(lv, negated, sq, env, ctes);
                }
                if let (Some(negated), Some(sq)) = (negated, cast_array_query(right)) {
                    return self.eval_in_cast_array(lv, negated, (right, sq), env, ctes);
                }
                if let (Some(negated), Expr::Subquery(sq)) = (negated, right.as_ref()) {
                    let found = self.is_in_subquery(&[lv], sq, env, ctes)?;
                    return Ok(found.map_or(Value::Null, |found| Value::Bool(found != negated)));
                }
                let rv = if let Expr::Subquery(sq) = right.as_ref() {
                    self.exec_array_subquery(sq, env, ctes)?
                } else {
                    self.eval_expr_full(right, env, ctes)?
                };
                crate::eval::eval_any_all(*op, *all, lv, rv)
            }
            Expr::Function {
                name,
                function_id,
                args,
                ..
            } if !is_builtin(name) => self.call_function(name, *function_id, args, env, ctes),
            Expr::Function { name, args, .. } if name == crate::parser::COMPARE_ROWS => {
                self.eval_compare_rows_full(args, env, ctes)
            }
            Expr::Function { name, args, .. }
                if name == crate::parser::ROW && args.iter().any(contains_subquery) =>
            {
                let values = self.eval_row_items(args, env, ctes)?;
                Ok(crate::composite::Row::record(values).into())
            }
            Expr::Function { name, args, .. } if name == "__kvist_array_subquery" => {
                if let Some(Expr::Subquery(sq)) = args.first() {
                    self.exec_array_subquery(sq, env, ctes)
                } else {
                    Ok(Value::Array(Vec::new()))
                }
            }
            Expr::Function { name, args, .. }
                if matches!(
                    name.as_str(),
                    "__kvist_regclass"
                        | "__kvist_regclass_text"
                        | "__kvist_regclass_oid"
                        | "__kvist_regclass_array"
                ) =>
            {
                let v = if let Some(a0) = args.first() {
                    self.eval_expr_full(a0, env, ctes)?
                } else {
                    Value::Null
                };
                if name == "__kvist_regclass_array" {
                    return eval_reg_array(v, |text| self.relation_oid(text));
                }
                match v {
                    Value::Null => Ok(Value::Null),
                    Value::Int64(oid) if name == "__kvist_regclass_oid" => Ok(Value::Int64(oid)),
                    Value::Int64(oid) => self.relation_name(oid).map(Value::Text),
                    other => {
                        let oid = self.relation_oid(&other.to_pg_text())?;
                        Ok(match name.as_str() {
                            "__kvist_regclass_text" => Value::Text(self.relation_name(oid)?),
                            _ => Value::Int64(oid),
                        })
                    }
                }
            }
            Expr::Function { name, args, .. } if name.starts_with("__kvist_regproc") => {
                let v = match args.first() {
                    Some(a0) => self.eval_expr_full(a0, env, ctes)?,
                    None => Value::Null,
                };
                if v.is_null() {
                    return Ok(Value::Null);
                }
                let with_args = name.starts_with("__kvist_regprocedure");
                if name.ends_with("_array") {
                    return eval_reg_array(v, |text| self.function_with_name(text, with_args));
                }
                let is_given = matches!(args[0], Expr::Literal(_) | Expr::Param(_));
                let oid = match v {
                    Value::Int64(oid) => oid,
                    // `pg_type.typinput` and the like are names, also for `regprocedure`.
                    Value::Text(name) if !is_given && !name.contains('(') => {
                        self.function_with_name(&name, false)?
                    }
                    v => self.function_with_name(&v.to_pg_text(), with_args)?,
                };
                Ok(match name.ends_with("_text") {
                    true => Value::Text(self.function_name(oid, with_args)?),
                    false => Value::Int64(oid),
                })
            }
            Expr::Function { name, args, .. }
                if name == "__kvist_regtype" || name == "__kvist_regtype_array" =>
            {
                let v = if let Some(a0) = args.first() {
                    self.eval_expr_full(a0, env, ctes)?
                } else {
                    Value::Null
                };
                if v.is_null() {
                    return Ok(Value::Null);
                }
                let catalog = self.catalog()?;
                let enums = self.with_view(|v| catalog.enums(v))?;
                if name == "__kvist_regtype"
                    && let Value::Int64(oid) = v
                {
                    if let Some(ty) = self.composite_with_oid(oid)? {
                        return Ok(Value::Text(ty.pg_display_name()));
                    }
                    return Ok(Value::Text(format_pg_type(oid as i32, -1, enums)));
                }
                let parse_regtype_oid = |text: &str| self.type_oid(text, enums);
                if name == "__kvist_regtype" {
                    Ok(Value::Int64(parse_regtype_oid(&v.to_pg_text())?))
                } else {
                    eval_reg_array(v, parse_regtype_oid)
                }
            }
            Expr::Function { name, args, .. }
                if name == "__kvist_regnamespace" || name == "__kvist_regnamespace_array" =>
            {
                let v = if let Some(a0) = args.first() {
                    self.eval_expr_full(a0, env, ctes)?
                } else {
                    Value::Null
                };
                if name == "__kvist_regnamespace_array" {
                    return eval_reg_array(v, |text| self.resolve_namespace_oid(text));
                }
                match v {
                    Value::Null => Ok(Value::Null),
                    Value::Int64(oid) => Ok(Value::Int64(oid)),
                    other => self
                        .resolve_namespace_oid(&other.to_pg_text())
                        .map(Value::Int64),
                }
            }
            Expr::Function { name, args, .. }
                if matches!(
                    name.as_str(),
                    "__kvist_regrole"
                        | "__kvist_regrole_array"
                        | "__kvist_regconfig"
                        | "__kvist_regconfig_array"
                        | "__kvist_regdictionary"
                        | "__kvist_regdictionary_array"
                        | "__kvist_regoper"
                        | "__kvist_regoper_array"
                        | "__kvist_regoperator"
                        | "__kvist_regoperator_array"
                        | "__kvist_regcollation"
                        | "__kvist_regcollation_array"
                ) =>
            {
                let v = if let Some(a0) = args.first() {
                    self.eval_expr_full(a0, env, ctes)?
                } else {
                    Value::Null
                };
                let is_array = name.ends_with("_array");
                let base = name.strip_suffix("_array").unwrap_or(name);
                let resolve = |text: &str| resolve_other_reg_oid(base, text);
                if is_array {
                    eval_reg_array(v, resolve)
                } else {
                    match v {
                        Value::Null => Ok(Value::Null),
                        Value::Int64(oid) => Ok(Value::Int64(oid)),
                        other => resolve(&other.to_pg_text()).map(Value::Int64),
                    }
                }
            }
            Expr::Function { name, args, .. } if is_sequence_function(name) => {
                let args = (args.iter())
                    .map(|a| self.eval_expr_full(a, env, ctes))
                    .collect::<SqlResult<Vec<_>>>()?;
                self.call_sequence_function(&name.to_ascii_lowercase(), &args)
            }
            Expr::Function { name, args, .. } if is_kvist_session_fn(name) => {
                self.eval_kvist_session_fn(name, args, env, ctes)
            }
            Expr::Function { name, args, .. }
                if matches!(
                    name.to_ascii_lowercase().as_str(),
                    "to_regclass"
                        | "__kvist_to_regclass_text"
                        | "__kvist_to_regclass_oid"
                        | "to_regtype"
                        | "to_regnamespace"
                        | "to_regproc"
                        | "to_regprocedure"
                        | "to_regrole"
                        | "pg_backend_pid"
                        | "pg_blocking_pids"
                        | "txid_current"
                        | "pg_current_xact_id"
                        | "obj_description"
                        | "col_description"
                        | "pg_get_indexdef"
                        | "pg_get_constraintdef"
                        | "pg_get_viewdef"
                        | "pg_get_serial_sequence"
                        | "format_type"
                        | "current_database"
                        | "current_role"
                        | "current_schema"
                        | "current_schemas"
                        | "current_setting"
                        | "current_user"
                        | "session_user"
                        | "set_config"
                        | "set_limit"
                        | "pg_advisory_lock"
                        | "pg_try_advisory_lock"
                        | "pg_advisory_unlock"
                        | "pg_advisory_unlock_all"
                        | "pg_advisory_xact_lock"
                        | "pg_try_advisory_xact_lock"
                        | "pg_get_functiondef"
                        | "pg_get_function_arguments"
                        | "pg_get_function_identity_arguments"
                        | "pg_get_function_result"
                        | "pg_get_triggerdef"
                        | "pg_trigger_depth"
                        | "pg_is_in_recovery"
                        | "pg_sleep"
                        | "pg_notify"
                        | "pg_basetype"
                        | "pg_relation_is_updatable"
                ) =>
            {
                self.eval_session_function(name, args, env, ctes)
            }
            Expr::Function { name, args, .. }
                if name.eq_ignore_ascii_case("coalesce") && args.iter().any(contains_subquery) =>
            {
                let mut target_dt: Option<DataType> = None;
                for a in args {
                    let (v, dt) = if let Expr::Subquery(sq) = a {
                        let qr = self.exec_subquery(sq, env, ctes)?;
                        if qr.rows.len() > 1 {
                            return Err(SqlError::Pg {
                                code: "21000",
                                message:
                                    "more than one row returned by a subquery used as an expression"
                                        .into(),
                            });
                        }
                        let col_dt = qr.columns.first().map(|c| c.data_type.clone());
                        let val = qr
                            .rows
                            .first()
                            .and_then(|r| r.first())
                            .cloned()
                            .unwrap_or(Value::Null);
                        (val, col_dt)
                    } else {
                        (self.eval_expr_full(a, env, ctes)?, None)
                    };
                    if target_dt.is_none()
                        && let Some(d) = dt
                        && d != DataType::Text
                    {
                        target_dt = Some(d);
                    }
                    if !v.is_null() {
                        // PostgreSQL coerces untyped string literals (e.g. Kysely's `coalesce((select json_agg(...)), '[]')`)
                        // to the type of the preceding COALESCE argument.
                        if matches!(a, Expr::Literal(Value::Text(_)))
                            && let Some(ref td) = target_dt
                            && *td == DataType::Jsonb
                        {
                            return v.cast_to(td);
                        }
                        return Ok(v);
                    }
                }
                Ok(Value::Null)
            }
            Expr::Function { name, args, .. } if srf::is_populate_record_scalar(name) => {
                self.eval_populate_record_scalar(name, args, env, ctes)
            }
            Expr::Function { name, args, .. } if args.iter().any(contains_subquery) => {
                if name.eq_ignore_ascii_case("pg_typeof") && args.len() == 1 {
                    let is_jp = crate::typing::is_jsonpath(&args[0]);
                    let is_jp_arr = crate::typing::is_jsonpath_array(&args[0]);
                    if is_jp || is_jp_arr {
                        self.eval_expr_full(&args[0], env, ctes)?;
                        return Ok(Value::Text(
                            if is_jp { "jsonpath" } else { "jsonpath[]" }.into(),
                        ));
                    }
                }
                if name.eq_ignore_ascii_case("coalesce") {
                    // A function that is not needed must not run.
                    for a in args {
                        let v = self.eval_expr_full(a, env, ctes)?;
                        if !v.is_null() {
                            return Ok(v);
                        }
                    }
                    return Ok(Value::Null);
                }
                let mut eval_args = Vec::with_capacity(args.len());
                for a in args {
                    let v = Expr::Literal(self.eval_expr_full(argument_value(a), env, ctes)?);
                    eval_args.push(match a {
                        Expr::Function { name, .. } if name == VARIADIC_ARG => {
                            call(VARIADIC_ARG, vec![v])
                        }
                        Expr::Function { name, args: na, .. }
                            if name == NAMED_ARG && na.len() == 2 =>
                        {
                            call(NAMED_ARG, vec![na[0].clone(), v])
                        }
                        _ => v,
                    });
                }
                let rewritten = Expr::Function {
                    name: name.clone(),
                    function_id: None,
                    args: eval_args,
                    distinct: false,
                    over: None,
                    filter: None,
                    order_by: Vec::new(),
                };
                eval_expr(&rewritten, env)
            }
            Expr::Binary { left, op, right }
                if contains_subquery(left) || contains_subquery(right) =>
            {
                if *op == BinaryOp::And {
                    let lv = self.eval_expr_full(left, env, ctes)?.as_bool()?;
                    if lv == Some(false) {
                        return Ok(Value::Bool(false));
                    }
                    let rv = self.eval_expr_full(right, env, ctes)?.as_bool()?;
                    return match (lv, rv) {
                        (Some(true), Some(true)) => Ok(Value::Bool(true)),
                        (_, Some(false)) => Ok(Value::Bool(false)),
                        _ => Ok(Value::Null),
                    };
                }
                if *op == BinaryOp::Or {
                    let lv = self.eval_expr_full(left, env, ctes)?.as_bool()?;
                    if lv == Some(true) {
                        return Ok(Value::Bool(true));
                    }
                    let rv = self.eval_expr_full(right, env, ctes)?.as_bool()?;
                    return match (lv, rv) {
                        (_, Some(true)) => Ok(Value::Bool(true)),
                        (Some(false), Some(false)) => Ok(Value::Bool(false)),
                        _ => Ok(Value::Null),
                    };
                }
                let lv = self.eval_expr_full(left, env, ctes)?;
                let rv = self.eval_expr_full(right, env, ctes)?;
                crate::eval::eval_binary(*op, lv, rv)
            }
            Expr::Cast {
                expr,
                data_type,
                numeric_precision,
                numeric_scale,
                type_name,
                ..
            } if type_name.is_some() || contains_subquery(expr) => {
                let v = self.eval_expr_full(expr, env, ctes)?;
                self.eval_cast_full(
                    v,
                    data_type,
                    *numeric_precision,
                    *numeric_scale,
                    type_name.as_deref(),
                )
            }
            Expr::InList {
                expr,
                list,
                negated,
            } if contains_subquery(expr) || list.iter().any(contains_subquery) => {
                let v = self.eval_expr_full(expr, env, ctes)?;
                if v.is_null() {
                    return Ok(Value::Null);
                }
                let mut saw_null = false;
                for item in list {
                    let iv = self.eval_expr_full(item, env, ctes)?;
                    if iv.is_null() {
                        saw_null = true;
                    } else if crate::eval::eval_binary(BinaryOp::Eq, v.clone(), iv)?.as_bool()?
                        == Some(true)
                    {
                        return Ok(Value::Bool(!negated));
                    }
                }
                if saw_null {
                    Ok(Value::Null)
                } else {
                    Ok(Value::Bool(*negated))
                }
            }
            Expr::Between {
                expr,
                low,
                high,
                negated,
            } if contains_subquery(expr) || contains_subquery(low) || contains_subquery(high) => {
                let v = self.eval_expr_full(expr, env, ctes)?;
                let lo = self.eval_expr_full(low, env, ctes)?;
                let hi = self.eval_expr_full(high, env, ctes)?;
                crate::eval::eval_between(v, lo, hi, *negated)
            }
            Expr::ArrayLiteral(items) if items.iter().any(contains_subquery) => {
                let mut vals = Vec::with_capacity(items.len());
                for it in items {
                    vals.push(self.eval_expr_full(it, env, ctes)?);
                }
                Value::array(vals)
            }
            Expr::Subscript { expr, index }
                if contains_subquery(expr) || contains_subquery(index) =>
            {
                let base = self.eval_expr_full(expr, env, ctes)?;
                let idx = self.eval_expr_full(index, env, ctes)?;
                eval_expr(
                    &Expr::Subscript {
                        expr: Box::new(Expr::Literal(base)),
                        index: Box::new(Expr::Literal(idx)),
                    },
                    env,
                )
            }
            Expr::IsNull { expr, negated } if contains_subquery(expr) => {
                let v = self.eval_expr_full(expr, env, ctes)?;
                Ok(Value::Bool(crate::eval::is_null_test(&v, *negated)))
            }
            Expr::Field { expr, name } if contains_subquery(expr) => {
                eval_field(self.eval_expr_full(expr, env, ctes)?, name)
            }
            Expr::Unary { op, expr } if contains_subquery(expr) => {
                let v = self.eval_expr_full(expr, env, ctes)?;
                crate::eval::eval_unary(*op, v)
            }
            _ => eval_expr(expr, env),
        }
    }

    #[inline(never)]
    fn eval_row_items(
        &self,
        args: &[Expr],
        env: &RowEnv<'_>,
        ctes: &CteMap,
    ) -> SqlResult<Vec<Value>> {
        let mut values = Vec::with_capacity(args.len());
        for arg in args {
            match self.eval_expr_full(arg, env, ctes)? {
                Value::Row(row) if crate::parser::is_row_star(arg) => {
                    values.extend(row.into_values());
                }
                value => values.push(value),
            }
        }
        Ok(values)
    }

    #[inline(never)]
    fn eval_compare_rows_full<'a>(
        &self,
        args: &'a [Expr],
        env: &RowEnv<'_>,
        ctes: &CteMap,
    ) -> SqlResult<Value> {
        enum RowSide<'a> {
            Row(Vec<Value>),
            Subquery {
                values: Vec<Value>,
                too_many_rows: bool,
                rank: Option<(&'a Value, &'a Expr)>,
            },
        }
        impl<'a> RowSide<'a> {
            fn len(&self) -> usize {
                match self {
                    Self::Row(v) | Self::Subquery { values: v, .. } => v.len(),
                }
            }
            fn too_many_rows(&self) -> bool {
                matches!(
                    self,
                    Self::Subquery {
                        too_many_rows: true,
                        ..
                    }
                )
            }
            fn into_ranked_values(
                self,
                session: &Session,
                env: &RowEnv<'_>,
                ctes: &CteMap,
            ) -> SqlResult<Vec<Value>> {
                match self {
                    Self::Row(v)
                    | Self::Subquery {
                        values: v,
                        rank: None,
                        ..
                    } => Ok(v),
                    Self::Subquery {
                        values,
                        rank: Some((labels, name_expr)),
                        ..
                    } => {
                        let ranked = crate::eval::swap_enum_value(
                            crate::composite::Row::record(values).into(),
                            labels,
                            &|| session.eval_expr_full(name_expr, env, ctes),
                        )?;
                        match ranked {
                            Value::Row(row) => Ok(row.into_values()),
                            _ => unreachable!("swap_enum_value on Value::Row returns Value::Row"),
                        }
                    }
                }
            }
        }

        let [op_expr, left_expr, right_expr] = args else {
            return Err(SqlError::invalid_value("expected two rows"));
        };
        let Value::Text(op) = self.eval_expr_full(op_expr, env, ctes)? else {
            return Err(SqlError::invalid_value("expected row comparison operator"));
        };
        let eval_side = |expr: &'a Expr| -> SqlResult<RowSide<'a>> {
            let (sq, rank) = match expr {
                Expr::Subquery(sq) => (Some(sq), None),
                Expr::Function { name, args, .. } if name == "__kvist_enum_rank" => match &args[..]
                {
                    [Expr::Subquery(sq), Expr::Literal(labels), name_expr] => {
                        (Some(sq), Some((labels, name_expr)))
                    }
                    _ => (None, None),
                },
                _ => (None, None),
            };
            if let Some(sq) = sq {
                let qr = self.exec_subquery(sq, env, ctes)?;
                let too_many_rows = qr.rows.len() > 1;
                let values = qr
                    .rows
                    .first()
                    .cloned()
                    .unwrap_or_else(|| vec![Value::Null; qr.columns.len()]);
                return Ok(RowSide::Subquery {
                    values,
                    too_many_rows,
                    rank,
                });
            }
            match expr {
                Expr::Function { name, args, .. } if name == crate::parser::ROW => {
                    Ok(RowSide::Row(self.eval_row_items(args, env, ctes)?))
                }
                other => match self.eval_expr_full(other, env, ctes)? {
                    Value::Row(row) => Ok(RowSide::Row(row.into_values())),
                    _ => Err(SqlError::invalid_value("expected two rows")),
                },
            }
        };
        let l_side = eval_side(left_expr)?;
        let r_side = eval_side(right_expr)?;
        // Check column arity before cardinality (21000), matching PostgreSQL.
        match (&l_side, &r_side) {
            (RowSide::Row(_), RowSide::Subquery { .. }) => match r_side.len().cmp(&l_side.len()) {
                Ordering::Equal => {}
                Ordering::Greater => return Err(SqlError::syntax("subquery has too many columns")),
                Ordering::Less => return Err(SqlError::syntax("subquery has too few columns")),
            },
            (RowSide::Subquery { .. }, RowSide::Row(_)) => match l_side.len().cmp(&r_side.len()) {
                Ordering::Equal => {}
                Ordering::Greater => return Err(SqlError::syntax("subquery has too many columns")),
                Ordering::Less => return Err(SqlError::syntax("subquery has too few columns")),
            },
            (RowSide::Subquery { .. }, RowSide::Subquery { .. }) => {
                match r_side.len().cmp(&l_side.len()) {
                    Ordering::Equal => {}
                    Ordering::Greater => {
                        return Err(SqlError::syntax("subquery has too many columns"));
                    }
                    Ordering::Less => {
                        return Err(SqlError::syntax("subquery has too few columns"));
                    }
                }
            }
            (RowSide::Row(_), RowSide::Row(_)) => {
                if l_side.len() != r_side.len() {
                    return Err(SqlError::syntax(
                        "unequal number of entries in row expressions",
                    ));
                }
            }
        }
        if l_side.too_many_rows() || r_side.too_many_rows() {
            return Err(SqlError::Pg {
                code: "21000",
                message: "more than one row returned by a subquery used as an expression".into(),
            });
        }
        let l_vals = l_side.into_ranked_values(self, env, ctes)?;
        let r_vals = r_side.into_ranked_values(self, env, ctes)?;
        crate::eval::compare_row_values(&op, &l_vals, &r_vals)
    }

    /// True when the running statement cannot change session settings.
    pub(super) fn settings_are_fixed(&self) -> bool {
        !self.settings_may_change.get() && self.pending_settings.borrow().is_empty()
    }

    pub(super) fn rls_query_id(&self, orig: QueryId, qual: &str) -> QueryId {
        let mut ids = self.rls_query_ids.borrow_mut();
        let key = (orig, qual.to_ascii_lowercase());
        *ids.entry(key).or_default()
    }

    fn resolve_namespace_oid(&self, raw: &str) -> SqlResult<i64> {
        self.resolve_namespace_oid_lookup(raw, true)
    }

    fn resolve_namespace_oid_lookup(&self, raw: &str, allow_oid: bool) -> SqlResult<i64> {
        let sname = if allow_oid {
            let trimmed = raw.trim();
            let sname = if trimmed.starts_with('"') && trimmed.ends_with('"') && trimmed.len() >= 2
            {
                trimmed[1..trimmed.len() - 1].replace("\"\"", "\"")
            } else {
                trimmed.to_ascii_lowercase()
            };
            if let Ok(oid) = sname.parse::<i64>() {
                return Ok(oid);
            }
            sname
        } else {
            match sequences::parse_object_name(raw)? {
                (None, name) => name,
                (Some(_), _) => {
                    return Err(SqlError::syntax(format!(
                        "improper qualified name (too many dotted names): \"{raw}\""
                    )));
                }
            }
        };
        let oid = self.with_view(|vw| {
            if sname.eq_ignore_ascii_case("pg_catalog") {
                return Ok(Some(11i64));
            }
            if sname.eq_ignore_ascii_case("public") {
                return Ok(Some(2200i64));
            }
            if sname.eq_ignore_ascii_case("information_schema") {
                return Ok(Some(13000i64));
            }
            if load_schema(vw, &sname)?.is_some() {
                Ok(Some(crate::catalog::schema_oid(vw, &sname)))
            } else {
                Ok(None)
            }
        })?;
        match oid {
            Some(id) => Ok(id),
            None => Err(SqlError::Pg {
                code: "3F000",
                message: format!("schema \"{sname}\" does not exist"),
            }),
        }
    }

    fn eval_pg_notify(&self, vals: &[Value]) -> SqlResult<Value> {
        interrupt::before_side_effect("pg_notify")?;
        let [channel_val, payload_val] = vals else {
            return Err(crate::extensions::undefined_function("pg_notify", vals));
        };
        count_volatile_call();
        if channel_val.is_null() {
            return Ok(Value::Text(String::new()));
        }
        let channel = channel_val.to_pg_text();
        if channel.is_empty() {
            return Err(SqlError::Pg {
                code: "22023",
                message: "channel name cannot be empty".into(),
            });
        }
        let payload = if payload_val.is_null() {
            String::new()
        } else {
            payload_val.to_pg_text()
        };
        if payload.len() >= 8000 {
            return Err(SqlError::Pg {
                code: "22023",
                message: "payload string too long".into(),
            });
        }
        self.pending_notifications
            .borrow_mut()
            .push(ChannelAction::Notify { channel, payload });
        Ok(Value::Text(String::new()))
    }

    fn eval_pg_basetype(&self, vals: &[Value]) -> SqlResult<Value> {
        let [arg] = vals else {
            return Err(crate::extensions::undefined_function("pg_basetype", vals));
        };
        if arg.is_null() {
            return Ok(Value::Null);
        }
        let oid = match arg {
            Value::Int64(oid) => *oid,
            Value::Text(s) => {
                if let Ok(oid) = s.trim().parse::<i64>() {
                    oid
                } else {
                    let catalog = self.catalog()?;
                    let enums = self.with_view(|v| catalog.enums(v))?;
                    self.type_oid(s, enums)?
                }
            }
            other => other.as_i64()?.unwrap_or(0),
        };
        if oid <= 0 {
            return Ok(Value::Int64(0));
        }
        if crate::pg_catalog::is_known_base_type_oid(oid) {
            return Ok(Value::Int64(oid));
        }
        if crate::pg_catalog::may_be_domain_oid(oid) {
            let matched = self.with_catalog(|catalog, vw| {
                for d in catalog.domains(vw)? {
                    if crate::pg_catalog::domain_type_oid(d.id) == oid {
                        return Ok(Some((d.clone(), false)));
                    }
                    if crate::pg_catalog::domain_array_type_oid(d.id) == oid {
                        return Ok(Some((d.clone(), true)));
                    }
                }
                Ok(None)
            })?;
            if let Some((d, is_array)) = matched {
                return Ok(Value::Int64(if is_array {
                    oid
                } else {
                    self.domain_root_base_oid(&d)?
                }));
            }
        }
        let exists = self.with_catalog(|catalog, vw| {
            let enums = catalog.enums(vw)?;
            for i in 0..enums.len() {
                if crate::pg_catalog::enum_type_oid(i) == oid
                    || crate::pg_catalog::enum_array_type_oid(i) == oid
                {
                    return Ok(true);
                }
            }
            for t in crate::catalog::list_composites(vw)? {
                let comp_oid = crate::pg_catalog::table_oid(t.id);
                let arr_oid = crate::pg_catalog::composite_array_type_oid(&RowType::named(t));
                if comp_oid == oid || arr_oid == oid {
                    return Ok(true);
                }
            }
            if catalog
                .heads(vw)?
                .iter()
                .any(|t| crate::pg_catalog::table_oid(t.id) == oid)
            {
                return Ok(true);
            }
            if (0..catalog.views(vw)?.len()).any(|i| crate::pg_catalog::view_oid(i) == oid) {
                return Ok(true);
            }
            Ok(false)
        })?;
        Ok(Value::Int64(if exists { oid } else { 0 }))
    }

    fn eval_pg_relation_is_updatable(&self, vals: &[Value]) -> SqlResult<Value> {
        let [rel, inc_triggers] = vals else {
            return Err(crate::extensions::undefined_function(
                "pg_relation_is_updatable",
                vals,
            ));
        };
        if rel.is_null() || inc_triggers.is_null() {
            return Ok(Value::Null);
        }
        let oid = match rel {
            Value::Int64(oid) => *oid,
            Value::Text(name) => self.relation_oid(name)?,
            other => other.as_i64()?.unwrap_or(0),
        };
        let include_triggers = inc_triggers
            .cast_to(&DataType::Bool)?
            .as_bool()?
            .unwrap_or(false);
        let mask = self.with_catalog(|catalog, vw| {
            if catalog
                .heads(vw)?
                .iter()
                .any(|t| crate::pg_catalog::table_oid(t.id) == oid)
            {
                // CMD_UPDATE (4) | CMD_INSERT (8) | CMD_DELETE (16) = 28
                return Ok(28i64);
            }
            for (i, v) in catalog.views(vw)?.iter().enumerate() {
                if crate::pg_catalog::view_oid(i) == oid {
                    if !include_triggers {
                        return Ok(0i64);
                    }
                    let mut m = 0i64;
                    for tr in &v.triggers {
                        if tr.enabled && tr.time == crate::plpgsql::TriggerTime::InsteadOf {
                            if tr.events.update {
                                m |= 4;
                            }
                            if tr.events.insert {
                                m |= 8;
                            }
                            if tr.events.delete {
                                m |= 16;
                            }
                        }
                    }
                    return Ok(m);
                }
            }
            Ok(0i64)
        })?;
        Ok(Value::Int64(mask))
    }

    /// `current_setting(name [, missing_ok])`.
    fn eval_current_setting(&self, vals: &[Value]) -> SqlResult<Value> {
        if !(1..=2).contains(&vals.len()) {
            return Err(crate::extensions::undefined_function(
                "current_setting",
                vals,
            ));
        }
        if vals.iter().any(Value::is_null) {
            return Ok(Value::Null);
        }
        let missing_ok = match vals.get(1) {
            Some(v) => v.as_bool()?.unwrap_or(false),
            None => false,
        };
        let key = vals[0].to_pg_text().to_ascii_lowercase();
        let pending_entry = self
            .pending_settings
            .borrow()
            .iter()
            .rev()
            .find(|(k, _, _)| *k == key)
            .map(|(_, v, _)| v.clone());
        let found = if is_capped_timeout(&key) {
            Some(match pending_entry {
                Some(Some(v)) => self.effective_timeout_display(&key, Some(&v)),
                Some(None) => {
                    self.effective_timeout_display(&key, self.initial_setting(&key).as_deref())
                }
                None => {
                    let fork = self.fork.borrow();
                    let settings = fork.as_ref().map_or(&self.settings, |f| &f.settings);
                    self.effective_timeout_display(&key, settings.get(&key).map(String::as_str))
                }
            })
        } else if key == "work_mem" {
            Some(match pending_entry {
                Some(Some(v)) => self.effective_work_mem_display(Some(&v)),
                Some(None) => {
                    self.effective_work_mem_display(self.initial_setting(&key).as_deref())
                }
                None => {
                    let fork = self.fork.borrow();
                    let settings = fork.as_ref().map_or(&self.settings, |f| &f.settings);
                    self.effective_work_mem_display(settings.get(&key).map(String::as_str))
                }
            })
        } else {
            match pending_entry {
                Some(Some(v)) => Some(v),
                Some(None) => Some(
                    self.initial_setting(&key)
                        .or_else(|| fixed_setting(&key).map(str::to_string))
                        .unwrap_or_default(),
                ),
                None => {
                    // A function may have changed it.
                    let fork = self.fork.borrow();
                    let settings = fork.as_ref().map_or(&self.settings, |f| &f.settings);
                    self.dynamic_setting(&key)
                        .or_else(|| settings.get(&key).cloned())
                        .or_else(|| fixed_setting(&key).map(str::to_string))
                }
            }
        };
        match found {
            Some(val) => Ok(Value::Text(val)),
            // Built-in PostgreSQL names without a dot that Kvist does not store keep returning
            // `''` so drivers, ORMs and pg_dump do not break. Custom names (with a dot) that were
            // set earlier in the session also return `''` after RESET/ROLLBACK/DISCARD ALL.
            None if !key.contains('.') || self.is_known_custom_setting(&key) => {
                Ok(Value::Text(String::new()))
            }
            None if missing_ok => Ok(Value::Null),
            None => Err(SqlError::Pg {
                code: "42704",
                message: format!("unrecognized configuration parameter \"{key}\""),
            }),
        }
    }

    fn is_known_custom_setting(&self, key: &str) -> bool {
        if self.known_custom_settings.borrow().contains(key) {
            return true;
        }
        self.fork
            .borrow()
            .as_ref()
            .is_some_and(|f| f.known_custom_settings.borrow().contains(key))
    }

    /// Settings whose values come from session state rather than `self.settings`.
    fn dynamic_setting(&self, lower: &str) -> Option<String> {
        Some(match lower {
            "kvist.branch" | "branch" => self.branch.clone(),
            "kvist.as_of_commit" => self
                .effective_as_of_commit()
                .map(|c| c.0.to_string())
                .unwrap_or_else(|| "latest".into()),
            "kvist.track_reads" => {
                if self.is_tracking_reads() {
                    "on".into()
                } else {
                    "off".into()
                }
            }
            "is_superuser" => {
                if self.is_superuser() {
                    "on".into()
                } else {
                    "off".into()
                }
            }
            "transaction_isolation" => {
                let iso = self
                    .tx
                    .as_ref()
                    .map(|tx| tx.isolation)
                    .unwrap_or_else(|| self.default_isolation_level());
                isolation_name(iso).into()
            }
            "default_transaction_isolation" => {
                isolation_name(self.default_isolation_level()).into()
            }
            "transaction_read_only" => {
                if self.is_read_only_tx() {
                    "on".into()
                } else {
                    "off".into()
                }
            }
            "default_transaction_read_only" => {
                if self.default_read_only() {
                    "on".into()
                } else {
                    "off".into()
                }
            }
            "in_hot_standby" => {
                if self.store.is_in_recovery() {
                    "on".into()
                } else {
                    "off".into()
                }
            }
            _ => return None,
        })
    }

    /// `pg_sleep(seconds)`. It returns `void`, which looks like an empty text.
    #[inline(never)]
    fn sleep(&self, args: &[Value]) -> SqlResult<Value> {
        kvist_store::check_blocking_allowed("pg_sleep")?;
        let [seconds] = args else {
            return Err(crate::extensions::undefined_function("pg_sleep", args));
        };
        count_volatile_call();
        let Some(seconds) = seconds.as_f64()? else {
            return Ok(Value::Null);
        };
        let start = std::time::Instant::now();
        // More than a client can wait for.
        let total = std::time::Duration::try_from_secs_f64(seconds.clamp(0.0, 1e15));
        let total = total.unwrap_or_default();
        loop {
            self.interrupt.check()?;
            let rest = total.saturating_sub(start.elapsed());
            if rest.is_zero() {
                return Ok(Value::Text(String::new()));
            }
            std::thread::sleep(rest.min(kvist_store::LOCK_POLL));
        }
    }

    /// `None` if an argument is NULL.
    fn advisory_key(&self, args: &[Value]) -> SqlResult<Option<AdvisoryKey>> {
        let mut parts = Vec::new();
        for arg in args {
            match arg.as_i64()? {
                Some(n) => parts.push(n),
                None => return Ok(None),
            }
        }
        let key = match parts[..] {
            [key] => key,
            [a, b] => (i64::from(a as i32) << 32) | i64::from(b as u32),
            _ => return Err(SqlError::internal("wrong number of advisory lock keys")),
        };
        Ok(Some(AdvisoryKey {
            branch_id: self.branch_id.unwrap_or(0),
            database: self.database.to_ascii_lowercase(),
            is_pair: parts.len() == 2,
            key,
        }))
    }

    fn eval_kvist_session_fn(
        &self,
        name: &str,
        args: &[Expr],
        env: &RowEnv<'_>,
        ctes: &CteMap,
    ) -> SqlResult<Value> {
        count_volatile_call();
        match name.to_ascii_lowercase().as_str() {
            "kvist_current_commit" => {
                let cid = self.active_commit_id()?;
                Ok(Value::Int64(cid.0 as i64))
            }
            "kvist_last_commit" => {
                let cid = match self.last_commit_id {
                    Some(c) => c,
                    None => self.active_commit_id()?,
                };
                Ok(Value::Int64(cid.0 as i64))
            }
            "kvist_register_read_set" => {
                interrupt::before_side_effect("kvist_register_read_set")?;
                let Some(a0) = args.first() else {
                    return Err(SqlError::invalid_value(
                        "kvist_register_read_set(sub_id) requires 1 argument",
                    ));
                };
                let sub_id = self.eval_expr_full(a0, env, ctes)?.to_pg_text();
                let mut rs = self.snapshot_current_read_set()?;
                rs.normalize();
                // Register first, THEN check whether the branch head moved since our snapshot and
                // touched any key in this ReadSet. A commit landing in between is seen by at least
                // one of the two.
                let mut summary = self
                    .store
                    .reactive()
                    .try_register(sub_id, rs.clone(), false, rs.commit_id.0)
                    .map_err(SqlError::invalid_value)?;
                let rs_branch = rs.branch.clone();
                let rs_cid = rs.commit_id;
                let head = self.store.branch_head(&rs_branch).unwrap_or(rs_cid);
                summary.head_commit = head.0;
                summary.stale = if head != rs_cid {
                    match self.store.diff_commits(rs_cid, head) {
                        Ok((diffs, _)) => {
                            let mut written: Vec<Vec<u8>> = diffs
                                .into_iter()
                                .map(|d| match d {
                                    DiffEntry::Added { key, .. }
                                    | DiffEntry::Removed { key, .. }
                                    | DiffEntry::Modified { key, .. } => key,
                                })
                                .collect();
                            written.sort();
                            written.dedup();
                            let synthetic = kvist_store::CommitEvent {
                                branch: rs_branch.clone(),
                                commit_id: head,
                                timestamp_ms: 0,
                                written_keys: written,
                                deleted_ranges: Vec::new(),
                                full_branch_invalidation: false,
                                rewound: false,
                            };
                            rs.intersects(&synthetic)
                        }
                        Err(StoreError::NeedsOffload) => {
                            return Err(StoreError::NeedsOffload.into());
                        }
                        Err(_) => true,
                    }
                } else {
                    false
                };
                let json = serde_json::to_string(&summary)
                    .map_err(|e| SqlError::internal(e.to_string()))?;
                Ok(Value::Text(json))
            }
            "kvist_unregister_read_set" => {
                interrupt::before_side_effect("kvist_unregister_read_set")?;
                let Some(a0) = args.first() else {
                    return Err(SqlError::invalid_value(
                        "kvist_unregister_read_set(sub_id) requires 1 argument",
                    ));
                };
                let sub_id = self.eval_expr_full(a0, env, ctes)?.to_pg_text();
                Ok(Value::Bool(
                    self.store.reactive().unregister(&self.branch, &sub_id),
                ))
            }
            "kvist_unregister_read_sets_by_prefix" => {
                interrupt::before_side_effect("kvist_unregister_read_sets_by_prefix")?;
                let Some(a0) = args.first() else {
                    return Err(SqlError::invalid_value(
                        "kvist_unregister_read_sets_by_prefix(prefix) requires 1 argument",
                    ));
                };
                let prefix = self.eval_expr_full(a0, env, ctes)?.to_pg_text();
                if prefix.len() < 4 {
                    return Err(SqlError::invalid_value(
                        "kvist_unregister_read_sets_by_prefix requires a prefix of at least 4 characters",
                    ));
                }
                let removed = self
                    .store
                    .reactive()
                    .unregister_by_prefix(&self.branch, &prefix);
                Ok(Value::Int64(removed as i64))
            }
            _ => eval_expr(
                &Expr::Function {
                    name: name.to_string(),
                    function_id: None,
                    args: args.to_vec(),
                    distinct: false,
                    over: None,
                    filter: None,
                    order_by: Vec::new(),
                },
                env,
            ),
        }
    }

    /// Fails if the query uses columns that can differ within a group.
    fn check_grouping(
        &self,
        sel: &SelectStmt,
        group_by: &[Expr],
        common_group_by: &[Expr],
        outer_aggs: &[Expr],
        bindings: &[(Option<String>, String)],
        ctes: &CteMap,
    ) -> SqlResult<()> {
        let mut grouping = Grouping::new_with_common(group_by, common_group_by, bindings);
        for tf in sel.from.iter().chain(sel.joins.iter().map(|j| &j.right)) {
            if let TableFactor::Table {
                schema,
                name,
                alias,
                ..
            } = tf
                && !(schema.is_none() && ctes.contains_key(&name.to_ascii_lowercase()))
                && let Some(table) = self.resolve_table_cached(schema.as_deref(), name)?
            {
                grouping.add_table(alias.as_ref().unwrap_or(name), &table);
            }
        }
        for oa in outer_aggs {
            if is_grouping_call(oa) {
                grouping.check(oa)?;
            }
        }
        if let Some(h) = &sel.having {
            grouping.check(h)?;
        }
        grouping.check_output(&sel.projection)
    }

    #[allow(clippy::too_many_arguments, clippy::type_complexity)]
    fn exec_vectorized_aggregation(
        &self,
        sel: &SelectStmt,
        group_by: &[Expr],
        // Those that subqueries need, from `take_outer_aggregates`.
        outer_aggs: &[Expr],
        col_bindings: &[(Option<String>, String)],
        col_types: &[DataType],
        rows: &[Vec<Value>],
        params: &[Value],
        ctes: &CteMap,
    ) -> SqlResult<(Vec<ColumnInfo>, Vec<Vec<Value>>)> {
        let outer = self.outer();
        // Collect all aggregate call expressions referenced in projection & HAVING
        let mut agg_exprs: Vec<Expr> = Vec::new();
        for item in &sel.projection {
            if let SelectItem::Expr { expr, .. } = item {
                collect_aggregates(expr, &mut agg_exprs);
            }
        }
        if let Some(h) = &sel.having {
            collect_aggregates(h, &mut agg_exprs);
        }
        let own_aggs = agg_exprs.len();
        agg_exprs.extend_from_slice(outer_aggs);

        let empty_env = RowEnv::empty(params, &self.branch);
        // Disable compiled fast-path if any aggregate uses FILTER, ORDER BY, or two values per row
        let has_special_agg = agg_exprs.iter().any(|ae| match ae {
            Expr::Function {
                filter, order_by, ..
            } => filter.is_some() || !order_by.is_empty() || takes_pairs(ae, &empty_env),
            _ => false,
        });

        // Pre-compile GROUP BY and aggregate argument expressions ONCE (zero string scans per row!)
        let compiled_groups: Option<Vec<CompiledExpr>> = if has_special_agg {
            None
        } else {
            group_by
                .iter()
                .map(|ge| compile_expr(ge, col_bindings, params))
                .collect()
        };
        let compiled_aggs: Option<Vec<Option<CompiledExpr>>> = if has_special_agg {
            None
        } else {
            agg_exprs
                .iter()
                .map(|ae| {
                    if let Expr::Function { args, .. } = ae {
                        if matches!(args.first(), Some(Expr::Wildcard) | None) {
                            Some(None)
                        } else {
                            compile_expr(&args[0], col_bindings, params).map(Some)
                        }
                    } else {
                        None
                    }
                })
                .collect()
        };

        if group_by.is_empty() {
            // Single-group aggregation (no GROUP BY): skip HashMap/GroupKey hashing per row.
            let sample_row = rows
                .first()
                .cloned()
                .unwrap_or_else(|| vec![Value::Null; col_bindings.len()]);
            let states = if let Some(ca) = &compiled_aggs {
                let mut states: Vec<AggState> = agg_exprs
                    .iter()
                    .map(|ae| make_agg_state(ae, &empty_env))
                    .collect();
                for r in rows {
                    self.interrupt.tick()?;
                    for (st, ac) in states.iter_mut().zip(ca.iter()) {
                        match ac {
                            None => st.update(&Value::Int64(1))?,
                            Some(ce) => {
                                if let Some(n) = ce.eval_i64(r) {
                                    st.update(&Value::Int64(n))?;
                                } else {
                                    let av = ce.eval_val(r)?;
                                    st.update(&av)?;
                                }
                            }
                        }
                    }
                }
                states
            } else {
                let mut states = Vec::with_capacity(agg_exprs.len());
                for ae in &agg_exprs {
                    let mut st = make_agg_state(ae, &empty_env);
                    let is_pair = takes_pairs(ae, &empty_env);
                    if let Expr::Function {
                        args,
                        filter,
                        order_by,
                        ..
                    } = ae
                    {
                        let ordered_indices: Option<Vec<usize>> = if order_by.is_empty() {
                            None
                        } else {
                            let mut keyed: Vec<(Vec<Value>, usize)> =
                                Vec::with_capacity(rows.len());
                            for (ri, r) in rows.iter().enumerate() {
                                self.interrupt.tick()?;
                                let env = RowEnv {
                                    col_names: col_bindings,
                                    values: r,
                                    types: col_types,
                                    params,
                                    active_branch: &self.branch,
                                    outer: &outer,
                                };
                                let mut ks = Vec::with_capacity(order_by.len());
                                for ob in order_by {
                                    ks.push(self.eval_expr_full(&ob.expr, &env, ctes)?);
                                }
                                keyed.push((ks, ri));
                            }
                            kvist_store::check_inline_time()?;
                            keyed.sort_by(|(ka, _), (kb, _)| {
                                for (i, ob) in order_by.iter().enumerate() {
                                    let cmp = compare_order_values(
                                        &ka[i],
                                        &kb[i],
                                        ob.asc,
                                        ob.nulls_first,
                                    );
                                    if cmp != Ordering::Equal {
                                        return cmp;
                                    }
                                }
                                Ordering::Equal
                            });
                            Some(keyed.into_iter().map(|(_, ri)| ri).collect())
                        };
                        let mut eval_row = |r: &[Value]| -> SqlResult<()> {
                            self.interrupt.tick()?;
                            let env = RowEnv {
                                col_names: col_bindings,
                                values: r,
                                types: col_types,
                                params,
                                active_branch: &self.branch,
                                outer: &outer,
                            };
                            if let Some(fexpr) = filter
                                && self.eval_expr_full(fexpr, &env, ctes)?.as_bool()? != Some(true)
                            {
                                return Ok(());
                            }
                            if is_pair {
                                let kv = self.eval_expr_full(&args[0], &env, ctes)?;
                                let vv = self.eval_expr_full(&args[1], &env, ctes)?;
                                st.update_pair(&kv, &vv)?;
                            } else if matches!(args.first(), Some(Expr::Wildcard) | None) {
                                st.update(&Value::Int64(1))?;
                            } else {
                                let av = self.eval_expr_full(&args[0], &env, ctes)?;
                                st.update(&av)?;
                            }
                            Ok(())
                        };
                        if let Some(indices) = ordered_indices {
                            for ri in indices {
                                eval_row(&rows[ri])?;
                            }
                        } else {
                            for r in rows {
                                eval_row(r)?;
                            }
                        }
                    }
                    if let Some(fraction) = fraction_argument(ae) {
                        let env = RowEnv {
                            col_names: col_bindings,
                            values: &sample_row,
                            types: col_types,
                            params,
                            active_branch: &self.branch,
                            outer: &outer,
                        };
                        st.set_fraction(self.eval_expr_full(fraction, &env, ctes)?);
                    }
                    states.push(st);
                }
                states
            };
            let from = (col_bindings, col_types);
            return self.rows_of_groups(
                sel,
                (&agg_exprs, own_aggs),
                from,
                None,
                std::iter::once(Ok((sample_row, states))),
                params,
                ctes,
            );
        }

        // Group rows into hash buckets (chunked 1,024-row vectorized pass)
        let track_mem = memory::is_tracking_active();
        let mut group_mem = MemoryReservation::new();
        let agg_state_bytes = agg_exprs.len() * std::mem::size_of::<AggState>() + 32;
        let mut groups: HashMap<GroupKey, (Vec<Value>, Vec<AggState>)> = HashMap::new();
        let mut group_order: Vec<GroupKey> = Vec::new();

        if let (Some(cg), Some(ca)) = (&compiled_groups, &compiled_aggs) {
            let mut gkey_buf = Vec::with_capacity(cg.len());
            for chunk in rows.chunks(crate::vectorized::CHUNK_SIZE) {
                for r in chunk {
                    self.interrupt.tick()?;
                    gkey_buf.clear();
                    for ge in cg {
                        let gv = ge.eval_val(r)?;
                        gkey_buf.push(HashableValue::from_value(&gv));
                    }
                    let gkey = GroupKey(gkey_buf.clone());
                    let entry = match groups.entry(gkey) {
                        std::collections::hash_map::Entry::Occupied(occ) => occ.into_mut(),
                        std::collections::hash_map::Entry::Vacant(vac) => {
                            let key = vac.key();
                            if track_mem {
                                group_mem.try_grow(
                                    2 * estimate_group_key_bytes(&key.0)
                                        + estimate_row_bytes(r)
                                        + agg_state_bytes,
                                )?;
                            }
                            group_order.push(key.clone());
                            let states = agg_exprs
                                .iter()
                                .map(|ae| make_agg_state(ae, &empty_env))
                                .collect();
                            vac.insert((r.clone(), states))
                        }
                    };
                    for (st, ac) in entry.1.iter_mut().zip(ca.iter()) {
                        match ac {
                            None => st.update(&Value::Int64(1))?,
                            Some(ce) => {
                                if let Some(n) = ce.eval_i64(r) {
                                    st.update(&Value::Int64(n))?;
                                } else {
                                    let av = ce.eval_val(r)?;
                                    st.update(&av)?;
                                }
                            }
                        }
                    }
                }
            }
        } else {
            // General path: supports FILTER (WHERE ...), aggregate ORDER BY, json_object_agg, subqueries!
            let mut grouped_rows: HashMap<GroupKey, Vec<usize>> = HashMap::new();
            for (r_idx, r) in rows.iter().enumerate() {
                self.interrupt.tick()?;
                let env = RowEnv {
                    col_names: col_bindings,
                    values: r,
                    types: col_types,
                    params,
                    active_branch: &self.branch,
                    outer: &outer,
                };
                let mut gvals = Vec::with_capacity(group_by.len());
                for ge in group_by {
                    gvals.push(self.eval_expr_full(ge, &env, ctes)?);
                }
                let gkey = GroupKey(gvals.iter().map(HashableValue::from_value).collect());
                match grouped_rows.entry(gkey) {
                    std::collections::hash_map::Entry::Occupied(mut occ) => {
                        if track_mem {
                            group_mem.try_grow(std::mem::size_of::<usize>())?;
                        }
                        occ.get_mut().push(r_idx);
                    }
                    std::collections::hash_map::Entry::Vacant(vac) => {
                        let key = vac.key();
                        if track_mem {
                            group_mem.try_grow(
                                2 * estimate_group_key_bytes(&key.0)
                                    + std::mem::size_of::<Vec<usize>>()
                                    + std::mem::size_of::<usize>()
                                    + 16,
                            )?;
                        }
                        group_order.push(key.clone());
                        vac.insert(vec![r_idx]);
                    }
                }
            }

            for gkey in &group_order {
                let r_indices = &grouped_rows[gkey];
                let sample_row = rows[r_indices[0]].clone();
                let mut states = Vec::with_capacity(agg_exprs.len());
                for ae in &agg_exprs {
                    let mut st = make_agg_state(ae, &empty_env);
                    let is_pair = takes_pairs(ae, &empty_env);
                    if let Expr::Function {
                        args,
                        filter,
                        order_by,
                        ..
                    } = ae
                    {
                        // Apply optional aggregate ORDER BY within this group
                        let ordered_indices: Vec<usize> = if order_by.is_empty() {
                            r_indices.clone()
                        } else {
                            let mut keyed: Vec<(Vec<Value>, usize)> =
                                Vec::with_capacity(r_indices.len());
                            for &ri in r_indices {
                                self.interrupt.tick()?;
                                let env = RowEnv {
                                    col_names: col_bindings,
                                    values: &rows[ri],
                                    types: col_types,
                                    params,
                                    active_branch: &self.branch,
                                    outer: &outer,
                                };
                                let mut ks = Vec::with_capacity(order_by.len());
                                for ob in order_by {
                                    ks.push(self.eval_expr_full(&ob.expr, &env, ctes)?);
                                }
                                keyed.push((ks, ri));
                            }
                            kvist_store::check_inline_time()?;
                            keyed.sort_by(|(ka, _), (kb, _)| {
                                for (i, ob) in order_by.iter().enumerate() {
                                    let cmp = compare_order_values(
                                        &ka[i],
                                        &kb[i],
                                        ob.asc,
                                        ob.nulls_first,
                                    );
                                    if cmp != Ordering::Equal {
                                        return cmp;
                                    }
                                }
                                Ordering::Equal
                            });
                            keyed.into_iter().map(|(_, ri)| ri).collect()
                        };

                        for ri in ordered_indices {
                            self.interrupt.tick()?;
                            let env = RowEnv {
                                col_names: col_bindings,
                                values: &rows[ri],
                                types: col_types,
                                params,
                                active_branch: &self.branch,
                                outer: &outer,
                            };
                            if let Some(fexpr) = filter
                                && self.eval_expr_full(fexpr, &env, ctes)?.as_bool()? != Some(true)
                            {
                                continue;
                            }
                            if is_pair {
                                let kv = self.eval_expr_full(&args[0], &env, ctes)?;
                                let vv = self.eval_expr_full(&args[1], &env, ctes)?;
                                st.update_pair(&kv, &vv)?;
                            } else if matches!(args.first(), Some(Expr::Wildcard) | None) {
                                st.update(&Value::Int64(1))?;
                            } else {
                                let av = self.eval_expr_full(&args[0], &env, ctes)?;
                                st.update(&av)?;
                            }
                        }
                    }
                    if let Some(fraction) = fraction_argument(ae) {
                        let env = RowEnv {
                            col_names: col_bindings,
                            values: &sample_row,
                            types: col_types,
                            params,
                            active_branch: &self.branch,
                            outer: &outer,
                        };
                        st.set_fraction(self.eval_expr_full(fraction, &env, ctes)?);
                    }
                    states.push(st);
                }
                groups.insert(gkey.clone(), (sample_row, states));
            }
        }

        // SQL standard: `SELECT COUNT(*) FROM empty_table` (no GROUP BY) returns 1 row!
        if groups.is_empty() && sel.group_by.is_empty() {
            let empty_env = RowEnv::empty(params, &self.branch);
            let gkey = GroupKey(Vec::new());
            let row = vec![Value::Null; col_bindings.len()];
            let mut states = Vec::with_capacity(agg_exprs.len());
            for ae in &agg_exprs {
                let mut state = make_agg_state(ae, &empty_env);
                if let Some(fraction) = fraction_argument(ae) {
                    let env = RowEnv {
                        col_names: col_bindings,
                        values: &row,
                        types: col_types,
                        params,
                        active_branch: &self.branch,
                        outer: &outer,
                    };
                    state.set_fraction(self.eval_expr_full(fraction, &env, ctes)?);
                }
                states.push(state);
            }
            groups.insert(gkey.clone(), (row, states));
            group_order.push(gkey);
        }

        let groups = (group_order.iter())
            .filter_map(|key| groups.remove(key))
            .map(Ok);
        let from = (col_bindings, col_types);
        self.rows_of_groups(
            sel,
            (&agg_exprs, own_aggs),
            from,
            None,
            groups,
            params,
            ctes,
        )
    }

    /// The result of a query with aggregates. A group has its first row, or only the `kept` columns of
    /// it, and what was computed for each of `aggs`. The first `own_aggs` of these are of this query, the
    /// others are needed by its subqueries.
    #[allow(clippy::too_many_arguments)]
    fn rows_of_groups(
        &self,
        sel: &SelectStmt,
        (agg_exprs, own_aggs): (&[Expr], usize),
        (col_bindings, col_types): (&[(Option<String>, String)], &[DataType]),
        kept: Option<&[usize]>,
        groups: impl Iterator<Item = SqlResult<(Vec<Value>, Vec<AggState>)>>,
        params: &[Value],
        ctes: &CteMap,
    ) -> SqlResult<(Vec<ColumnInfo>, Vec<Vec<Value>>)> {
        let outer = self.outer();
        // The row of each group, followed by its aggregates.
        let (mut ext_names, mut ext_types) = match kept {
            None => (col_bindings.to_vec(), col_types.to_vec()),
            Some(kept) => (kept.iter())
                .map(|c| (col_bindings[*c].clone(), col_types[*c].clone()))
                .unzip(),
        };
        let width = ext_names.len();
        for (i, agg) in agg_exprs.iter().enumerate() {
            let known = self.with_types(col_bindings, col_types, ctes, |env| static_type(agg, env));
            let name = match i.checked_sub(own_aggs) {
                Some(i) => placeholder("outer", i),
                None => placeholder("agg", i),
            };
            ext_names.push((None, name));
            ext_types.push(known.unwrap_or(DataType::Text));
        }
        let having = sel
            .having
            .as_ref()
            .map(|h| rewrite_aggregates(h, &agg_exprs[..own_aggs]));
        let mut ext_mem = MemoryReservation::new();
        let tracking = memory::is_tracking_active();
        let mut ext_rows = Vec::with_capacity(groups.size_hint().0);
        for group in groups {
            self.interrupt.tick()?;
            let (mut row, states) = group?;
            for state in states {
                row.push(state.finalize()?);
            }
            let env = RowEnv {
                col_names: &ext_names,
                values: &row,
                types: &ext_types,
                params,
                active_branch: &self.branch,
                outer: &outer,
            };
            if let Some(h) = &having
                && self.eval_expr_full(h, &env, ctes)?.as_bool()? != Some(true)
            {
                continue;
            }
            if tracking {
                ext_mem.try_grow_row(&row)?;
            }
            ext_rows.push(row);
        }
        let unknown: Vec<usize> = (agg_exprs.iter().enumerate())
            .filter(|(_, agg)| {
                self.with_types(col_bindings, col_types, ctes, |env| static_type(agg, env))
                    .is_none()
            })
            .map(|(i, _)| width + i)
            .collect();
        for i in unknown {
            if let Some(v) = ext_rows.iter().map(|r| &r[i]).find(|v| !v.is_null()) {
                ext_types[i] = v.data_type();
            }
        }

        let items: Vec<SelectItem> = (sel.projection.iter())
            .map(|item| match item {
                SelectItem::Expr { expr, alias } => SelectItem::Expr {
                    expr: rewrite_aggregates(expr, &agg_exprs[..own_aggs]),
                    alias: (alias.clone()).or_else(|| Some(default_expr_name(expr))),
                },
                other => other.clone(),
            })
            .collect();
        self.project_items(&items, &ext_names, &ext_types, ext_rows, None, params, ctes)
    }

    /// Aggregation with `GROUPING SETS` / `ROLLUP` / `CUBE` / `GROUP BY ()` / `GROUP BY DISTINCT`
    /// or `GROUPING(...)` bitmask expressions.
    #[allow(clippy::too_many_arguments, clippy::type_complexity)]
    fn exec_grouping_sets_aggregation(
        &self,
        sel: &SelectStmt,
        expanded: &ExpandedGroupingSets,
        outer_aggs: &[Expr],
        col_bindings: &[(Option<String>, String)],
        col_types: &[DataType],
        rows: &[Vec<Value>],
        params: &[Value],
        ctes: &CteMap,
    ) -> SqlResult<(Vec<ColumnInfo>, Vec<Vec<Value>>)> {
        let outer = self.outer();

        let mut agg_exprs: Vec<Expr> = Vec::new();
        let mut grouping_funcs: Vec<Expr> = Vec::new();
        let mut seen_gfuncs: HashSet<String> = HashSet::new();
        let mut add_gfuncs = |expr: &Expr| {
            let mut found = Vec::new();
            collect_groupings(expr, &mut found);
            for gf in found {
                if seen_gfuncs.insert(format!("{gf:?}")) {
                    grouping_funcs.push(gf);
                }
            }
        };
        for item in &sel.projection {
            if let SelectItem::Expr { expr, .. } = item {
                collect_aggregates(expr, &mut agg_exprs);
                add_gfuncs(expr);
            }
        }
        if let Some(h) = &sel.having {
            collect_aggregates(h, &mut agg_exprs);
            add_gfuncs(h);
        }
        let own_aggs = agg_exprs.len();
        let own_gfuncs = grouping_funcs.len();
        // Outer hoisted entries (`placeholder("outer", i)`) may be either aggregates or `GROUPING(...)`.
        let mut outer_agg_slots: Vec<(usize, usize)> = Vec::new();
        let mut outer_gfunc_slots: Vec<(usize, usize)> = Vec::new();
        for (outer_i, oa) in outer_aggs.iter().enumerate() {
            if is_grouping_call(oa) {
                let gf_idx = grouping_funcs.len();
                grouping_funcs.push(oa.clone());
                outer_gfunc_slots.push((outer_i, gf_idx));
            } else {
                let agg_idx = agg_exprs.len();
                agg_exprs.push(oa.clone());
                outer_agg_slots.push((outer_i, agg_idx));
            }
        }

        // Base tables in FROM/JOIN for PK functional dependency tracking per grouping set.
        let mut pk_tables: Vec<(String, Arc<TableSchema>)> = Vec::new();
        for tf in sel.from.iter().chain(sel.joins.iter().map(|j| &j.right)) {
            if let TableFactor::Table {
                schema,
                name,
                alias,
                ..
            } = tf
                && !(schema.is_none() && ctes.contains_key(&name.to_ascii_lowercase()))
                && let Some(table) = self.resolve_table_cached(schema.as_deref(), name)?
            {
                pk_tables.push((alias.as_ref().unwrap_or(name).clone(), table));
            }
        }

        // Non-column grouping expressions that reference columns (e.g. `a + b`, `lower(dept)`) get
        // placeholder slots so rolled-up sets evaluate them to NULL while active sets expose the
        // computed group key. Column-free constants (`1`, `'foo'`, `1 + 1`) are skipped so they
        // never rewrite unrelated constants in SELECT/HAVING (matching PG's `search_indexed_tlist_for_non_var`).
        let mut non_col_exprs: Vec<(usize, usize)> = Vec::new();
        let mut expr_slots: Vec<(String, usize)> = Vec::new();
        for (expr_idx, gexpr) in expanded.all_exprs.iter().enumerate() {
            let mut has_col = false;
            for_each_column(gexpr, &mut |_, _| has_col = true);
            if (has_col || has_real_subquery(gexpr)) && column_of(gexpr, col_bindings).is_none() {
                let slot = non_col_exprs.len();
                non_col_exprs.push((expr_idx, slot));
                expr_slots.push((expanded.all_canon[expr_idx].clone(), slot));
            }
        }

        // Pre-evaluate every distinct grouping expression ONCE per input row.
        let compiled_all_groups: Vec<Option<CompiledExpr>> = expanded
            .all_exprs
            .iter()
            .map(|ge| compile_expr(ge, col_bindings, params))
            .collect();
        let mut row_gvals: Vec<Vec<Value>> = Vec::with_capacity(rows.len());
        let mut row_ghashes: Vec<Vec<HashableValue>> = Vec::with_capacity(rows.len());
        if !expanded.all_exprs.is_empty() {
            for r in rows {
                self.interrupt.tick()?;
                let mut vals = Vec::with_capacity(expanded.all_exprs.len());
                let mut hashes = Vec::with_capacity(expanded.all_exprs.len());
                for (ge, compiled) in expanded.all_exprs.iter().zip(&compiled_all_groups) {
                    let v = if let Some(ce) = compiled {
                        ce.eval_val(r)?
                    } else {
                        let env = RowEnv {
                            col_names: col_bindings,
                            values: r,
                            types: col_types,
                            params,
                            active_branch: &self.branch,
                            outer: &outer,
                        };
                        self.eval_expr_full(ge, &env, ctes)?
                    };
                    hashes.push(HashableValue::from_value(&v));
                    vals.push(v);
                }
                row_gvals.push(vals);
                row_ghashes.push(hashes);
            }
        }

        let empty_env = RowEnv::empty(params, &self.branch);
        let has_special_agg = agg_exprs.iter().any(|ae| match ae {
            Expr::Function {
                filter, order_by, ..
            } => filter.is_some() || !order_by.is_empty() || takes_pairs(ae, &empty_env),
            _ => false,
        });
        let compiled_aggs: Option<Vec<Option<CompiledExpr>>> = if has_special_agg {
            None
        } else {
            agg_exprs
                .iter()
                .map(|ae| {
                    if let Expr::Function { args, .. } = ae {
                        if matches!(args.first(), Some(Expr::Wildcard) | None) {
                            Some(None)
                        } else {
                            compile_expr(&args[0], col_bindings, params).map(Some)
                        }
                    } else {
                        None
                    }
                })
                .collect()
        };

        // Extended schema: [table cols..., non-col grp slots..., gfunc slots..., agg slots...]
        let mut ext_names = col_bindings.to_vec();
        let mut ext_types = col_types.to_vec();
        let grp_offset = ext_names.len();
        for &(expr_idx, slot) in &non_col_exprs {
            let known = self.with_types(col_bindings, col_types, ctes, |env| {
                static_type(&expanded.all_exprs[expr_idx], env)
            });
            ext_names.push((None, placeholder("grp", slot)));
            ext_types.push(known.unwrap_or(DataType::Text));
        }
        for j in 0..grouping_funcs.len() {
            let name = outer_gfunc_slots
                .iter()
                .find_map(|&(outer_i, gf_idx)| (gf_idx == j).then(|| placeholder("outer", outer_i)))
                .unwrap_or_else(|| placeholder("gfunc", j));
            ext_names.push((None, name));
            ext_types.push(DataType::Int4);
        }
        let agg_offset = ext_names.len();
        for (i, agg) in agg_exprs.iter().enumerate() {
            let known = self.with_types(col_bindings, col_types, ctes, |env| static_type(agg, env));
            let name = outer_agg_slots
                .iter()
                .find_map(|&(outer_i, agg_idx)| {
                    (agg_idx == i).then(|| placeholder("outer", outer_i))
                })
                .unwrap_or_else(|| placeholder("agg", i));
            ext_names.push((None, name));
            ext_types.push(known.unwrap_or(DataType::Text));
        }

        let rewrite_expr = |e: &Expr| {
            let e = rewrite_aggregates(e, &agg_exprs[..own_aggs]);
            let e = rewrite_groupings(&e, &grouping_funcs[..own_gfuncs]);
            rewrite_grouping_exprs(&e, &expr_slots, col_bindings)
        };
        let rewrite_direct_arg = |e: &Expr| {
            let e = rewrite_groupings(e, &grouping_funcs[..own_gfuncs]);
            rewrite_grouping_exprs(&e, &expr_slots, col_bindings)
        };
        let having = sel.having.as_ref().map(rewrite_expr);

        let mut ext_rows: Vec<Vec<Value>> = Vec::new();
        for set_indices in &expanded.sets {
            self.interrupt.tick()?;
            let active_cols =
                active_columns_for_set(&expanded.all_exprs, set_indices, col_bindings, &pk_tables);
            let gfunc_vals: Vec<Value> = grouping_funcs
                .iter()
                .map(|gf| {
                    let Expr::Grouping(args) = gf else {
                        return Value::Int64(0);
                    };
                    let mut mask: i64 = 0;
                    for arg in args {
                        let canon = canonical(arg, col_bindings);
                        let active = set_indices
                            .iter()
                            .any(|&idx| expanded.all_canon[idx] == canon);
                        mask = (mask << 1) | i64::from(!active);
                    }
                    Value::Int64(mask)
                })
                .collect();

            if rows.is_empty() {
                // PG semantics: an empty grouping set `()` emits 1 row on 0 input rows;
                // non-empty grouping sets emit 0 rows on 0 input rows.
                if !set_indices.is_empty() {
                    continue;
                }
                let mut prefix = Vec::with_capacity(agg_offset);
                prefix.extend(std::iter::repeat_n(Value::Null, col_bindings.len()));
                prefix.extend(std::iter::repeat_n(Value::Null, non_col_exprs.len()));
                prefix.extend(gfunc_vals.iter().cloned());
                let mut states = Vec::with_capacity(agg_exprs.len());
                for ae in &agg_exprs {
                    let mut state = make_agg_state(ae, &empty_env);
                    if let Some(fraction) = fraction_argument(ae) {
                        let rewritten = rewrite_direct_arg(fraction);
                        let env = RowEnv {
                            col_names: &ext_names[..agg_offset],
                            values: &prefix,
                            types: &ext_types[..agg_offset],
                            params,
                            active_branch: &self.branch,
                            outer: &outer,
                        };
                        state.set_fraction(self.eval_expr_full(&rewritten, &env, ctes)?);
                    }
                    states.push(state);
                }
                let mut row = Vec::with_capacity(ext_names.len());
                row.extend(prefix);
                for state in states {
                    row.push(state.finalize()?);
                }
                if let Some(h) = &having {
                    let env = RowEnv {
                        col_names: &ext_names,
                        values: &row,
                        types: &ext_types,
                        params,
                        active_branch: &self.branch,
                        outer: &outer,
                    };
                    if self.eval_expr_full(h, &env, ctes)?.as_bool()? != Some(true) {
                        continue;
                    }
                }
                ext_rows.push(row);
                continue;
            }

            let track_mem = memory::is_tracking_active();
            let mut group_mem = MemoryReservation::new();
            let agg_state_bytes = agg_exprs.len() * std::mem::size_of::<AggState>() + 32;
            let mut groups: HashMap<GroupKey, (usize, Vec<AggState>)> = HashMap::new();
            let mut group_order: Vec<GroupKey> = Vec::new();

            if let Some(ca) = &compiled_aggs {
                let mut gkey_buf = Vec::with_capacity(set_indices.len());
                for (r_idx, r) in rows.iter().enumerate() {
                    self.interrupt.tick()?;
                    gkey_buf.clear();
                    for &idx in set_indices {
                        gkey_buf.push(row_ghashes[r_idx][idx].clone());
                    }
                    let gkey = GroupKey(gkey_buf.clone());
                    let entry = match groups.entry(gkey) {
                        std::collections::hash_map::Entry::Occupied(occ) => occ.into_mut(),
                        std::collections::hash_map::Entry::Vacant(vac) => {
                            let key = vac.key();
                            if track_mem {
                                group_mem.try_grow(
                                    2 * estimate_group_key_bytes(&key.0) + agg_state_bytes,
                                )?;
                            }
                            group_order.push(key.clone());
                            let states = agg_exprs
                                .iter()
                                .map(|ae| make_agg_state(ae, &empty_env))
                                .collect();
                            vac.insert((r_idx, states))
                        }
                    };
                    for (st, ac) in entry.1.iter_mut().zip(ca.iter()) {
                        match ac {
                            None => st.update(&Value::Int64(1))?,
                            Some(ce) => {
                                if let Some(n) = ce.eval_i64(r) {
                                    st.update(&Value::Int64(n))?;
                                } else {
                                    let av = ce.eval_val(r)?;
                                    st.update(&av)?;
                                }
                            }
                        }
                    }
                }
            } else {
                let mut grouped_rows: HashMap<GroupKey, Vec<usize>> = HashMap::new();
                let mut gkey_buf = Vec::with_capacity(set_indices.len());
                for (r_idx, _) in rows.iter().enumerate() {
                    self.interrupt.tick()?;
                    gkey_buf.clear();
                    for &idx in set_indices {
                        gkey_buf.push(row_ghashes[r_idx][idx].clone());
                    }
                    let gkey = GroupKey(gkey_buf.clone());
                    match grouped_rows.entry(gkey) {
                        std::collections::hash_map::Entry::Occupied(mut occ) => {
                            if track_mem {
                                group_mem.try_grow(std::mem::size_of::<usize>())?;
                            }
                            occ.get_mut().push(r_idx);
                        }
                        std::collections::hash_map::Entry::Vacant(vac) => {
                            let key = vac.key();
                            if track_mem {
                                group_mem.try_grow(
                                    2 * estimate_group_key_bytes(&key.0)
                                        + std::mem::size_of::<Vec<usize>>()
                                        + std::mem::size_of::<usize>()
                                        + 16,
                                )?;
                            }
                            group_order.push(key.clone());
                            vac.insert(vec![r_idx]);
                        }
                    }
                }

                for gkey in &group_order {
                    let r_indices = &grouped_rows[gkey];
                    let first_idx = r_indices[0];
                    let mut states = Vec::with_capacity(agg_exprs.len());
                    for ae in &agg_exprs {
                        let mut st = make_agg_state(ae, &empty_env);
                        let is_pair = takes_pairs(ae, &empty_env);
                        if let Expr::Function {
                            args,
                            filter,
                            order_by,
                            ..
                        } = ae
                        {
                            let ordered_indices: Vec<usize> = if order_by.is_empty() {
                                r_indices.clone()
                            } else {
                                let mut keyed: Vec<(Vec<Value>, usize)> =
                                    Vec::with_capacity(r_indices.len());
                                for &ri in r_indices {
                                    self.interrupt.tick()?;
                                    let env = RowEnv {
                                        col_names: col_bindings,
                                        values: &rows[ri],
                                        types: col_types,
                                        params,
                                        active_branch: &self.branch,
                                        outer: &outer,
                                    };
                                    let mut ks = Vec::with_capacity(order_by.len());
                                    for ob in order_by {
                                        ks.push(self.eval_expr_full(&ob.expr, &env, ctes)?);
                                    }
                                    keyed.push((ks, ri));
                                }
                                kvist_store::check_inline_time()?;
                                keyed.sort_by(|(ka, _), (kb, _)| {
                                    for (i, ob) in order_by.iter().enumerate() {
                                        let cmp = compare_order_values(
                                            &ka[i],
                                            &kb[i],
                                            ob.asc,
                                            ob.nulls_first,
                                        );
                                        if cmp != Ordering::Equal {
                                            return cmp;
                                        }
                                    }
                                    Ordering::Equal
                                });
                                keyed.into_iter().map(|(_, ri)| ri).collect()
                            };

                            for ri in ordered_indices {
                                self.interrupt.tick()?;
                                let env = RowEnv {
                                    col_names: col_bindings,
                                    values: &rows[ri],
                                    types: col_types,
                                    params,
                                    active_branch: &self.branch,
                                    outer: &outer,
                                };
                                if let Some(fexpr) = filter
                                    && self.eval_expr_full(fexpr, &env, ctes)?.as_bool()?
                                        != Some(true)
                                {
                                    continue;
                                }
                                if is_pair {
                                    let kv = self.eval_expr_full(&args[0], &env, ctes)?;
                                    let vv = self.eval_expr_full(&args[1], &env, ctes)?;
                                    st.update_pair(&kv, &vv)?;
                                } else if matches!(args.first(), Some(Expr::Wildcard) | None) {
                                    st.update(&Value::Int64(1))?;
                                } else {
                                    let av = self.eval_expr_full(&args[0], &env, ctes)?;
                                    st.update(&av)?;
                                }
                            }
                        }
                        if let Some(fraction) = fraction_argument(ae) {
                            let mut prefix = Vec::with_capacity(agg_offset);
                            for (ci, val) in rows[first_idx].iter().enumerate() {
                                prefix.push(if active_cols[ci] {
                                    val.clone()
                                } else {
                                    Value::Null
                                });
                            }
                            for &(expr_idx, _) in &non_col_exprs {
                                if set_indices.contains(&expr_idx) {
                                    prefix.push(row_gvals[first_idx][expr_idx].clone());
                                } else {
                                    prefix.push(Value::Null);
                                }
                            }
                            prefix.extend(gfunc_vals.iter().cloned());
                            let rewritten = rewrite_direct_arg(fraction);
                            let env = RowEnv {
                                col_names: &ext_names[..agg_offset],
                                values: &prefix,
                                types: &ext_types[..agg_offset],
                                params,
                                active_branch: &self.branch,
                                outer: &outer,
                            };
                            st.set_fraction(self.eval_expr_full(&rewritten, &env, ctes)?);
                        }
                        states.push(st);
                    }
                    groups.insert(gkey.clone(), (first_idx, states));
                }
            }

            for gkey in group_order {
                let Some((first_idx, states)) = groups.remove(&gkey) else {
                    continue;
                };
                let mut row = Vec::with_capacity(ext_names.len());
                for (ci, val) in rows[first_idx].iter().enumerate() {
                    row.push(if active_cols[ci] {
                        val.clone()
                    } else {
                        Value::Null
                    });
                }
                for &(expr_idx, _) in &non_col_exprs {
                    if set_indices.contains(&expr_idx) {
                        row.push(row_gvals[first_idx][expr_idx].clone());
                    } else {
                        row.push(Value::Null);
                    }
                }
                row.extend(gfunc_vals.iter().cloned());
                for state in states {
                    row.push(state.finalize()?);
                }
                if let Some(h) = &having {
                    let env = RowEnv {
                        col_names: &ext_names,
                        values: &row,
                        types: &ext_types,
                        params,
                        active_branch: &self.branch,
                        outer: &outer,
                    };
                    if self.eval_expr_full(h, &env, ctes)?.as_bool()? != Some(true) {
                        continue;
                    }
                }
                ext_rows.push(row);
            }
        }

        // Infer dynamic types for any non-column grouping exprs or aggregates without a static type.
        for &(expr_idx, slot) in &non_col_exprs {
            if self
                .with_types(col_bindings, col_types, ctes, |env| {
                    static_type(&expanded.all_exprs[expr_idx], env)
                })
                .is_none()
            {
                let i = grp_offset + slot;
                if let Some(v) = ext_rows.iter().map(|r| &r[i]).find(|v| !v.is_null()) {
                    ext_types[i] = v.data_type();
                }
            }
        }
        for (i, agg) in agg_exprs.iter().enumerate() {
            if self
                .with_types(col_bindings, col_types, ctes, |env| static_type(agg, env))
                .is_none()
            {
                let col_i = agg_offset + i;
                if let Some(v) = ext_rows.iter().map(|r| &r[col_i]).find(|v| !v.is_null()) {
                    ext_types[col_i] = v.data_type();
                }
            }
        }

        let items: Vec<SelectItem> = (sel.projection.iter())
            .map(|item| match item {
                SelectItem::Expr { expr, alias } => SelectItem::Expr {
                    expr: rewrite_expr(expr),
                    alias: (alias.clone()).or_else(|| Some(default_expr_name(expr))),
                },
                other => other.clone(),
            })
            .collect();
        self.project_items(&items, &ext_names, &ext_types, ext_rows, None, params, ctes)
    }

    /// Compute a select list, with its window functions. With a `limit`, only the first rows.
    #[allow(clippy::too_many_arguments)]
    fn project_items(
        &self,
        items: &[SelectItem],
        col_bindings: &[(Option<String>, String)],
        col_types: &[DataType],
        rows: Vec<Vec<Value>>,
        limit: Option<usize>,
        params: &[Value],
        ctes: &CteMap,
    ) -> SqlResult<(Vec<ColumnInfo>, Vec<Vec<Value>>)> {
        // Precompute each window function expression across all rows!
        let mut win_exprs: Vec<Expr> = Vec::new();
        for item in items {
            if let SelectItem::Expr { expr, .. } = item {
                collect_windows(expr, &mut win_exprs);
            }
        }
        if win_exprs.is_empty() {
            let rows = rows.into();
            return self.project_rows(items, col_bindings, col_types, rows, limit, params, ctes);
        }
        self.check_window_srf_placement(&win_exprs, col_bindings, col_types, ctes)?;

        let win_columns = (win_exprs.iter())
            .map(|w| self.eval_window(w, col_bindings, col_types, &rows, params, ctes))
            .collect::<SqlResult<Vec<_>>>()?;

        // Now project using `__win_<i>` placeholders
        let mut ext_names = col_bindings.to_vec();
        let mut ext_types = col_types.to_vec();
        for (i, wcol) in win_columns.iter().enumerate() {
            ext_names.push((None, placeholder("win", i)));
            let known = self.with_types(col_bindings, col_types, ctes, |env| {
                static_type(&win_exprs[i], env)
            });
            let sample = || wcol.sample_type();
            ext_types.push(known.or_else(sample).unwrap_or(DataType::Text));
        }
        let rewritten_proj: Vec<SelectItem> = (items.iter())
            .map(|it| match it {
                SelectItem::Expr { expr, alias } => SelectItem::Expr {
                    expr: rewrite_windows(expr, &win_exprs),
                    alias: alias.clone().or_else(|| Some(default_expr_name(expr))),
                },
                other => other.clone(),
            })
            .collect();
        let ext_rows = InputRows::with_windows(rows, win_columns);

        self.project_rows(
            &rewritten_proj,
            &ext_names,
            &ext_types,
            ext_rows,
            limit,
            params,
            ctes,
        )
    }

    #[allow(clippy::too_many_arguments)]
    fn project_rows(
        &self,
        projection: &[SelectItem],
        col_bindings: &[(Option<String>, String)],
        col_types: &[DataType],
        mut rows: InputRows,
        limit: Option<usize>,
        params: &[Value],
        ctes: &CteMap,
    ) -> SqlResult<(Vec<ColumnInfo>, Vec<Vec<Value>>)> {
        let star = star_columns(col_bindings);
        let out_cols = self.select_columns(projection, col_bindings, col_types, ctes);

        let mut calls = Vec::new();
        for item in projection {
            if let SelectItem::Expr { expr, .. } = item {
                self.collect_leaf_srfs(expr, col_bindings, col_types, ctes, &mut calls);
            }
        }
        if !calls.is_empty() {
            let from = (col_bindings, col_types, rows);
            return self.project_sets(projection, &calls, from, limit, params, ctes);
        }

        let outer = self.outer();
        let wanted = rows.len().min(limit.unwrap_or(usize::MAX));
        let mut proj_mem = MemoryReservation::new();
        let mut out_rows = Vec::with_capacity(wanted);
        let counts = has_subquery(projection)
            && projection.iter().all(|item| match item {
                SelectItem::Expr { expr, .. } => is_exists(expr) || !contains_subquery(expr),
                _ => true,
            });
        while out_rows.len() < wanted
            && let Some(r) = rows.next()
        {
            self.interrupt.tick()?;
            if counts {
                self.set_current_row(out_rows.len() as u64, wanted as u64);
            }
            let env = RowEnv {
                col_names: col_bindings,
                values: r,
                types: col_types,
                params,
                active_branch: &self.branch,
                outer: &outer,
            };
            let projected = self.project_row(projection, &star, &env, ctes)?;
            proj_mem.try_grow_row(&projected)?;
            out_rows.push(projected);
        }
        if counts {
            self.set_current_row(0, 0);
        }

        let out_cols = settle_types(out_cols, &mut out_rows);
        Ok((out_cols, out_rows))
    }

    /// `project_rows` for a select list with set-returning functions, the `calls`, such as
    /// `SELECT id, unnest(a), generate_series(1, 3)`.
    #[inline(never)]
    #[allow(clippy::type_complexity)]
    fn project_sets(
        &self,
        projection: &[SelectItem],
        calls: &[Expr],
        (names, types, mut rows): (&[(Option<String>, String)], &[DataType], InputRows),
        limit: Option<usize>,
        params: &[Value],
        ctes: &CteMap,
    ) -> SqlResult<(Vec<ColumnInfo>, Vec<Vec<Value>>)> {
        let srf_offset = names
            .iter()
            .filter(|(t, n)| t.is_none() && n.starts_with("\0srf"))
            .count();
        let mut ext_names = names.to_vec();
        let mut ext_types = types.to_vec();
        let mut unknown_slots = Vec::new();
        for (i, call) in calls.iter().enumerate() {
            let known = self.with_types(names, types, ctes, |env| static_type(call, env));
            if known.is_none() {
                unknown_slots.push(ext_names.len());
            }
            ext_names.push((None, placeholder("srf", srf_offset + i)));
            ext_types.push(known.unwrap_or(DataType::Text));
        }
        let mut items: Vec<SelectItem> = (projection.iter())
            .map(|item| match item {
                SelectItem::Expr { expr, alias } => SelectItem::Expr {
                    expr: rewrite_srfs_at(expr, calls, srf_offset),
                    alias: (alias.clone()).or_else(|| Some(default_expr_name(expr))),
                },
                other => other.clone(),
            })
            .collect();
        let has_more_srfs = items.iter().any(|item| {
            matches!(item, SelectItem::Expr { expr, .. }
                if self.expr_contains_srf(expr, &ext_names, &ext_types, ctes))
        });
        let outer = self.outer();
        if has_more_srfs {
            // Nested SRFs (e.g. `unnest(regexp_matches(...))`): expand this inner pass
            // completely into intermediate rows, then project the outer SRF pass.
            let mut ext_rows = Vec::new();
            let mut proj_mem = MemoryReservation::new();
            while let Some(r) = rows.next() {
                self.interrupt.tick()?;
                let env = RowEnv {
                    col_names: names,
                    values: r,
                    types,
                    params,
                    active_branch: &self.branch,
                    outer: &outer,
                };
                let mut lists = (calls.iter())
                    .map(|call| Ok(self.eval_srf(call, &env, types, None, ctes)?.into_iter()))
                    .collect::<SqlResult<Vec<_>>>()?;
                let max_len = lists.iter().map(ExactSizeIterator::len).max().unwrap_or(0);
                for _ in 0..max_len {
                    self.interrupt.check()?;
                    let mut row = Vec::with_capacity(names.len() + calls.len());
                    row.extend_from_slice(r);
                    row.extend(lists.iter_mut().map(|l| l.next().unwrap_or(Value::Null)));
                    proj_mem.try_grow_row(&row)?;
                    ext_rows.push(row);
                }
            }
            for col_idx in unknown_slots {
                if let Some(v) = ext_rows.iter().map(|r| &r[col_idx]).find(|v| !v.is_null()) {
                    ext_types[col_idx] = v.data_type();
                }
            }
            return self.project_rows(
                &items,
                &ext_names,
                &ext_types,
                InputRows::from(ext_rows),
                limit,
                params,
                ctes,
            );
        }
        for item in &mut items {
            if let SelectItem::Expr { expr, .. } = item {
                *expr = self
                    .resolve_expr(expr, &ext_names, &ext_types, ctes)?
                    .into_owned();
            }
        }
        let star = star_columns(&ext_names);
        let out_cols = self.select_columns(&items, &ext_names, &ext_types, ctes);
        let wanted = limit.unwrap_or(usize::MAX);
        let mut proj_mem = MemoryReservation::new();
        let mut out_rows = Vec::new();
        while out_rows.len() < wanted
            && let Some(r) = rows.next()
        {
            self.interrupt.tick()?;
            let env = RowEnv {
                col_names: names,
                values: r,
                types,
                params,
                active_branch: &self.branch,
                outer: &outer,
            };
            let limit = limit.map(|l| l - out_rows.len());
            let mut lists = (calls.iter())
                .map(|call| Ok(self.eval_srf(call, &env, types, limit, ctes)?.into_iter()))
                .collect::<SqlResult<Vec<_>>>()?;
            // One copy for all rows that come from this one, which may be large.
            let mut row = r.to_vec();
            for _ in 0..lists.iter().map(ExactSizeIterator::len).max().unwrap_or(0) {
                // Not `tick`: a row can be large, and there can be many of them.
                self.interrupt.check()?;
                if out_rows.len() >= wanted {
                    break;
                }
                row.truncate(names.len());
                row.extend(lists.iter_mut().map(|l| l.next().unwrap_or(Value::Null)));
                let env = RowEnv {
                    col_names: &ext_names,
                    values: &row,
                    types: &ext_types,
                    ..env
                };
                let projected = self.project_row(&items, &star, &env, ctes)?;
                proj_mem.try_grow_row(&projected)?;
                out_rows.push(projected);
            }
        }
        let out_cols = settle_types(out_cols, &mut out_rows);
        Ok((out_cols, out_rows))
    }

    /// Compute a select list for one row. `star` are the columns that `*` stands for.
    fn project_row(
        &self,
        projection: &[SelectItem],
        star: &[usize],
        env: &RowEnv<'_>,
        ctes: &CteMap,
    ) -> SqlResult<Vec<Value>> {
        let mut out = Vec::with_capacity(projection.len());
        for item in projection {
            match item {
                SelectItem::Wildcard => {
                    for &i in star {
                        out.push(env.values[i].loaded()?.clone());
                    }
                }
                SelectItem::QualifiedWildcard(q) => {
                    for (i, (v, (tbl, _))) in env.values.iter().zip(env.col_names).enumerate() {
                        if !crate::ctid::hidden(env.col_names, i)
                            && tbl.as_deref().is_some_and(|t| t.eq_ignore_ascii_case(q))
                        {
                            out.push(v.loaded()?.clone());
                        }
                    }
                }
                SelectItem::Expr { expr, .. } => {
                    out.push(self.eval_expr_full(expr, env, ctes)?);
                }
            }
        }
        Ok(out)
    }

    /// The values of a set-returning function for one row. No more than `limit` are needed.
    fn eval_srf(
        &self,
        call: &Expr,
        env: &RowEnv<'_>,
        types: &[DataType],
        limit: Option<usize>,
        ctes: &CteMap,
    ) -> SqlResult<Vec<Value>> {
        match call {
            Expr::Function { name, args, .. } if name.eq_ignore_ascii_case("generate_series") => {
                let args: Vec<&Expr> = args.iter().collect();
                Ok(self.generate_series(&args, env, types, limit, ctes)?.1)
            }
            Expr::Function { name, args, .. } if name.eq_ignore_ascii_case("unnest") => {
                match &args[..] {
                    [arg] => {
                        let known = self.with_types(env.col_names, env.types, ctes, |tenv| {
                            static_type(arg, tenv)
                        });
                        if known.is_none() {
                            if crate::typing::defaults_unknown_to_text(arg) {
                                return Err(crate::extensions::undefined_function(
                                    "unnest",
                                    &[Value::Text(String::new())],
                                ));
                            }
                            if matches!(arg, Expr::Literal(Value::Text(_) | Value::Null)) {
                                return Err(srf::unnest_ambiguous_unknown());
                            }
                        }
                        match self.eval_expr_full(arg, env, ctes)? {
                            Value::TsVector(tv) => srf::unnest_tsvector_records(&tv),
                            Value::Null => Ok(Vec::new()),
                            v @ Value::Array(_) => Ok(unnest(v)),
                            other => Err(crate::extensions::undefined_function("unnest", &[other])),
                        }
                    }
                    _ => Err(SqlError::Pg {
                        code: "42883",
                        message: "unnest() takes one argument here".into(),
                    }),
                }
            }
            Expr::Function { name, args, .. } if srf::is_builtin_srf(name) => {
                self.eval_builtin_srf(name, args, env, ctes)
            }
            Expr::Function {
                name,
                function_id,
                args,
                ..
            } if !is_builtin(name) => self.eval_user_srf(name, *function_id, args, env, ctes),
            _ => Ok(unnest(self.eval_expr_full(call, env, ctes)?)),
        }
    }

    // ---- EXPLAIN ----

    fn exec_explain(
        &mut self,
        analyze: bool,
        inner: &Statement,
        params: &[Value],
    ) -> SqlResult<QueryResult> {
        if let Statement::Execute { name, args } = inner {
            return self.exec_explain_execute(analyze, name, args);
        }
        let mut lines = match inner {
            Statement::Query(q) => {
                let empty_ctes = CteMap::new();
                let as_of_pinned = self.resolve_uniform_as_of(q, &empty_ctes, true)?;
                let (_as_of_guard, q) = match as_of_pinned.as_deref() {
                    Some(pinned) => (
                        Some(self.push_as_of_snap(Arc::clone(&pinned.snap))),
                        &pinned.query,
                    ),
                    None => (None, q),
                };
                let changed = self.with_in_place(q, params, &empty_ctes)?;
                let q = changed.as_ref().unwrap_or(q);
                let mut tables: HashMap<String, TableSchema> = HashMap::new();
                for t in self.with_view(|v| list_tables(v))? {
                    let t = if self.is_historical_read() {
                        (*self.with_head_rls(Arc::new(t))?).clone()
                    } else {
                        t
                    };
                    tables.insert(t.name.to_ascii_lowercase(), t);
                }
                let has_known = Cell::new(false);
                let tables = ExplainTables {
                    find: &|name| tables.get(&name.to_ascii_lowercase()).cloned(),
                    condition: &|table, name, condition| {
                        let names = column_bindings(table, name);
                        let types = column_types(table);
                        let rls_pred =
                            self.rls_using_predicate(table, name, rls::RlsCommand::Select)?;
                        let combined = match rls_pred {
                            Some(p) => {
                                let ctx = rls::RlsSplitCtx {
                                    session: self,
                                    names: &names,
                                    types: &types,
                                    outer: &[],
                                    params,
                                    ctes: None,
                                    allow_subquery_eval: false,
                                    in_subquery_budget: None,
                                };
                                let split = rls::split_where_for_rls(condition, &ctx)?;
                                if !rls::rls_needs_eval_row(&p) {
                                    rls::combine_rls_and_where(
                                        Some(p),
                                        split.leakproof_user.as_ref(),
                                    )
                                } else {
                                    split.leakproof_user
                                }
                            }
                            None => condition.cloned(),
                        };
                        let Some(condition) = combined else {
                            return Ok(None);
                        };
                        let condition = match self.dml_with_enum_order(
                            &condition,
                            table,
                            &[name],
                            (&[], &[]),
                            params,
                            &CteMap::new(),
                        ) {
                            Ok(c) => c,
                            Err(e) if e.is_needs_offload() => return Err(e),
                            Err(_) => Cow::Borrowed(&condition),
                        };
                        let resolved = match self.resolve_condition(
                            &condition,
                            "WHERE",
                            &names,
                            &types,
                            &CteMap::new(),
                        ) {
                            Ok(r) => Some(r),
                            Err(e) if e.is_needs_offload() => return Err(e),
                            Err(_) => None,
                        };
                        let condition = resolved.as_deref().unwrap_or(&condition);
                        let known = self.with_view(|view| {
                            let stats_lookup = self.stats_lookup();
                            let planning = Planning {
                                view,
                                env: &RowEnv::empty(params, &self.branch),
                                interrupt: &self.interrupt,
                                max_lookup_cost: u64::MAX,
                                known_rows: &[],
                                stats: Some(&stats_lookup),
                            };
                            let target = Target {
                                table,
                                alias: Some(name),
                                names: &names,
                                types: &types,
                            };
                            let ctes = CteMap::new();
                            self.with_known_values(&planning, target, condition, &ctes, false)
                        });
                        let known = match known {
                            Ok(k) => k,
                            Err(e) if e.is_needs_offload() => return Err(e),
                            Err(_) => None,
                        };
                        has_known.set(has_known.get() || known.is_some());
                        let condition = known.as_ref().unwrap_or(condition);
                        Ok(Some(
                            (self.condition_for_indexes((table, name), condition, params))
                                .into_owned(),
                        ))
                    },
                    order_by: &|table, name, order_by| {
                        let names = column_bindings(table, name);
                        let types = column_types(table);
                        Ok(self
                            .order_by_for_indexes(
                                (table, name),
                                (&names, &types),
                                order_by,
                                &CteMap::new(),
                            )?
                            .into_owned())
                    },
                    aggregate: &|sel| {
                        // Not if it would fail.
                        let agg = match self.plan_streaming_agg(
                            sel,
                            &[],
                            params,
                            &CteMap::new(),
                            false,
                        ) {
                            Ok(a) => a,
                            Err(e) if e.is_needs_offload() => return Err(e),
                            Err(_) => None,
                        };
                        Ok(agg.and_then(|(agg, _)| match (agg.ends, agg.source) {
                            (Some(ends), _) => Some(ends.describe()),
                            (_, Some(AggSource::IndexCount(ic))) => Some(ic.description),
                            (_, Some(AggSource::Scan(plan, _) | AggSource::Lookup(plan, _))) => {
                                Some(plan.describe())
                            }
                            (None, None) => None,
                        }))
                    },
                    first_of_join: &|sel, order_by, limit| match self
                        .explain_ordered_join(sel, params, order_by, limit)
                    {
                        Ok(desc) => Ok(desc),
                        Err(e) if e.is_needs_offload() => Err(e),
                        Err(_) => Ok(None),
                    },
                    merge: &|sel, order_by, limit| {
                        self.explain_merged(sel, params, order_by, limit)
                    },
                    inside: &|sel| {
                        let query = self.query_inside(sel, params)?;
                        query
                            .map(|q| self.explained_joins(&q, params).map(Cow::into_owned))
                            .transpose()
                    },
                    depth: Cell::new(0),
                };
                let env = RowEnv::empty(params, &self.branch);
                let stats_lookup = self.stats_lookup();
                self.with_view(|view| {
                    let planning = Planning {
                        view,
                        env: &env,
                        interrupt: &self.interrupt,
                        max_lookup_cost: u64::MAX,
                        known_rows: &[],
                        stats: Some(&stats_lookup),
                    };
                    let explained = self.explained_joins(q, params)?;
                    let mut lines = format_explain_query(&explained, &tables, &planning)?;
                    if has_known.get() {
                        lines.push("Subquery (runs first, for a key or a bound)".into());
                    }
                    Ok(lines)
                })?
            }
            other => vec![format!("Execute {:?}", std::mem::discriminant(other))],
        };
        if analyze {
            let t0 = Instant::now();
            let res = self.execute_inner(inner, params)?;
            let ms = t0.elapsed().as_secs_f64() * 1000.0;
            lines.push(format!(
                "Execution Time: {ms:.3} ms (rows={})",
                res.rows.len()
            ));
        }
        let cols = vec![ColumnInfo {
            name: "QUERY PLAN".into(),
            data_type: DataType::Text,
            own_oid: None,
        }];
        let rows = (lines.iter())
            .map(|l| vec![Value::Text(without_marks(l))])
            .collect();
        Ok(QueryResult::rows(cols, rows))
    }
}

// ============================================================================
// Internal Helpers: Index Maintenance, Constraints, Fast-Path Scans, Rewrites
// ============================================================================

/// True when `plan` can return at most one row from `table`.
fn plan_is_at_most_one_row(plan: &ScanPlan, table: &TableSchema) -> bool {
    match plan {
        ScanPlan::NoRows { .. } | ScanPlan::PkLookup { .. } => true,
        ScanPlan::KeyLookup(lookup) => {
            lookup.keys.len() <= 1
                && (lookup.whole_row_key
                    || lookup.index.as_ref().is_some_and(|(_, id)| {
                        table.indexes.iter().any(|idx| {
                            idx.id == *id
                                && idx.is_unique_key()
                                && idx.columns.len() == lookup.columns.len()
                        })
                    }))
        }
        _ => false,
    }
}

/// A part of a `WHERE`, compiled if that is possible.
type Condition<'a> = (Option<CompiledExpr>, &'a Expr);

/// The most rows of a `generate_series`, which are all in memory.
const MAX_SERIES: usize = 10_000_000;

/// Compiled or per-conjunct `WHERE` predicate for [`StreamingAgg`].
enum StreamingWhere {
    None,
    Compiled(CompiledExpr),
    Checks(Vec<stream::Check>),
    SetChecks(Vec<known_sets::ResolvedCheck>),
}

/// Aggregates of one table that are computed while its rows are read.
struct StreamingAgg<'a> {
    schema: Arc<TableSchema>,
    sel: Cow<'a, SelectStmt>,
    col_bindings: Vec<(Option<String>, String)>,
    col_types: Vec<DataType>,
    /// `None` if the general path should read them.
    source: Option<AggSource>,
    /// What to try first.
    ends: Option<ends::Ends>,
    agg_exprs: Vec<Expr>,
    where_c: StreamingWhere,
    group_c: Vec<stream::Check>,
    agg_args_c: Vec<Option<stream::Check>>,
    agg_filters_c: Vec<Option<stream::Check>>,
    /// Columns of each group's first row needed by the select list or HAVING.
    kept: Vec<usize>,
    /// The columns to read.
    mask: Vec<bool>,
    /// True for `SELECT DISTINCT ...` without aggregates or `GROUP BY`.
    is_plain_distinct: bool,
    /// True when the projection contains window functions evaluated over post-group rows.
    has_windows: bool,
}

enum AggSource {
    /// The rows with these keys, on several cores.
    Scan(ScanPlan, EncodedRange),
    /// The few rows that a plan finds for a `WHERE`.
    Lookup(ScanPlan, Expr),
    /// Exact key ranges of a safe index whose entries can be counted without reading rows.
    IndexCount(index_count::IndexCount),
}

/// One row found by its key costs about as much as this many in a scan that aggregates on all cores
/// without copying rows.
const STREAMED_ROWS_PER_LOOKUP: u64 = 64;

/// The same for rows of one value or range of an index, which are all over the table. Reading them
/// takes as long as a scan of about 170 times as many rows if all is in the cache, and 400 times if
/// nothing is. The estimates can be wrong by a factor of two.
const STREAMED_ROWS_PER_INDEX_ROW: u64 = 256;

#[allow(clippy::too_many_arguments)]
pub(crate) fn scan_table_candidates(
    view: &dyn KvView,
    schema: &TableSchema,
    alias: Option<&str>,
    where_clause: Option<&Expr>,
    order_by: &[OrderByExpr],
    limit_hint: Option<usize>,
    params: &[Value],
    branch: &str,
    interrupt: &Interrupt,
    was_full_scan: &mut bool,
) -> SqlResult<Vec<(Vec<u8>, Vec<Value>)>> {
    let planning = Planning {
        view,
        env: &RowEnv::empty(params, branch),
        interrupt,
        max_lookup_cost: u64::MAX,
        known_rows: &[],
        stats: None,
    };
    let plan = plan_table_scan(&planning, schema, alias, where_clause, order_by, limit_hint)?;
    run_table_scan(
        plan,
        view,
        schema,
        alias,
        where_clause,
        order_by,
        params,
        branch,
        interrupt,
        was_full_scan,
    )
}

/// The rows of index entries. Those in `odd` can be for the same rows, see
/// [`IndexSchema::may_repeat_rows`]. `may_repeat` tells if `hits` can too.
fn read_entries(
    view: &dyn KvView,
    rows: &RowDecoder,
    columns: usize,
    hits: Vec<(Vec<u8>, Vec<u8>)>,
    odd: Vec<(Vec<u8>, Vec<u8>)>,
    may_repeat: bool,
    interrupt: &Interrupt,
) -> SqlResult<Vec<(Vec<u8>, Vec<Value>)>> {
    // Rows that may have two entries. Only those are remembered.
    let mut left_over = HashSet::new();
    for (entry, _) in hits.iter().filter(|_| may_repeat) {
        interrupt.tick()?;
        let rk = index_entry_row_key(entry, columns)?;
        if may_be_left_over(entry, rk) {
            left_over.insert(rk.to_vec());
        }
    }
    for (entry, _) in &odd {
        left_over.insert(index_entry_row_key(entry, columns)?.to_vec());
    }
    let mut seen = HashSet::new();
    let mut keys = Vec::with_capacity(hits.len());
    for (entry, _) in hits.into_iter().chain(odd) {
        interrupt.tick()?;
        let rk = index_entry_row_key(&entry, columns)?.to_vec();
        if !left_over.contains(&rk) || seen.insert(rk.clone()) {
            keys.push(rk);
        }
    }
    read_rows(view, rows, keys, interrupt)
}

/// Read the rows that `plan` finds for this `WHERE`. Some of them may not match.
#[allow(clippy::too_many_arguments)]
fn run_table_scan(
    plan: ScanPlan,
    view: &dyn KvView,
    schema: &TableSchema,
    alias: Option<&str>,
    where_clause: Option<&Expr>,
    order_by: &[OrderByExpr],
    params: &[Value],
    branch: &str,
    interrupt: &Interrupt,
    was_full_scan: &mut bool,
) -> SqlResult<Vec<(Vec<u8>, Vec<Value>)>> {
    let env = RowEnv::empty(params, branch);
    let rows = RowDecoder::new(schema);

    match plan {
        ScanPlan::PkLookup { pk_expr, .. } => {
            let pk_col = &schema.columns[schema.primary_key[0]];
            let (val, true) = key_bound(eval_expr(&pk_expr, &env)?, &pk_col.data_type)? else {
                return Ok(Vec::new());
            };
            if val.has_other_keys() {
                *was_full_scan = true;
                return all_rows(view, schema, interrupt);
            }
            let rk = encode_row_key(schema.id, &[val]);
            let mut out = Vec::new();
            for (k, rv) in odd_keys(view, &rk, ROW_PREFIX_LEN)? {
                out.push((k, rows.decode(&rv)?));
            }
            if let Some(rv) = view.kv_get(&rk)? {
                out.push((rk, rows.decode(&rv)?));
            }
            Ok(out)
        }
        ScanPlan::IndexScan {
            index_id,
            key_expr,
            next_keys,
            ..
        } => {
            let idx = schema
                .indexes
                .iter()
                .find(|i| i.id == index_id)
                .expect("planned index exists");
            let data_type = idx.leading_type(schema).expect("planned index has a type");
            let (val, true) = key_bound(eval_expr(&key_expr, &env)?, data_type)? else {
                return Ok(Vec::new());
            };
            // Nothing equals NULL.
            if val.is_null() {
                return Ok(Vec::new());
            }
            if val.has_other_keys() {
                *was_full_scan = true;
                return all_rows(view, schema, interrupt);
            }
            let pref = index_scan_prefix(schema.id, index_id, val, &next_keys);
            let odd = odd_keys(view, &pref, INDEX_PREFIX_LEN)?;
            let hits = view.kv_scan_prefix(&pref)?;
            let may_repeat = idx.may_repeat_rows(schema, 1 + next_keys.len());
            read_entries(view, &rows, idx.key_len(), hits, odd, may_repeat, interrupt)
        }
        ScanPlan::IndexRangeScan {
            index,
            eq,
            low,
            high,
            in_table_order,
            limit_pushdown,
            ..
        } => {
            let index = index.as_ref();
            let (start_key, end_key) = index_range(schema, index, &eq, &low, &high, &env)?;
            let Some(prefix) = equal_prefix(schema, index, &eq, &env)? else {
                return Ok(Vec::new());
            };
            let mut odd = match first_tag(
                schema,
                (index, eq.len()),
                (&start_key, &end_key),
                prefix.len(),
            ) {
                Some((before, tag)) => odd_entries(view, before, tag)?,
                None => Vec::new(),
            };
            odd.extend(odd_keys(view, &prefix, key_start(index))?);
            // Some of what is read can be for the same row then.
            let limit = limit_pushdown.filter(|_| odd.is_empty());
            let mut hits = view.kv_range_limit(start_key.as_deref(), end_key.as_deref(), limit)?;
            if let Some((_, id, _)) = index {
                let idx = schema.indexes.iter().find(|i| i.id == *id);
                let idx = idx.expect("planned index exists");
                let may_repeat = idx.may_repeat_rows(
                    schema,
                    known_index_columns((&low, &high), schema, idx, eq.len()),
                );
                let columns = idx.key_len();
                if in_table_order {
                    // This also reads each page of the table once.
                    hits.sort_by_cached_key(|(entry, _)| {
                        index_entry_row_key(entry, columns)
                            .map_or_else(|_| Vec::new(), <[u8]>::to_vec)
                    });
                }
                let mut found =
                    read_entries(view, &rows, columns, hits, odd, may_repeat, interrupt)?;
                if in_table_order {
                    found.sort_by(|(a, _), (b, _)| a.cmp(b));
                }
                return Ok(found);
            }
            let was_read = |k: &Vec<u8>| {
                start_key.as_ref().is_none_or(|s| k >= s) && end_key.as_ref().is_none_or(|e| k < e)
            };
            let odd: BTreeMap<_, _> = odd.into_iter().filter(|(k, _)| !was_read(k)).collect();
            (hits.into_iter().chain(odd))
                .map(|(k, v)| {
                    interrupt.tick()?;
                    Ok((k, rows.decode(&v)?))
                })
                .collect()
        }
        ScanPlan::AnyOf(any) => match any_of::run(any, view, schema, &env, interrupt)? {
            Ok(rows) => Ok(rows),
            Err(other) => run_table_scan(
                other,
                view,
                schema,
                alias,
                where_clause,
                order_by,
                params,
                branch,
                interrupt,
                was_full_scan,
            ),
        },
        ScanPlan::KeyLookup(lookup) => {
            let mut keys = lookup.keys;
            let mut odd = OddKeys::default();
            let Some((_, index_id)) = lookup.index else {
                let mut out = Vec::new();
                let mut ahead = ReadAhead::default();
                let mut odd_rows = HashSet::new();
                for i in 0..keys.len() {
                    interrupt.tick()?;
                    ahead.before(view, keys[i..].iter().map(Vec::as_slice));
                    let key = std::mem::take(&mut keys[i]);
                    for (rk, rv) in odd.next_to(view, &key, ROW_PREFIX_LEN)? {
                        interrupt.tick()?;
                        if odd_rows.insert(rk.clone()) {
                            out.push((rk, rows.decode(&rv)?));
                        }
                    }
                    if !lookup.whole_row_key {
                        for (rk, rv) in view.kv_scan_prefix(&key)? {
                            interrupt.tick()?;
                            out.push((rk, rows.decode(&rv)?));
                        }
                    } else if let Some(rv) = view.kv_get(&key)? {
                        out.push((key, rows.decode(&rv)?));
                    }
                }
                return Ok(out);
            };
            let idx = schema.indexes.iter().find(|i| i.id == index_id);
            let width = idx.expect("planned index exists").key_len();
            // In the order of the table, like a scan.
            let mut row_keys = BTreeSet::new();
            for key in &keys {
                interrupt.tick()?;
                let odd = odd.next_to(view, key, INDEX_PREFIX_LEN)?;
                for (entry, _) in view.kv_scan_prefix(key)?.into_iter().chain(odd) {
                    row_keys.insert(index_entry_row_key(&entry, width)?.to_vec());
                }
            }
            read_rows(view, &rows, row_keys.into_iter().collect(), interrupt)
        }
        ScanPlan::GinJsonbScan {
            index_id,
            needle_expr,
            est,
            ranked_tokens,
            prefetched_keys,
            ..
        } => {
            if let Some(row_keys) = prefetched_keys {
                read_rows(view, &rows, row_keys, interrupt)
            } else if est.is_none() {
                let row_keys = if !ranked_tokens.is_empty() {
                    Some(gin_search_contains_small_tokens(
                        view,
                        schema.id,
                        index_id,
                        &ranked_tokens,
                        interrupt,
                    )?)
                } else {
                    let needle_val = eval_expr(&needle_expr, &env)?.cast_to(&DataType::Jsonb)?;
                    let Value::Jsonb(needle_json) = needle_val else {
                        return Ok(Vec::new());
                    };
                    gin_search_contains_small_with_interrupt(
                        view,
                        schema.id,
                        index_id,
                        &needle_json,
                        interrupt,
                    )?
                };
                if let Some(row_keys) = row_keys {
                    read_rows(view, &rows, row_keys, interrupt)
                } else {
                    *was_full_scan = true;
                    all_rows(view, schema, interrupt)
                }
            } else if !ranked_tokens.is_empty() {
                let row_keys = gin_search_contains_ranked_with_interrupt(
                    view,
                    schema.id,
                    index_id,
                    &ranked_tokens,
                    interrupt,
                )?;
                read_rows(view, &rows, row_keys, interrupt)
            } else {
                let needle_val = eval_expr(&needle_expr, &env)?.cast_to(&DataType::Jsonb)?;
                let Value::Jsonb(needle_json) = needle_val else {
                    return Ok(Vec::new());
                };
                if let Some(row_keys) = gin_search_contains_with_interrupt(
                    view,
                    schema.id,
                    index_id,
                    &needle_json,
                    interrupt,
                )? {
                    read_rows(view, &rows, row_keys, interrupt)
                } else {
                    *was_full_scan = true;
                    all_rows(view, schema, interrupt)
                }
            }
        }
        ScanPlan::GinTextScan {
            index_id,
            query_expr,
            term_estimates,
            prefetched_keys,
            ..
        } => {
            if let Some(row_keys) = prefetched_keys {
                read_rows(view, &rows, row_keys, interrupt)
            } else {
                let Value::TsQuery(query) =
                    eval_expr(&query_expr, &env)?.cast_to(&DataType::TsQuery)?
                else {
                    return Ok(Vec::new());
                };
                let ests = (!term_estimates.is_empty()).then_some(term_estimates.as_slice());
                match gin_search_tsquery_with_estimates_with_interrupt(
                    view, schema.id, index_id, &query, ests, interrupt,
                )? {
                    Some(row_keys) => read_rows(view, &rows, row_keys, interrupt),
                    None => {
                        *was_full_scan = true;
                        all_rows(view, schema, interrupt)
                    }
                }
            }
        }
        ScanPlan::GinTrigramScan {
            index_id,
            position,
            op,
            query_expr,
            ..
        } => {
            let query = match eval_expr(&query_expr, &env)? {
                // Nothing is like NULL.
                Value::Null => return Ok(Vec::new()),
                Value::Text(query) => trgm::index_search(op, &query),
                _ => None,
            };
            let Some(query) = query else {
                *was_full_scan = true;
                return all_rows(view, schema, interrupt);
            };
            let row_keys = gin_search_trigrams(view, schema.id, index_id, position, &query)?;
            read_rows(view, &rows, row_keys, interrupt)
        }
        ScanPlan::HnswVectorScan {
            index_id,
            query_expr,
            metric,
            k,
            ..
        } => {
            // No row is near NULL, so then they all come in any order.
            let query = eval_expr(&query_expr, &env)?.cast_to(&DataType::Vector(0))?;
            if let Value::Vector(query) = query {
                let nearest = NearestRows {
                    view,
                    schema,
                    alias,
                    filter: where_clause,
                    params,
                    branch,
                    k,
                    has_tie_breaker: order_by.len() > 1,
                    interrupt,
                };
                if let Some(rows) = nearest.find(index_id, &query, metric)? {
                    return Ok(rows);
                }
            }
            // Compare every row that the conditions allow, which another index may help to find.
            scan_table_candidates(
                view,
                schema,
                alias,
                where_clause,
                &[],
                None,
                params,
                branch,
                interrupt,
                was_full_scan,
            )
        }
        ScanPlan::Bm25FtsScan {
            index_id,
            query_expr,
            k,
            ..
        } => {
            if where_clause.is_some() {
                *was_full_scan = true;
                return all_rows(view, schema, interrupt);
            }
            let q = eval_expr(&query_expr, &env)?.to_pg_text();
            let hits = fts_bm25_search(view, schema.id, index_id, &q, k, interrupt)?;
            if hits.len() < k {
                // Fall back to exact scan when fewer than `k` rows match the inverted index
                // so `ORDER BY bm25_score(...) DESC LIMIT k` still returns zero-score rows.
                *was_full_scan = true;
                return all_rows(view, schema, interrupt);
            }
            let row_keys = hits.into_iter().map(|(rk, _)| rk).collect();
            read_rows(view, &rows, row_keys, interrupt)
        }
        ScanPlan::NoRows { .. } => Ok(Vec::new()),
        ScanPlan::SeqScan { limit_pushdown, .. } => {
            *was_full_scan = true;
            let pref = row_prefix(schema.id);
            let raw =
                view.kv_range_limit(Some(&pref), next_prefix(&pref).as_deref(), limit_pushdown)?;
            let mut scan_mem = MemoryReservation::new();
            let mut out = Vec::with_capacity(raw.len());
            for (rk, rv) in raw {
                interrupt.tick()?;
                let row = rows.decode(&rv)?;
                scan_mem.try_grow_with(|| rk.len() + estimate_row_bytes(&row))?;
                out.push((rk, row));
            }
            Ok(out)
        }
    }
}

fn all_rows(
    view: &dyn KvView,
    schema: &TableSchema,
    interrupt: &Interrupt,
) -> SqlResult<KeyedRows> {
    let rows = RowDecoder::new(schema);
    let mut scan_mem = MemoryReservation::new();
    view.kv_scan_prefix(&row_prefix(schema.id))?
        .into_iter()
        .map(|(rk, rv)| {
            interrupt.tick()?;
            let row = rows.decode(&rv)?;
            scan_mem.try_grow_with(|| rk.len() + estimate_row_bytes(&row))?;
            Ok((rk, row))
        })
        .collect()
}

/// Are all columns in `e` among `names`?
fn has_names(e: &Expr, names: &[(Option<String>, String)]) -> bool {
    match e {
        Expr::Identifier(_) | Expr::CompoundIdent(_) => select::column_of(e, names).is_some(),
        _ => {
            let mut all = true;
            for_each_child(e, &mut |e| all = all && has_names(e, names));
            all
        }
    }
}

/// The rows of a table with their keys. Only some thousands are in memory at a time.
fn rows_in_parts<'a>(
    view: &'a dyn KvView,
    schema: &'a TableSchema,
    interrupt: &'a Interrupt,
) -> impl Iterator<Item = SqlResult<(Vec<u8>, Vec<Value>)>> + 'a {
    const ROWS: usize = 4096;
    let rows = RowDecoder::new(schema);
    let prefix = row_prefix(schema.id);
    let end = next_prefix(&prefix);
    let mut start = Some(prefix);
    let mut part = Vec::<(Vec<u8>, Vec<u8>)>::new().into_iter();
    std::iter::from_fn(move || {
        loop {
            if let Some((rk, rv)) = part.next() {
                let row = interrupt.tick().and_then(|()| rows.decode(&rv));
                return Some(row.map(|row| (rk, row)));
            }
            let from = start.take()?;
            let next = match view.kv_range_limit(Some(&from), end.as_deref(), Some(ROWS)) {
                Ok(next) => next,
                Err(e) => return Some(Err(e)),
            };
            if let (ROWS, Some((last, _))) = (next.len(), next.last()) {
                start = Some([&last[..], &[0]].concat());
            }
            part = next.into_iter();
        }
    })
}

/// Rows with their keys.
type KeyedRows = Vec<(Vec<u8>, Vec<Value>)>;

/// A search for the rows that `ORDER BY column <-> query LIMIT k` returns.
struct NearestRows<'a> {
    view: &'a dyn KvView,
    schema: &'a TableSchema,
    alias: Option<&'a str>,
    filter: Option<&'a Expr>,
    params: &'a [Value],
    branch: &'a str,
    k: usize,
    /// Whether another sort key decides between rows at the same distance.
    has_tie_breaker: bool,
    interrupt: &'a Interrupt,
}

impl NearestRows<'_> {
    /// Looks further and further around `query` until `k` rows pass the filter. `None` means
    /// that comparing all rows is needed, or cheaper.
    fn find(
        &self,
        index_id: u32,
        query: &[f32],
        metric: VectorMetric,
    ) -> SqlResult<Option<KeyedRows>> {
        /// Following the graph costs more per vector than a scan, so stop at this share of all.
        const MAX_SHARE: usize = 4;

        if (self.filter).is_some_and(|f| contains_subquery(f) || contains_volatile(f)) {
            return Ok(None);
        }
        // One more row shows whether the last place is contested.
        let wanted = self.k.saturating_add(usize::from(self.has_tie_breaker));
        let names = column_bindings(self.schema, self.alias.unwrap_or(&self.schema.name));
        let mut search = HnswSearch::new(
            self.view,
            self.schema.id,
            index_id,
            query,
            metric,
            self.interrupt,
        )?;
        // Rows that were looked at, `None` for those that do not pass.
        let mut checked: HashMap<Vec<u8>, Option<Vec<Value>>> = HashMap::new();
        let mut width = hnsw_search_width(wanted);
        loop {
            self.interrupt.check()?;
            let mut pool = search.nearest(width)?;
            let is_complete = pool.len() >= search.len();
            if self.filter.is_some() && !is_complete {
                // The search is less thorough towards the edge of the pool.
                pool.truncate(pool.len().div_ceil(2));
            }
            let mut found: Vec<(Vec<u8>, f64)> = Vec::new();
            for (key, distance) in pool {
                self.interrupt.tick()?;
                if found.len() == wanted {
                    break;
                }
                if !checked.contains_key(&key) {
                    let raw = self.view.kv_get(&key)?;
                    let row = raw.map(|raw| self.schema.decode_row(&raw)).transpose()?;
                    let passes = match &row {
                        // Let the full scan raise errors, as it may not get to this row.
                        Some(row) => match self.passes(&names, row) {
                            Ok(passes) => passes,
                            Err(e) if e.is_needs_offload() => return Err(e),
                            Err(_) => return Ok(None),
                        },
                        None => false,
                    };
                    checked.insert(key.clone(), row.filter(|_| passes));
                }
                if checked[&key].is_some() {
                    found.push((key, distance));
                }
            }
            if found.len() == wanted {
                if self.has_tie_breaker && found[self.k - 1].1 == found[self.k].1 {
                    return Ok(None);
                }
                found.truncate(self.k);
                return Ok(Some(
                    found
                        .into_iter()
                        .filter_map(|(key, _)| {
                            let row = checked.remove(&key)??;
                            Some((key, row))
                        })
                        .collect(),
                ));
            }
            // Expect as many matches further out as so far, and look at half as much again.
            let needed = width.saturating_mul(wanted) / found.len().max(1);
            width = (needed.saturating_add(needed / 2)).max(width.saturating_mul(2));
            // Rows without a vector are not in the index, but come last in the result.
            if is_complete || width > search.len() / MAX_SHARE {
                return Ok(None);
            }
        }
    }

    fn passes(&self, names: &[(Option<String>, String)], row: &[Value]) -> SqlResult<bool> {
        let Some(filter) = self.filter else {
            return Ok(true);
        };
        let env = RowEnv {
            col_names: names,
            values: row,
            params: self.params,
            active_branch: self.branch,
            outer: &[],
            types: &[],
        };
        Ok(eval_expr(filter, &env)?.as_bool()? == Some(true))
    }
}

/// Where the values start in the keys of an index, or of the rows.
fn key_start(index: Option<&(String, u32, usize)>) -> usize {
    match index {
        None => ROW_PREFIX_LEN,
        Some(_) => INDEX_PREFIX_LEN,
    }
}

/// What the keys of an `IndexRangeScan` start with. `None` if nothing equals the values in `eq`.
fn equal_prefix(
    schema: &TableSchema,
    index: Option<&(String, u32, usize)>,
    eq: &[(String, KeyValue)],
    env: &RowEnv<'_>,
) -> SqlResult<Option<Vec<u8>>> {
    let mut prefix = match index {
        None => row_prefix(schema.id),
        Some((_, index_id, _)) => index_prefix(schema.id, *index_id),
    };
    let idx = index.and_then(|(_, id, _)| schema.indexes.iter().find(|i| i.id == *id));
    for (pos, (name, value)) in eq.iter().enumerate() {
        let data_type = match idx {
            Some(idx) => idx
                .key_type(schema, pos)
                .ok_or_else(|| SqlError::internal("a planned index key is missing"))?,
            None => {
                let column = (schema.col_index(name))
                    .ok_or_else(|| SqlError::internal("a planned column is missing"))?;
                &schema.columns[column].data_type
            }
        };
        let value = match value {
            KeyValue::Null => Value::Null,
            KeyValue::Equal(value) => match key_bound(eval_expr(value, env)?, data_type)? {
                (Value::Null, _) | (_, false) => return Ok(None),
                (value, true) => value,
            },
        };
        encode_sort_key(&[value], &mut prefix);
    }
    Ok(Some(prefix))
}

/// The entries an `IndexRangeScan` reads.
pub(crate) fn index_range(
    schema: &TableSchema,
    index: Option<&(String, u32, usize)>,
    eq: &[(String, KeyValue)],
    low: &BoundExpr,
    high: &BoundExpr,
    env: &RowEnv<'_>,
) -> SqlResult<EncodedRange> {
    let nothing = |prefix: Vec<u8>| Ok((Some(prefix.clone()), Some(prefix)));
    if low.has_empty() || high.has_empty() {
        return nothing(row_prefix(schema.id));
    }
    let Some(prefix) = equal_prefix(schema, index, eq, env)? else {
        return nothing(row_prefix(schema.id));
    };
    let dt = bounded_type(schema, index, eq.len())
        .ok_or_else(|| SqlError::internal("a planned range key is missing"))?;
    let mut start = prefix.clone();
    if let (BoundExpr::Unbounded, BoundExpr::Unbounded) = (low, high) {
        let end = next_prefix(&start);
        return Ok((Some(start), end));
    }
    // NULLs come last. No bound allows them.
    let mut end = [&prefix[..], &[0xFF]].concat();
    let low_parts = low.parts().into_iter().map(|bound| (bound, true));
    let high_parts = high.parts().into_iter().map(|bound| (bound, false));
    let (mut is_known, mut error) = (false, None);
    for ((e, inclusive), is_low) in low_parts.chain(high_parts) {
        let value = eval_expr(e, env);
        let value = value.map(|v| match v {
            // What rounds to this float lies between the two next to it.
            Value::Float64(f) if inclusive && is_rounded(&v, dt) => {
                Value::Float64(if is_low { f.next_down() } else { f.next_up() })
            }
            v => v,
        });
        let (v, exact) = match value.and_then(|v| key_bound(v, dt)) {
            Ok(v) => v,
            // The `WHERE` clause is checked again later, so the other bounds will do.
            Err(e) => {
                error = error.or(Some(e));
                continue;
            }
        };
        is_known = true;
        if v.is_null() {
            return nothing(prefix);
        }
        let mut key = prefix.clone();
        encode_sort_key(&[v], &mut key);
        // `x < 1.5` must include 1. For the same reason, a bound that is slightly too wide is fine.
        if is_low != (inclusive || !exact) {
            key = next_prefix(&key).ok_or_else(|| SqlError::internal("corrupt lookup key"))?;
        }
        if is_low {
            start = start.max(key);
        } else {
            end = end.min(key);
        }
    }
    for text_prefix in high.prefix_ends() {
        is_known = true;
        let mut key = prefix.clone();
        crate::types::encode_text_sort_prefix(text_prefix, &mut key);
        key = next_prefix(&key).ok_or_else(|| SqlError::internal("corrupt lookup key"))?;
        end = end.min(key);
    }
    match error {
        Some(e) if !is_known => Err(e),
        _ if start >= end => Ok((Some(end.clone()), Some(end))),
        _ => Ok((Some(start), Some(end))),
    }
}

/// The type of the key slot that the bounds of an `IndexRangeScan` are for, after `equal` others.
fn bounded_type<'a>(
    schema: &'a TableSchema,
    index: Option<&(String, u32, usize)>,
    equal: usize,
) -> Option<&'a DataType> {
    match index {
        None => schema
            .primary_key
            .get(equal)
            .and_then(|&c| schema.columns.get(c))
            .map(|c| &c.data_type),
        Some((_, id, _)) => schema
            .indexes
            .iter()
            .find(|i| i.id == *id)
            .and_then(|i| i.key_type(schema, equal)),
    }
}

/// What comes before the first value in the keys of a range, which are `prefix` bytes, and the tag of
/// that value.
fn first_tag<'a>(
    schema: &TableSchema,
    (index, equal): (Option<&(String, u32, usize)>, usize),
    (start, end): (&'a Option<Vec<u8>>, &'a Option<Vec<u8>>),
    prefix: usize,
) -> Option<(&'a [u8], u8)> {
    // At least one of the two is the key of a value, or ends before NULL, so it has a tag.
    let key = [start, end].into_iter().flatten().max_by_key(|k| k.len())?;
    let tag = match *key.get(prefix)? {
        crate::old_keys::NULL => {
            let dt = bounded_type(schema, index, equal)?;
            ordered::tag_with_odd_keys(dt)?
        }
        tag => tag,
    };
    Some((&key[..prefix], tag))
}

/// The index, and the values of its first columns.
type KeyColumns<'a> = (Option<&'a (String, u32, usize)>, &'a [(String, KeyValue)]);

/// Can rows of a range have keys of older versions, which are elsewhere?
fn has_odd_entries(
    view: &dyn KvView,
    schema: &TableSchema,
    (index, eq): KeyColumns<'_>,
    (start, end): &EncodedRange,
    env: &RowEnv<'_>,
) -> SqlResult<bool> {
    let Some(prefix) = equal_prefix(schema, index, eq, env)? else {
        return Ok(false);
    };
    if let Some((before, tag)) = first_tag(schema, (index, eq.len()), (start, end), prefix.len())
        && has_odd_keys(view, before, tag)?
    {
        return Ok(true);
    }
    OddKeys::default().has_other_type(view, &prefix, key_start(index)..prefix.len())
}

/// Convert a comparison operand to the type of an indexed column. The flag is `false` if the
/// column cannot hold the exact value (e.g. `int_col < 1.5`); the result is then rounded down.
pub(crate) fn key_bound(v: Value, dt: &DataType) -> SqlResult<(Value, bool)> {
    match (v, dt) {
        // NaN is greater than all numbers.
        (
            Value::Float64(f),
            DataType::Int2 | DataType::Int4 | DataType::Oid | DataType::Xid | DataType::Int8,
        ) if f.is_nan() => Ok((Value::Int64(i64::MAX), false)),
        (
            Value::Float64(f),
            DataType::Int2 | DataType::Int4 | DataType::Oid | DataType::Xid | DataType::Int8,
        ) => {
            let down = f.floor();
            let i = down as i64;
            Ok((Value::Int64(i), down == f && i as f64 == f))
        }
        (
            Value::Numeric(n),
            DataType::Int2 | DataType::Int4 | DataType::Oid | DataType::Xid | DataType::Int8,
        ) => {
            let down = n.floor()?;
            Ok(match down.to_i64() {
                Ok(i) => (Value::Int64(i), down == n),
                Err(_) if n < PgNumeric::zero() => (Value::Int64(i64::MIN), false),
                Err(_) => (Value::Int64(i64::MAX), false),
            })
        }
        // Keys have all digits, and so does what `cmp_sql` compares. The first release did not
        // round what it stored.
        (v, DataType::Float4) => Ok((v.as_f64()?.map_or(Value::Null, Value::Float64), true)),
        // Out-of-range integers simply match nothing.
        (v, DataType::Int2 | DataType::Int4 | DataType::Oid | DataType::Xid) => {
            Ok((v.cast_to(&DataType::Int8)?, true))
        }
        (Value::Timestamp(us), DataType::Date) => {
            let (midnight, exact) = time_zone::local_floor(us, MICROS_PER_DAY)?;
            Ok((Value::LocalTimestamp(midnight).cast_to(dt)?, exact))
        }
        (Value::Timestamp(us), DataType::Timestamp) => {
            let (local, exact) = time_zone::local_floor(us, 1)?;
            Ok((Value::LocalTimestamp(local), exact))
        }
        (Value::LocalTimestamp(us), DataType::Date) => {
            let exact = us.rem_euclid(MICROS_PER_DAY) == 0
                || crate::format::infinity_of_micros(us).is_some();
            Ok((Value::LocalTimestamp(us).cast_to(dt)?, exact))
        }
        (Value::Timetz(t), DataType::Time) => {
            let today = time_zone::offset_today();
            let offset = i64::from(t.offset);
            Ok(match offset == today {
                true => (Value::Time(t.micros), true),
                // At the same moment, those further east come first.
                false => {
                    let local = t.utc_micros() + today * 1_000_000;
                    (Value::Time(local - i64::from(offset > today)), false)
                }
            })
        }
        // Keep exact host bits when comparing an `inet` against a `cidr` column so index lookups
        // follow PostgreSQL's `network_cmp_internal` total order.
        (Value::Inet(net), DataType::Inet | DataType::Cidr) => Ok((Value::Inet(net), true)),
        // Arrays and composites may contain `cidr` elements where coercing an `inet` with host
        // bits would truncate it; mark such bounds inexact so fast PK lookups do not false-match.
        (v, dt @ (DataType::Array(_) | DataType::Composite(_))) => {
            let converted = v.cast_to(&dt.without_spatial_modifiers())?;
            let exact = v == converted;
            Ok((converted, exact))
        }
        // A value that the modifiers of the column forbid just matches nothing.
        (v, dt) => Ok((v.into_type(&dt.without_spatial_modifiers())?, true)),
    }
}

/// Positions of the columns that `INSERT` or `COPY` names.
fn insert_columns(schema: &TableSchema, names: &[String]) -> SqlResult<Vec<usize>> {
    let columns = column_positions(&schema.columns, names, |name| {
        SqlError::undefined_column_of(&schema.name, name)
    })?;
    let mut seen = HashSet::new();
    match columns.iter().find(|c| !seen.insert(**c)) {
        Some(&c) => Err(SqlError::duplicate_column(&schema.columns[c].name)),
        None => Ok(columns),
    }
}

/// Check `NOT NULL` and `CHECK`. Foreign keys are checked at the end of the statement.
fn validate_row(
    session: &Session,
    schema: &TableSchema,
    row: &[Value],
    params: &[Value],
) -> SqlResult<()> {
    for (i, col) in schema.columns.iter().enumerate() {
        if !col.nullable && row[i].is_null() {
            return Err(SqlError::not_null_violation(schema, &col.name, row));
        }
    }
    match failed_check(session, schema, &schema.check_constraints, row, params)? {
        None => Ok(()),
        Some(first) => {
            // PostgreSQL checks them in the order of their names.
            let mut name = schema.check_constraint_name(first);
            for (i, check) in schema.check_constraints.iter().enumerate().skip(first + 1) {
                let other = schema.check_constraint_name(i);
                let check = std::slice::from_ref(check);
                if other < name && failed_check(session, schema, check, row, params)?.is_some() {
                    name = other;
                }
            }
            Err(SqlError::check_violation(schema, &name, row))
        }
    }
}

/// Position of the first of `checks` that `row` violates.
fn failed_check(
    session: &Session,
    schema: &TableSchema,
    checks: &[Expr],
    row: &[Value],
    params: &[Value],
) -> SqlResult<Option<usize>> {
    if checks.is_empty() {
        return Ok(None);
    }
    let names = column_bindings(schema, &schema.name);
    let types = column_types(schema);
    let env = RowEnv {
        col_names: &names,
        values: row,
        types: &types,
        params,
        active_branch: &session.branch,
        outer: &[],
    };
    for (i, chk) in checks.iter().enumerate() {
        if session.eval_table_expr(chk, &env)?.as_bool()? == Some(false) {
            return Ok(Some(i));
        }
    }
    Ok(None)
}

/// Could rows of other tables reference a value that differs between `old` and `new`?
fn unique_key_changed(schema: &TableSchema, old: &[Value], new: &[Value]) -> bool {
    (schema.primary_key.iter())
        .chain(
            schema
                .indexes
                .iter()
                .filter(|i| i.is_unique_key())
                .flat_map(|i| &i.columns),
        )
        .any(|&c| old[c] != new[c])
}

fn same_columns(a: &[usize], b: &[usize]) -> bool {
    a.len() == b.len() && a.iter().all(|c| b.contains(c))
}

/// The unique keys that `ON CONFLICT (...)` or `ON CONFLICT ON CONSTRAINT ...` means.
struct Arbiter {
    primary_key: bool,
    /// Ids of unique indexes.
    indexes: Vec<u32>,
}

impl Arbiter {
    /// `None` means any unique key. The name next to the schema is what the statement calls the table.
    fn find(
        session: &Session,
        (schema, table): (&TableSchema, &str),
        oc: &OnConflict,
        params: &[Value],
    ) -> SqlResult<Option<Self>> {
        let unique =
            || (schema.indexes.iter()).filter(|i| i.unique && i.method == IndexMethod::BTree);
        if let Some(name) = &oc.constraint_name {
            let pk_matches = !schema.primary_key.is_empty()
                && name.eq_ignore_ascii_case(&schema.primary_key_constraint_name());
            let idx_matches: Vec<&IndexSchema> = unique()
                .filter(|i| i.name.eq_ignore_ascii_case(name))
                .collect();
            if !pk_matches && idx_matches.is_empty() {
                return Err(SqlError::Pg {
                    code: "42704",
                    message: format!(
                        "constraint \"{name}\" for table \"{}\" does not exist",
                        schema.name
                    ),
                });
            }
            check_arbiters(schema, idx_matches.iter().copied())?;
            let found = Self {
                primary_key: pk_matches,
                indexes: idx_matches.into_iter().map(|i| i.id).collect(),
            };
            return Ok(Some(found));
        }
        if oc.target_columns.is_empty() {
            check_arbiters(schema, unique())?;
            return Ok(None);
        }
        let mut cols = column_positions(
            &schema.columns,
            &oc.target_columns,
            SqlError::undefined_column,
        )?;
        cols.sort_unstable();
        cols.dedup();
        let target_where = oc
            .target_where
            .as_ref()
            .map(|pred| {
                if has_real_subquery(pred) {
                    return Err(SqlError::feature_not_supported(
                        "cannot use subquery in index predicate",
                    ));
                }
                let relation = (column_bindings(schema, table), column_types(schema));
                session.check_names(pred, &relation)?;
                let mut pred = pred.clone();
                session.qualify_query_types(&mut pred, true)?;
                let none = (&[][..], &[][..]);
                let pred = session.dml_with_enum_order(
                    &pred,
                    schema,
                    &[table],
                    none,
                    params,
                    &CteMap::new(),
                )?;
                let pred = session.resolve_condition(
                    &pred,
                    "WHERE",
                    &relation.0,
                    &relation.1,
                    &CteMap::new(),
                )?;
                let mut pred = pred.into_owned();
                session.qualify_query_types(&mut pred, false)?;
                session.qualify_functions((schema, table), &mut pred)?;
                Ok::<_, SqlError>(pred)
            })
            .transpose()?;
        // A partial index can cover more rows than the conflict target.
        let env = RowEnv::empty(params, &session.branch);
        let covers = |i: &IndexSchema| match (&i.where_clause, &target_where) {
            (None, _) => true,
            (Some(condition), Some(filter)) => {
                crate::partial_index::implies(filter, condition, schema, Some(table), &env)
            }
            (Some(_), None) => false,
        };
        let matching: Vec<&IndexSchema> = unique()
            .filter(|i| !i.is_expression_index() && same_columns(&cols, &i.columns) && covers(i))
            .collect();
        check_arbiters(schema, matching.iter().copied())?;
        let found = Self {
            primary_key: schema.has_pk_row_key() && same_columns(&cols, &schema.primary_key),
            indexes: matching.into_iter().map(|i| i.id).collect(),
        };
        if !found.primary_key && found.indexes.is_empty() {
            return Err(SqlError::Pg {
                code: "42P10",
                message: "there is no unique or exclusion constraint matching the ON CONFLICT specification"
                    .into(),
            });
        }
        Ok(Some(found))
    }
}

/// `ON CONFLICT` has to know at once whether there is a conflict.
fn check_arbiters<'a>(
    table: &TableSchema,
    mut indexes: impl Iterator<Item = &'a IndexSchema>,
) -> SqlResult<()> {
    let Some(index) = indexes.find(|i| i.deferrable) else {
        return Ok(());
    };
    let e = SqlError::Pg {
        code: "55000",
        message: "ON CONFLICT does not support deferrable unique constraints/exclusion \
                  constraints as arbiters"
            .into(),
    };
    Err(e.on_constraint(table, &index.name))
}

fn check_width(columns: usize, values: usize) -> SqlResult<()> {
    if columns == values {
        return Ok(());
    }
    Err(SqlError::syntax(match columns < values {
        true => "INSERT has more expressions than target columns",
        false => "INSERT has more target columns than expressions",
    }))
}

fn has_subquery(items: &[SelectItem]) -> bool {
    (items.iter()).any(|i| matches!(i, SelectItem::Expr { expr, .. } if contains_subquery(expr)))
}

fn affected_rows(tag: &str, n: u64) -> QueryResult {
    let mut qr = QueryResult::empty(format!("{tag} {n}"));
    qr.rows_affected = n;
    qr
}

/// Rows a statement writes to: the row key, and the values of the columns in `names`.
struct Targets {
    names: Vec<(Option<String>, String)>,
    types: Vec<DataType>,
    rows: Vec<(Vec<u8>, Vec<Value>)>,
}

/// Fails if `RETURNING` has a column name that several tables share.
fn check_returning(items: &[SelectItem], names: &select::Bindings) -> SqlResult<()> {
    items.iter().try_for_each(|item| match item {
        SelectItem::Expr { expr, .. } => select::check_unambiguous(expr, names),
        _ => Ok(()),
    })
}

fn column_types(schema: &TableSchema) -> Vec<DataType> {
    schema.columns.iter().map(|c| c.data_type.clone()).collect()
}

fn column_bindings(schema: &TableSchema, qualifier: &str) -> Vec<(Option<String>, String)> {
    (schema.columns.iter())
        .map(|c| (Some(qualifier.to_string()), c.name.clone()))
        .collect()
}

/// Row key by primary key, or `None` for tables without one (or with a deferrable PK).
fn primary_key_of(schema: &TableSchema, row: &[Value]) -> Option<Vec<u8>> {
    if !schema.has_pk_row_key() {
        return None;
    }
    let pk: Vec<Value> = schema.primary_key.iter().map(|&i| row[i].clone()).collect();
    Some(encode_row_key(schema.id, &pk))
}

/// Do rows made with the catalog entry `seen` not fit the entry `now`?
fn is_outdated(key: &[u8], seen: Option<&[u8]>, now: Option<&[u8]>) -> bool {
    if seen == now {
        return false;
    }
    if strip_db_namespace(key).starts_with(PREFIX_CAT_ENUM)
        && let (Some(seen), Some(now)) = (seen, now)
        && let (Ok(seen), Ok(now)) = (from_json::<EnumSchema>(seen), from_json::<EnumSchema>(now))
    {
        // New labels do not matter.
        return seen.renames != now.renames
            || !seen.variants.iter().all(|v| now.variants.contains(v));
    }
    true
}

/// The error of a statement that had to stop during its commit.
type StopReason = std::sync::Mutex<Option<SqlError>>;

/// The `ctid` system column. It identifies a row only in tables without a primary key.
fn ctid(row_key: &[u8], has_rowid: bool, position: usize) -> Value {
    #[cfg(test)]
    crate::ctid::VALUES_MADE.set(crate::ctid::VALUES_MADE.get() + 1);
    let rowid = (row_key.last_chunk::<8>())
        .filter(|_| has_rowid)
        .map_or(position as u64 + 1, |b| {
            u64::from_be_bytes(*b) ^ (1u64 << 63)
        });
    Value::Text(format!("(0,{rowid})"))
}

fn rowid_of_ctid(ctid: &Value) -> Option<u64> {
    let Value::Text(s) = ctid else { return None };
    s.strip_prefix("(0,")?.strip_suffix(')')?.parse().ok()
}

fn set_expr_references_table(se: &SetExpr, target: &str) -> bool {
    match se {
        SetExpr::Select(sel) => {
            sel.from
                .iter()
                .any(|tf| table_factor_references(tf, target))
                || sel
                    .joins
                    .iter()
                    .any(|j| table_factor_references(&j.right, target))
        }
        SetExpr::Union { left, right, .. }
        | SetExpr::Intersect { left, right, .. }
        | SetExpr::Except { left, right, .. } => {
            set_expr_references_table(left, target) || set_expr_references_table(right, target)
        }
        SetExpr::Query(q) => set_expr_references_table(&q.body, target),
        SetExpr::Values(_) => false,
    }
}

fn table_factor_references(tf: &TableFactor, target: &str) -> bool {
    match tf {
        TableFactor::Table {
            schema: None, name, ..
        } => name.eq_ignore_ascii_case(target),
        TableFactor::Subquery { query, .. } => set_expr_references_table(&query.body, target),
        _ => false,
    }
}

/// Convert a value to a column's type, including `NUMERIC(precision, scale)` and `VARCHAR(n)`.
pub(crate) fn coerce_column_value(val: Value, col: &ColumnDef) -> SqlResult<Value> {
    if val.is_null() {
        return Ok(Value::Null);
    }
    let casted = val.into_type(&col.data_type)?;
    if let Value::Numeric(ref n) = casted
        && (col.numeric_precision.is_some() || col.numeric_scale.is_some())
    {
        return Ok(Value::Numeric(n.apply_precision_scale(
            col.numeric_precision,
            col.numeric_scale,
        )?));
    }
    let max_len = (col.char_max_length).or(col.numeric_precision.map(u32::from));
    if let (Value::Text(s), DataType::Text, Some(n)) = (&casted, &col.data_type, max_len)
        && let Some((end, _)) = s.char_indices().nth(n as usize)
    {
        // Only spaces may be cut off without asking.
        if s[end..].chars().any(|c| c != ' ') {
            return Err(SqlError::Pg {
                code: "22001",
                message: format!("value too long for type character varying({n})"),
            });
        }
        return Ok(Value::Text(s[..end].to_string()));
    }
    Ok(casted)
}

/// Substitute bound outer-scope column values into `expr` (leaving references to `schema`/`alias`
/// untouched) so the physical planner can use indexes for correlated subqueries (`WHERE o.uid = u.id`).
fn bind_outer_refs<'a>(
    expr: &Expr,
    schema: &TableSchema,
    alias: Option<&str>,
    outer: &'a [OuterRow],
    reads: &OuterReads<'a>,
) -> Expr {
    if extract_col_for_scan(expr, schema, alias).is_some() {
        return expr.clone();
    }
    // NULL is bound too: it equals nothing, so the index finds that no row matches.
    let value = |qual: Option<&str>, col: &str| {
        let is_table = |t: &str| t.eq_ignore_ascii_case(alias.unwrap_or(&schema.name));
        // The table has the column `ctid` too, but not in its schema.
        let is_own = crate::ctid::is_system_column(col) && qual.is_none_or(is_table);
        let value = (!is_own).then(|| reads.value(outer, qual, col)).flatten();
        value.map_or_else(|| expr.clone(), Expr::Literal)
    };
    let bind = |e: &Expr| Box::new(bind_outer_refs(e, schema, alias, outer, reads));
    match expr {
        Expr::Identifier(c) => value(None, c),
        Expr::CompoundIdent(parts) if parts.len() == 2 => value(Some(&parts[0]), &parts[1]),
        Expr::Binary { left, op, right } => Expr::Binary {
            left: bind(left),
            op: *op,
            right: bind(right),
        },
        Expr::Unary { op, expr: inner } => Expr::Unary {
            op: *op,
            expr: bind(inner),
        },
        Expr::Cast {
            expr: inner,
            data_type,
            numeric_precision,
            numeric_scale,
            type_name,
            implicit,
            is_domain,
        } => Expr::Cast {
            expr: bind(inner),
            data_type: data_type.clone(),
            numeric_precision: *numeric_precision,
            numeric_scale: *numeric_scale,
            type_name: type_name.clone(),
            implicit: *implicit,
            is_domain: *is_domain,
        },
        Expr::Between {
            expr: e,
            low,
            high,
            negated,
        } => Expr::Between {
            expr: bind(e),
            low: bind(low),
            high: bind(high),
            negated: *negated,
        },
        Expr::Function {
            name,
            function_id,
            args,
            distinct: false,
            filter: None,
            over: None,
            order_by,
        } if order_by.is_empty() && !is_agg_name(name) && !contains_subquery(expr) => {
            Expr::Function {
                name: name.clone(),
                function_id: *function_id,
                args: args
                    .iter()
                    .map(|a| bind_outer_refs(a, schema, alias, outer, reads))
                    .collect(),
                distinct: false,
                filter: None,
                over: None,
                order_by: Vec::new(),
            }
        }
        Expr::InList {
            expr: e,
            list,
            negated,
        } if !contains_subquery(expr) => Expr::InList {
            expr: bind(e),
            list: list
                .iter()
                .map(|item| bind_outer_refs(item, schema, alias, outer, reads))
                .collect(),
            negated: *negated,
        },
        Expr::AnyAll {
            expr: e,
            op,
            all,
            right,
        } if !contains_subquery(expr) => Expr::AnyAll {
            expr: bind(e),
            op: *op,
            all: *all,
            right: bind(right),
        },
        Expr::ArrayLiteral(items) if !contains_subquery(expr) => Expr::ArrayLiteral(
            items
                .iter()
                .map(|item| bind_outer_refs(item, schema, alias, outer, reads))
                .collect(),
        ),
        _ => expr.clone(),
    }
}

/// Evaluate an index expression or predicate.
fn eval_on_row(
    session: &Session,
    schema: &TableSchema,
    expr: &Expr,
    row: &[Value],
) -> SqlResult<Value> {
    let env = RowEnv {
        col_names: &column_bindings(schema, &schema.name),
        values: row,
        types: &column_types(schema),
        params: &[],
        active_branch: "",
        outer: &[],
    };
    // Entries must not depend on who writes the row.
    let eval = || session.eval_table_expr(expr, &env);
    match !time_zone::is_utc() && functions::has_user_call(expr) {
        true => session.with_functions_in_utc(eval),
        false => time_zone::in_utc(eval),
    }
}

/// False if a partial index leaves out `row`.
fn index_matches_where(
    session: &Session,
    schema: &TableSchema,
    idx: &IndexSchema,
    row: &[Value],
) -> SqlResult<bool> {
    match &idx.where_clause {
        Some(pred) => Ok(eval_on_row(session, schema, pred, row)?.as_bool()? == Some(true)),
        None => Ok(true),
    }
}

fn eval_index_values(
    session: &Session,
    schema: &TableSchema,
    idx: &IndexSchema,
    row: &[Value],
) -> SqlResult<Vec<Value>> {
    if idx.is_expression_index() {
        return (idx.expressions.iter().enumerate())
            .map(|(i, e)| {
                let value = eval_on_row(session, schema, e, row)?;
                match idx.expression_types.get(i) {
                    // As a lookup converts what it looks for.
                    Some(Some(t)) => Ok(time_zone::in_utc(|| key_bound(value, t))?.0),
                    _ => Ok(value),
                }
            })
            .collect();
    }
    Ok(idx.columns.iter().map(|&i| row[i].clone()).collect())
}

/// Lookup prefix for `row` in a unique index, or `None` if the index does not constrain it.
fn unique_prefix(
    session: &Session,
    schema: &TableSchema,
    idx: &IndexSchema,
    row: &[Value],
) -> SqlResult<Option<Vec<u8>>> {
    if !idx.unique
        || idx.method != IndexMethod::BTree
        || !index_matches_where(session, schema, idx, row)?
    {
        return Ok(None);
    }
    let ivals = eval_index_values(session, schema, idx, row)?;
    if !idx.nulls_not_distinct && ivals.iter().any(Value::is_null) {
        return Ok(None);
    }
    Ok(Some(encode_index_lookup_prefix(schema.id, idx.id, &ivals)))
}

/// `row` with the types that its columns have now. Older versions may have stored other ones.
fn as_column_types(schema: &TableSchema, row: &[Value]) -> Vec<Value> {
    (row.iter().zip(&schema.columns))
        .map(|(v, c)| {
            let cast = is_other_type(v, &c.data_type).then(|| v.cast_to(&c.data_type).ok());
            cast.flatten().unwrap_or_else(|| v.clone())
        })
        .collect()
}

/// Give the values of a row that is written again the types that its columns have now. Then other
/// sessions find it by its keys, see [`crate::commit::WriteSet::still_valid`]. This leaves out
/// numbers that a float can't hold.
fn store_as_column_types(schema: &TableSchema, row: &mut [Value]) {
    for (v, c) in row.iter_mut().zip(&schema.columns) {
        if !is_other_type(v, &c.data_type) {
            continue;
        }
        let Ok(cast) = v.cast_to(&c.data_type) else {
            continue;
        };
        let is_same = match v {
            Value::Numeric(_) => cast.cast_to(&DataType::Numeric).is_ok_and(|n| n == *v),
            _ => true,
        };
        if is_same {
            *v = cast;
        }
    }
}

/// An existing row that a new one collides with.
struct Conflict {
    row_key: Vec<u8>,
    /// Id of the unique index and the entry in it, or `None` for the primary key.
    index: Option<(u32, Vec<u8>)>,
}

impl Conflict {
    /// What is there as long as the row has the key.
    fn taken_key(&self) -> &[u8] {
        self.index
            .as_ref()
            .map_or(&self.row_key, |(_, entry)| entry)
    }
}

/// Look for a row that an older version gave another key in `idx` than `prefix`, although it has the
/// same values as `row`. Its row key is not `except`.
fn find_old_entry(
    session: &Session,
    view: &dyn KvView,
    schema: &TableSchema,
    idx: &IndexSchema,
    (prefix, row): (&[u8], &[Value]),
    except: Option<&[u8]>,
    odd: &mut OddKeys,
) -> SqlResult<Option<Conflict>> {
    for (ik, _) in odd.next_to(view, prefix, INDEX_PREFIX_LEN)? {
        let row_key = index_entry_row_key(&ik, idx.key_len())?;
        if except == Some(row_key) {
            continue;
        }
        let Some(raw) = view.kv_get(row_key)? else {
            continue;
        };
        let old = schema.decode_row(&raw)?;
        if index_matches_where(session, schema, idx, &old)?
            && eval_index_values(session, schema, idx, &old)?
                == eval_index_values(session, schema, idx, row)?
        {
            return Ok(Some(Conflict {
                row_key: row_key.to_vec(),
                index: Some((idx.id, ik)),
            }));
        }
    }
    Ok(None)
}

/// Look for a row that `row` collides with, on the unique keys in `only` or on any. Records the
/// checked unique values in `effects`, so a concurrent insert of the same value is caught at commit.
#[allow(clippy::too_many_arguments)]
fn find_conflict(
    session: &Session,
    view: &dyn KvView,
    schema: &TableSchema,
    row_key: &[u8],
    row: &[Value],
    effects: &mut Effects,
    only: Option<&Arbiter>,
    skip_deferrable: bool,
) -> SqlResult<Option<Conflict>> {
    if schema.has_pk_row_key() && only.is_none_or(|o| o.primary_key) {
        let mut found = view.kv_get(row_key)?.map(|_| row_key.to_vec());
        if found.is_none() {
            for (k, _) in effects.old_keys.next_to(view, row_key, ROW_PREFIX_LEN)? {
                // The statement may have moved it.
                let Some(raw) = view.kv_get(&k)? else {
                    continue;
                };
                let old = schema.decode_row(&raw)?;
                if schema.primary_key.iter().all(|&c| old[c] == row[c]) {
                    found = Some(k);
                    break;
                }
            }
        }
        if let Some(row_key) = found {
            return Ok(Some(Conflict {
                row_key,
                index: None,
            }));
        }
    }
    let checked = |i: &&IndexSchema| {
        (!skip_deferrable || !i.deferrable) && only.is_none_or(|o| o.indexes.contains(&i.id))
    };
    for idx in schema.indexes.iter().filter(checked) {
        let Some(pref) = unique_prefix(session, schema, idx, row)? else {
            continue;
        };
        let hits = view.kv_scan_prefix(&pref)?;
        for (ik, _) in hits {
            let hit_rk = index_entry_row_key(&ik, idx.key_len())?;
            if view.kv_get(hit_rk)?.is_some() {
                return Ok(Some(Conflict {
                    row_key: hit_rk.to_vec(),
                    index: Some((idx.id, ik)),
                }));
            }
        }
        if let Some(found) = find_old_entry(
            session,
            view,
            schema,
            idx,
            (&pref, row),
            None,
            &mut effects.old_keys,
        )? {
            return Ok(Some(found));
        }
        effects.unique.push(pref);
    }
    Ok(None)
}

#[allow(clippy::too_many_arguments)]
fn reject_conflict(
    session: &Session,
    view: &dyn KvView,
    schema: &TableSchema,
    row_key: &[u8],
    row: &[Value],
    effects: &mut Effects,
    pending: Option<&mut Vec<DeferredUniqueCheck>>,
) -> SqlResult<()> {
    let defer_allowed = pending.is_some();
    if let Some(found) = find_conflict(
        session,
        view,
        schema,
        row_key,
        row,
        effects,
        None,
        defer_allowed,
    )? {
        session.settle_conflict(&found)?;
        let index = found.index.map(|(id, _)| id);
        let index = (schema.indexes.iter()).find(|i| Some(i.id) == index);
        return Err(match index {
            Some(idx) => {
                let key = describe_index_key(session, schema, idx, row)?;
                SqlError::duplicate_key(schema, &idx.name, &key)
            }
            None => SqlError::duplicate_key(
                schema,
                &schema.primary_key_constraint_name(),
                &describe_key(schema, &schema.primary_key, row, true),
            ),
        });
    }
    if let Some(pending) = pending {
        for idx in schema.indexes.iter().filter(|i| i.deferrable) {
            let Some(pref) = unique_prefix(session, schema, idx, row)? else {
                continue;
            };
            effects.deferrable.push(pref.clone());
            let table_key = match pending.last() {
                Some(last) if last.table_id == schema.id => last.table_key.clone(),
                _ => schema.catalog_key().into(),
            };
            pending.push(DeferredUniqueCheck {
                table_id: schema.id,
                table_key,
                index_id: idx.id,
                prefix: pref,
            });
        }
    }
    Ok(())
}

/// The tables of `checks`, without those that are gone.
fn tables_of_checks(
    view: &dyn KvView,
    checks: &[DeferredUniqueCheck],
) -> SqlResult<Vec<TableSchema>> {
    let wanted: HashMap<u32, &[u8]> = (checks.iter())
        .map(|c| (c.table_id, &*c.table_key))
        .collect();
    let mut tables = Vec::with_capacity(wanted.len());
    for (id, key) in &wanted {
        match view
            .kv_get(key)?
            .map(|raw| crate::catalog::read_table(&raw))
            .transpose()?
        {
            Some(table) if table.id == *id => tables.push(table),
            // The transaction has renamed or dropped it since.
            _ => return list_tables(view),
        }
    }
    Ok(tables)
}

/// Read-only `Cascade` adapter for validating deferred FK checks against `(head, overlay)`.
struct DeferredCheckView<'a> {
    session: &'a Session,
    head: &'a ReadSnapshot,
    overlay: &'a Overlay,
    view: &'a dyn KvView,
}

impl Cascade for DeferredCheckView<'_> {
    fn interrupt(&self) -> &Interrupt {
        &self.session.interrupt
    }

    fn read(&self, f: &mut dyn FnMut(&dyn KvView) -> SqlResult<()>) -> SqlResult<()> {
        f(self.view)
    }

    fn scan_child_rows(
        &self,
        child: &TableSchema,
        columns: Option<&crate::types::Columns<'_>>,
        only_one: bool,
        matcher: &ChildKeyMatcher<'_>,
    ) -> SqlResult<Vec<ChildMatch>> {
        self.session.scan_child_rows_in(
            self.head,
            Some(self.overlay),
            None,
            child,
            columns,
            only_one,
            matcher,
        )
    }

    fn children(&self, _: &TableSchema) -> SqlResult<Vec<Arc<TableSchema>>> {
        Ok(Vec::new())
    }

    fn default_value(&self, _: &TableSchema, _: usize) -> SqlResult<Value> {
        Ok(Value::Null)
    }

    fn change(
        &mut self,
        _: &Arc<TableSchema>,
        _: &[usize],
        _: Vec<ChildRow>,
        _: &mut Effects,
    ) -> SqlResult<Vec<(Vec<u8>, ParentChange)>> {
        Ok(Vec::new())
    }
}

/// The tables referenced by deferred FK `checks`, without decoding unrelated tables unless one
/// was renamed or dropped since the check was recorded.
fn tables_of_fk_checks(
    view: &dyn KvView,
    checks: &[DeferredFkCheck],
) -> SqlResult<HashMap<u32, TableSchema>> {
    let mut wanted: HashMap<u32, &[u8]> = HashMap::new();
    for check in checks {
        match check {
            DeferredFkCheck::ChildRow {
                child_id,
                child_key,
                ..
            }
            | DeferredFkCheck::FullChild {
                child_id,
                child_key,
                ..
            } => {
                wanted.entry(*child_id).or_insert(child_key);
            }
            DeferredFkCheck::ParentKeys {
                parent_id,
                parent_key,
                child_id,
                child_key,
                ..
            } => {
                wanted.entry(*parent_id).or_insert(parent_key);
                wanted.entry(*child_id).or_insert(child_key);
            }
        }
    }
    let mut by_id = HashMap::with_capacity(wanted.len());
    for (id, key) in &wanted {
        match view
            .kv_get(key)?
            .map(|raw| crate::catalog::read_table(&raw))
            .transpose()?
        {
            Some(table) if table.id == *id => {
                by_id.insert(*id, table);
            }
            _ => {
                by_id.clear();
                for table in list_tables(view)? {
                    by_id.insert(table.id, table);
                }
                break;
            }
        }
    }
    Ok(by_id)
}

/// `(a, lower(b))=(1, x)`
fn describe_index_key(
    session: &Session,
    schema: &TableSchema,
    idx: &IndexSchema,
    row: &[Value],
) -> SqlResult<String> {
    if !idx.is_expression_index() {
        return Ok(describe_key(schema, &idx.columns, row, true));
    }
    let names: Vec<_> = idx.expressions.iter().map(format_expr_sql).collect();
    let values: Vec<_> = (eval_index_values(session, schema, idx, row)?.iter())
        .map(|v| match v {
            Value::Null => "null".to_string(),
            v => v.to_pg_text(),
        })
        .collect();
    Ok(format!("({})=({})", names.join(", "), values.join(", ")))
}

#[cfg(test)]
thread_local!(static FORCE_UPDATE_ALL_INDEXES: std::cell::Cell<bool> = const { std::cell::Cell::new(false) });

fn same_jsonb(a: &serde_json::Value, b: &serde_json::Value) -> bool {
    use serde_json::Value as J;
    match (a, b) {
        (J::Null, J::Null) => true,
        (J::Bool(x), J::Bool(y)) => x == y,
        (J::Number(x), J::Number(y)) => {
            x.as_i64() == y.as_i64()
                && x.as_u64() == y.as_u64()
                && x.as_f64().map(f64::to_bits) == y.as_f64().map(f64::to_bits)
        }
        (J::String(x), J::String(y)) => x == y,
        (J::Array(x), J::Array(y)) => {
            x.len() == y.len() && x.iter().zip(y).all(|(u, v)| same_jsonb(u, v))
        }
        (J::Object(x), J::Object(y)) => {
            x.len() == y.len()
                && x.iter()
                    .all(|(k, v)| y.get(k).is_some_and(|w| same_jsonb(v, w)))
        }
        _ => false,
    }
}

/// Exact stored-byte equality for two column values (distinguishes `-0.0` from `0.0`, compares
/// `NaN` by bit pattern, and distinguishes numeric scale such as `1.0` vs `1.00`).
fn same_stored_value(a: &Value, b: &Value) -> bool {
    match (a, b) {
        (Value::Null, Value::Null) => true,
        (Value::Bool(x), Value::Bool(y)) => x == y,
        (Value::Int64(x), Value::Int64(y)) => x == y,
        (Value::Float64(x), Value::Float64(y)) => x.to_bits() == y.to_bits(),
        (Value::Text(x), Value::Text(y)) => x == y,
        (Value::Bytea(x), Value::Bytea(y)) => x == y,
        (Value::Uuid(x), Value::Uuid(y)) => x == y,
        (Value::Timestamp(x), Value::Timestamp(y))
        | (Value::LocalTimestamp(x), Value::LocalTimestamp(y))
        | (Value::Time(x), Value::Time(y)) => x == y,
        (Value::Date(x), Value::Date(y)) => x == y,
        (Value::Vector(x), Value::Vector(y)) => {
            x.len() == y.len() && x.iter().zip(y).all(|(u, v)| u.to_bits() == v.to_bits())
        }
        (Value::TsVector(x), Value::TsVector(y)) => x == y,
        (Value::Jsonb(x), Value::Jsonb(y)) => same_jsonb(x, y),
        (Value::Array(x), Value::Array(y)) => {
            x.len() == y.len() && x.iter().zip(y).all(|(u, v)| same_stored_value(u, v))
        }
        (Value::NotLoaded { .. }, _) | (_, Value::NotLoaded { .. }) => false,
        _ if std::mem::discriminant(a) == std::mem::discriminant(b) => {
            let (mut ba, mut bb) = (Vec::new(), Vec::new());
            crate::types::encode_value(a, &mut ba);
            crate::types::encode_value(b, &mut bb);
            ba == bb
        }
        _ => false,
    }
}

/// True if every column referenced by `expr` has identical stored bytes in `old_row` and `new_row`.
fn same_expr_inputs(
    schema: &TableSchema,
    expr: &Expr,
    old_row: &[Value],
    new_row: &[Value],
) -> bool {
    let names = column_bindings(schema, &schema.name);
    let mut used = vec![false; schema.columns.len()];
    stream::mark_columns(expr, &names, &mut used);
    used.iter()
        .enumerate()
        .all(|(c, &u)| !u || same_stored_value(&old_row[c], &new_row[c]))
}

/// Whether an in-place `UPDATE` (`new_rk == old_rk`) can leave `idx` untouched.
/// Applies to `Hnsw`, `Gin`, and `Bm25` when the predicate result and indexed stored bytes are
/// identical, and no volatile, subquery, or user-defined function is present.
fn can_skip_unchanged_index(
    session: &Session,
    schema: &TableSchema,
    idx: &IndexSchema,
    old_row: &[Value],
    new_row: &[Value],
) -> bool {
    #[cfg(test)]
    if FORCE_UPDATE_ALL_INDEXES.get() {
        return false;
    }
    if !matches!(
        idx.method,
        IndexMethod::Hnsw | IndexMethod::Gin | IndexMethod::Bm25
    ) {
        return false;
    }
    if idx_has_user_call(idx)
        || idx
            .expressions
            .iter()
            .chain(&idx.where_clause)
            .any(|e| contains_volatile(e) || contains_subquery(e))
    {
        return false;
    }
    let (Ok(old_match), Ok(new_match)) = (
        index_matches_where(session, schema, idx, old_row),
        index_matches_where(session, schema, idx, new_row),
    ) else {
        return false;
    };
    if old_match != new_match {
        return false;
    }
    if !old_match {
        return true;
    }
    match idx.method {
        IndexMethod::Hnsw | IndexMethod::Bm25 => idx
            .columns
            .first()
            .is_some_and(|&c| same_stored_value(&old_row[c], &new_row[c])),
        IndexMethod::Gin => {
            for &position in &idx.trigram_keys {
                let at = usize::from(position);
                let unchanged = match (idx.expressions.get(at), idx.columns.get(at)) {
                    (Some(e), _) => same_expr_inputs(schema, e, old_row, new_row),
                    (None, Some(&c)) => same_stored_value(&old_row[c], &new_row[c]),
                    (None, None) => true,
                };
                if !unchanged {
                    return false;
                }
            }
            if idx.starts_with_trigrams() {
                true
            } else if schema.is_text_index(idx) {
                if idx.is_expression_index() {
                    idx.expressions
                        .first()
                        .is_some_and(|e| same_expr_inputs(schema, e, old_row, new_row))
                } else {
                    idx.columns
                        .first()
                        .is_some_and(|&c| same_stored_value(&old_row[c], &new_row[c]))
                }
            } else {
                idx.columns
                    .first()
                    .is_some_and(|&c| same_stored_value(&old_row[c], &new_row[c]))
            }
        }
        IndexMethod::BTree | IndexMethod::Gist => false,
    }
}

/// Replace a row, moving it if its primary key changed. Returns its new key and effective `xmin`.
#[allow(clippy::too_many_arguments)]
fn replace_row(
    session: &Session,
    ov: &mut OverlayView<'_>,
    total_wb: &mut WriteBatch,
    effects: &mut Effects,
    schema: &TableSchema,
    (old_rk, old_row): (&[u8], &[Value]),
    new_row: &[Value],
    pending: Option<&mut Vec<DeferredUniqueCheck>>,
    mut hnsw: Option<&mut HnswBatch>,
) -> SqlResult<(Vec<u8>, u32)> {
    let new_rk = primary_key_of(schema, new_row).unwrap_or_else(|| old_rk.to_vec());
    let old_raw = if new_rk == old_rk {
        ov.kv_get(old_rk)?
    } else {
        None
    };
    let skip_indexes: Vec<bool> = if new_rk == old_rk && !schema.indexes.is_empty() {
        schema
            .indexes
            .iter()
            .map(|idx| can_skip_unchanged_index(session, schema, idx, old_row, new_row))
            .collect()
    } else {
        vec![false; schema.indexes.len()]
    };
    let skip_all_indexes = new_rk == old_rk && skip_indexes.iter().all(|&s| s);
    if new_rk != old_rk || (!schema.indexes.is_empty() && !skip_all_indexes) {
        let mut step = WriteBatch::new(&session.branch);
        delete_indexes_except(
            session,
            ov,
            &mut step,
            schema,
            (old_rk, old_row),
            &mut effects.old_keys,
            &skip_indexes,
            hnsw.as_deref_mut(),
        )?;
        step.delete(old_rk);
        ov.apply_batch(&step);
        copy_ops(&step, total_wb);
        reject_conflict(session, ov, schema, &new_rk, new_row, effects, pending)?;
    }
    let mut step = WriteBatch::new(&session.branch);
    let (new_raw, row_xid) = session.encode_updated_version(old_raw.as_deref(), new_row)?;
    step.put(new_rk.clone(), new_raw);
    insert_indexes_except(
        session,
        ov,
        &mut step,
        schema,
        &new_rk,
        new_row,
        &skip_indexes,
        hnsw,
    )?;
    ov.apply_batch(&step);
    copy_ops(&step, total_wb);
    let mut values = new_row.iter().zip(&schema.columns);
    if values.any(|(v, c)| is_other_type(v, &c.data_type)) {
        effects.old_keys = OddKeys::default();
    }
    Ok((new_rk, row_xid))
}

/// Delete all entries of one index, whatever its kind, using per-key deletes (only keys present in
/// `view`, without emitting `DeleteRange`).
pub(crate) fn delete_index_entries_per_key(
    view: &dyn KvView,
    wb: &mut WriteBatch,
    table_id: u32,
    index_id: u32,
) -> SqlResult<()> {
    for prefix in [
        index_prefix(table_id, index_id),
        fts_index_prefix(table_id, index_id),
        hnsw_index_prefix(table_id, index_id),
        gin_index_prefix(table_id, index_id),
    ] {
        for (k, _) in view.kv_scan_prefix(&prefix)? {
            wb.delete(k);
        }
    }
    Ok(())
}

/// Delete all entries of one index only if any exist under its prefixes (avoids emitting no-op
/// `DeleteRange` ops when initializing a brand-new index id).
pub(crate) fn delete_index_entries_if_any(
    view: &dyn KvView,
    wb: &mut WriteBatch,
    table_id: u32,
    index_id: u32,
) -> SqlResult<()> {
    for prefix in [
        index_prefix(table_id, index_id),
        fts_index_prefix(table_id, index_id),
        hnsw_index_prefix(table_id, index_id),
        gin_index_prefix(table_id, index_id),
    ] {
        let end = next_prefix(&prefix);
        if !view
            .kv_range_limit(Some(&prefix), end.as_deref(), Some(1))?
            .is_empty()
        {
            delete_prefix(view, wb, &prefix)?;
        }
    }
    Ok(())
}

/// Delete all entries of one index whose method is known (emitting a single `DeleteRange`).
pub(crate) fn delete_index_entries_for_method(
    view: &dyn KvView,
    wb: &mut WriteBatch,
    table_id: u32,
    idx: &IndexSchema,
) -> SqlResult<()> {
    let prefix = match idx.method {
        IndexMethod::BTree => index_prefix(table_id, idx.id),
        IndexMethod::Gin => gin_index_prefix(table_id, idx.id),
        IndexMethod::Bm25 => fts_index_prefix(table_id, idx.id),
        IndexMethod::Hnsw => hnsw_index_prefix(table_id, idx.id),
        IndexMethod::Gist => return Ok(()),
    };
    delete_prefix(view, wb, &prefix)
}

fn insert_all_indexes(
    session: &Session,
    view: &dyn KvView,
    wb: &mut WriteBatch,
    schema: &TableSchema,
    row_key: &[u8],
    row: &[Value],
    hnsw: Option<&mut HnswBatch>,
) -> SqlResult<()> {
    insert_indexes_except(session, view, wb, schema, row_key, row, &[], hnsw)
}

#[allow(clippy::too_many_arguments)]
fn insert_indexes_except(
    session: &Session,
    view: &dyn KvView,
    wb: &mut WriteBatch,
    schema: &TableSchema,
    row_key: &[u8],
    row: &[Value],
    skip: &[bool],
    mut hnsw: Option<&mut HnswBatch>,
) -> SqlResult<()> {
    for (i, idx) in schema.indexes.iter().enumerate() {
        if skip.get(i).copied().unwrap_or(false) {
            continue;
        }
        insert_single_index_entry(
            session,
            view,
            wb,
            schema,
            idx,
            row_key,
            row,
            hnsw.as_deref_mut(),
        )?;
    }
    Ok(())
}

#[allow(clippy::too_many_arguments)]
fn insert_single_index_entry(
    session: &Session,
    view: &dyn KvView,
    wb: &mut WriteBatch,
    schema: &TableSchema,
    idx: &IndexSchema,
    row_key: &[u8],
    row: &[Value],
    hnsw: Option<&mut HnswBatch>,
) -> SqlResult<()> {
    if !index_matches_where(session, schema, idx, row)? {
        return Ok(());
    }
    let table_id = schema.id;
    match idx.method {
        IndexMethod::BTree => {
            let ivals = eval_index_values(session, schema, idx, row)?;
            let ik = encode_index_key(table_id, idx.id, &ivals, row_key);
            wb.put(ik, Vec::new());
        }
        IndexMethod::Gin => {
            for key in row_trigram_keys(session, schema, idx, row_key, row)? {
                wb.put(key, Vec::new());
            }
            if idx.starts_with_trigrams() {
                // That is all.
            } else if schema.is_text_index(idx) {
                if let Some(Value::TsVector(v)) =
                    eval_index_values(session, schema, idx, row)?.first()
                {
                    gin_insert_lexemes(wb, table_id, idx.id, row_key, v);
                }
            } else if let Some(&cidx) = idx.columns.first()
                && !row[cidx].is_null()
                && let Value::Jsonb(j) = row[cidx].cast_to(&DataType::Jsonb)?
            {
                gin_insert_doc(wb, table_id, idx.id, row_key, &j);
            }
        }
        IndexMethod::Bm25 => {
            if let Some(&cidx) = idx.columns.first()
                && !row[cidx].is_null()
            {
                fts_insert_doc(wb, table_id, idx.id, row_key, &row[cidx].to_pg_text());
            }
        }
        IndexMethod::Hnsw => {
            if let Some(&cidx) = idx.columns.first()
                && let Value::Vector(vec) = &row[cidx]
            {
                if let Some(hnsw) = hnsw
                    && hnsw.accepts_insert((table_id, idx.id), vec.len())
                {
                    hnsw.insert(
                        view,
                        (table_id, idx.id),
                        idx.metric,
                        row_key,
                        vec,
                        &session.interrupt,
                    )?;
                } else {
                    hnsw_insert(
                        view,
                        wb,
                        (table_id, idx.id),
                        idx.metric,
                        row_key,
                        vec,
                        &session.interrupt,
                    )?;
                }
            }
        }
        IndexMethod::Gist => {}
    }
    Ok(())
}

/// The entries of a row in an index with trigrams.
fn row_trigram_keys(
    session: &Session,
    schema: &TableSchema,
    idx: &IndexSchema,
    row_key: &[u8],
    row: &[Value],
) -> SqlResult<Vec<Vec<u8>>> {
    let mut keys = Vec::new();
    for &position in &idx.trigram_keys {
        let at = usize::from(position);
        let value = match (idx.expressions.get(at), idx.columns.get(at)) {
            (Some(e), _) => &eval_on_row(session, schema, e, row)?,
            (None, Some(&c)) => &row[c],
            (None, None) => continue,
        };
        if let Value::Text(text) = value {
            keys.extend(trigram_keys(schema.id, idx.id, position, row_key, text));
        }
    }
    Ok(keys)
}

fn idx_has_user_call(idx: &IndexSchema) -> bool {
    idx.expressions
        .iter()
        .chain(&idx.where_clause)
        .any(functions::has_user_call)
}

fn is_fatal_delete_error(session: &Session, e: &SqlError) -> bool {
    session.interrupt.check().is_err() || matches!(e, SqlError::Store(_) | SqlError::OutOfMemory(_))
}

/// Remove every entry of `row_key` from `idx` by scanning it, for when a user function changed
/// (`CREATE OR REPLACE`) or broke (`DROP FUNCTION` of a callee) after the row was indexed.
#[inline(never)]
#[allow(clippy::too_many_arguments)]
fn delete_row_from_index(
    session: &Session,
    view: &dyn KvView,
    wb: &mut WriteBatch,
    schema: &TableSchema,
    idx: &IndexSchema,
    row_key: &[u8],
    hnsw: Option<&mut HnswBatch>,
) -> SqlResult<()> {
    match idx.method {
        IndexMethod::BTree => {
            let prefix = index_prefix(schema.id, idx.id);
            for (k, _) in view.kv_scan_prefix(&prefix)? {
                session.interrupt.tick()?;
                if index_entry_row_key(&k, idx.key_len()).ok() == Some(row_key) {
                    wb.delete(k);
                }
            }
        }
        IndexMethod::Gin => {
            let prefix = gin_index_prefix(schema.id, idx.id);
            for (k, _) in view.kv_scan_prefix(&prefix)? {
                session.interrupt.tick()?;
                if gin_entry_row_key(&k) == Some(row_key) {
                    wb.delete(k);
                }
            }
        }
        IndexMethod::Hnsw => {
            if let Some(hnsw) = hnsw
                && !hnsw.is_bypassed((schema.id, idx.id))
            {
                hnsw.delete(view, schema.id, idx.id, row_key, &session.interrupt)?;
            } else {
                hnsw_delete(view, wb, schema.id, idx.id, row_key, &session.interrupt)?;
            }
        }
        IndexMethod::Bm25 | IndexMethod::Gist => {}
    }
    Ok(())
}

/// The first version stored `NUMERIC` as floats, also in the keys of B-Tree indexes. Rows are read
/// with real numbers, so these keys have to be made from what is stored.
fn delete_keys_of_old_numbers(
    session: &Session,
    view: &dyn KvView,
    wb: &mut WriteBatch,
    schema: &TableSchema,
    row_key: &[u8],
) -> SqlResult<()> {
    let is_number = |c: usize| schema.columns[c].data_type == DataType::Numeric;
    let Some(raw) = view.kv_get(row_key)? else {
        return Ok(());
    };
    // Only a row of integers and times may fail here, see `RowDecoder::decode_fast_insert`.
    if !row_has_floats(&raw).unwrap_or(false) {
        return Ok(());
    }
    let row = RowDecoder::new(schema).with_old_numbers().decode(&raw)?;
    if !(row.iter().enumerate()).any(|(c, v)| is_number(c) && matches!(v, Value::Float64(_))) {
        return Ok(());
    }
    let is_btree = |i: &&IndexSchema| i.method == IndexMethod::BTree && !idx_has_user_call(i);
    for idx in schema.indexes.iter().filter(is_btree) {
        if index_matches_where(session, schema, idx, &row)? {
            let values = eval_index_values(session, schema, idx, &row)?;
            wb.delete(encode_index_key(schema.id, idx.id, &values, row_key));
        }
    }
    Ok(())
}

fn delete_all_indexes(
    session: &Session,
    view: &dyn KvView,
    wb: &mut WriteBatch,
    schema: &TableSchema,
    (row_key, old_row): (&[u8], &[Value]),
    odd: &mut OddKeys,
    hnsw: Option<&mut HnswBatch>,
) -> SqlResult<()> {
    delete_indexes_except(
        session,
        view,
        wb,
        schema,
        (row_key, old_row),
        odd,
        &[],
        hnsw,
    )
}

#[allow(clippy::too_many_arguments)]
fn delete_indexes_except(
    session: &Session,
    view: &dyn KvView,
    wb: &mut WriteBatch,
    schema: &TableSchema,
    (row_key, old_row): (&[u8], &[Value]),
    odd: &mut OddKeys,
    skip: &[bool],
    mut hnsw: Option<&mut HnswBatch>,
) -> SqlResult<()> {
    let is_number = |c: &usize| schema.columns[*c].data_type == DataType::Numeric;
    // Most tables have no such keys, and then there is no need to read the row again.
    let mut has_old_numbers = false;
    for (i, idx) in schema.indexes.iter().enumerate() {
        if skip.get(i).copied().unwrap_or(false) {
            continue;
        }
        let has_udf = idx_has_user_call(idx);
        if idx.is_expression_index() || idx.where_clause.is_some() {
            has_old_numbers |= (0..schema.columns.len()).any(|c| is_number(&c));
        }
        match index_matches_where(session, schema, idx, old_row) {
            Ok(false) => {
                if idx
                    .where_clause
                    .as_ref()
                    .is_some_and(functions::has_user_call)
                {
                    delete_row_from_index(
                        session,
                        view,
                        wb,
                        schema,
                        idx,
                        row_key,
                        hnsw.as_deref_mut(),
                    )?;
                }
                continue;
            }
            Err(e) if has_udf && !is_fatal_delete_error(session, &e) => {
                delete_row_from_index(
                    session,
                    view,
                    wb,
                    schema,
                    idx,
                    row_key,
                    hnsw.as_deref_mut(),
                )?;
                continue;
            }
            Err(e) => return Err(e),
            Ok(true) => {}
        }
        match idx.method {
            IndexMethod::BTree => match eval_index_values(session, schema, idx, old_row) {
                Ok(ivals) => {
                    let ik = encode_index_key(schema.id, idx.id, &ivals, row_key);
                    if !has_old_numbers && idx.columns.iter().any(is_number) {
                        let values = INDEX_PREFIX_LEN..ik.len() - row_key.len();
                        has_old_numbers = odd.has_other_type(view, &ik, values)?;
                    }
                    if has_udf && view.kv_get(&ik)?.is_none() {
                        delete_row_from_index(
                            session,
                            view,
                            wb,
                            schema,
                            idx,
                            row_key,
                            hnsw.as_deref_mut(),
                        )?;
                    } else {
                        wb.delete(ik);
                    }
                }
                Err(e) if has_udf && !is_fatal_delete_error(session, &e) => {
                    delete_row_from_index(
                        session,
                        view,
                        wb,
                        schema,
                        idx,
                        row_key,
                        hnsw.as_deref_mut(),
                    )?;
                }
                Err(e) => return Err(e),
            },
            IndexMethod::Gin if has_udf => {
                delete_row_from_index(
                    session,
                    view,
                    wb,
                    schema,
                    idx,
                    row_key,
                    hnsw.as_deref_mut(),
                )?;
            }
            IndexMethod::Gin => {
                for key in row_trigram_keys(session, schema, idx, row_key, old_row)? {
                    wb.delete(key);
                }
                if idx.starts_with_trigrams() {
                    // That is all.
                } else if schema.is_text_index(idx) {
                    if let Some(Value::TsVector(v)) =
                        eval_index_values(session, schema, idx, old_row)?.first()
                    {
                        gin_delete_lexemes(wb, schema.id, idx.id, row_key, v);
                    }
                } else if let Some(&cidx) = idx.columns.first()
                    && !old_row[cidx].is_null()
                    && let Ok(Value::Jsonb(j)) = old_row[cidx].cast_to(&DataType::Jsonb)
                {
                    gin_delete_doc(wb, schema.id, idx.id, row_key, &j);
                }
            }
            IndexMethod::Bm25 => {
                if let Some(&cidx) = idx.columns.first()
                    && !old_row[cidx].is_null()
                {
                    fts_delete_doc(wb, schema.id, idx.id, row_key, &old_row[cidx].to_pg_text());
                }
            }
            IndexMethod::Hnsw => {
                if let Some(hnsw) = hnsw.as_deref_mut()
                    && !hnsw.is_bypassed((schema.id, idx.id))
                {
                    hnsw.delete(view, schema.id, idx.id, row_key, &session.interrupt)?;
                } else {
                    hnsw_delete(view, wb, schema.id, idx.id, row_key, &session.interrupt)?;
                }
            }
            IndexMethod::Gist => {}
        }
    }
    if has_old_numbers {
        delete_keys_of_old_numbers(session, view, wb, schema, row_key)?;
    }
    Ok(())
}

pub(crate) fn copy_ops(src: &WriteBatch, dst: &mut WriteBatch) {
    for op in src.ops() {
        match op {
            KvOp::Put { key, value } => {
                dst.put(key.clone(), value.clone());
            }
            KvOp::Delete { key } => {
                dst.delete(key.clone());
            }
            KvOp::DeleteRange { start, end } => {
                dst.delete_range(start.clone(), end.clone());
            }
        }
    }
}

pub(crate) fn move_ops(src: WriteBatch, dst: &mut WriteBatch) {
    dst.reserve(src.len());
    for op in src.into_ops() {
        match op {
            KvOp::Put { key, value } => {
                dst.put(key, value);
            }
            KvOp::Delete { key } => {
                dst.delete(key);
            }
            KvOp::DeleteRange { start, end } => {
                dst.delete_range(start, end);
            }
        }
    }
}

/// What a name in `FROM` stands for.
enum Named {
    Table(Arc<TableSchema>),
    View(Box<ViewSchema>),
}

/// The first table or view with this name in the search path.
#[inline(never)]
fn find_relation_in(
    view: &dyn KvView,
    schema: Option<&str>,
    name: &str,
    search_path: &[String],
) -> SqlResult<Option<Named>> {
    let find = |schema: &str| match load_view_in_schema(view, schema, name)? {
        Some(found) => Ok(Some(Named::View(Box::new(found)))),
        None => {
            let table = load_table_in_schema(view, schema, name)?;
            Ok(table.map(|t| Named::Table(Arc::new(t))))
        }
    };
    if let Some(schema) = schema {
        return find(schema);
    }
    for schema in search_path {
        if let Some(found) = find(schema)? {
            return Ok(Some(found));
        }
    }
    Ok(None)
}

/// The key of a table in the schema cache of a session.
fn table_cache_key(schema: Option<&str>, name: &str) -> String {
    let name = name.to_ascii_lowercase();
    match schema {
        Some(schema) => format!("{}\0{name}", schema.to_ascii_lowercase()),
        None => name,
    }
}

#[inline(never)]
fn find_view_in(
    view: &dyn KvView,
    schema: Option<&str>,
    name: &str,
    search_path: &[String],
) -> SqlResult<Option<ViewSchema>> {
    if let Some(schema) = schema {
        return load_view_in_schema(view, schema, name);
    }
    for schema in search_path {
        if let Some(found) = load_view_in_schema(view, schema, name)? {
            return Ok(Some(found));
        }
    }
    Ok(None)
}

fn is_lateral(tf: &TableFactor) -> bool {
    matches!(
        tf,
        TableFactor::Subquery { lateral: true, .. }
            | TableFactor::GenerateSeries { lateral: true, .. }
            | TableFactor::Unnest { lateral: true, .. }
    )
}

fn resolve_equi_join_cols(
    lnames: &[(Option<String>, String)],
    rnames: &[(Option<String>, String)],
    left: &Expr,
    right: &Expr,
) -> Option<(usize, usize)> {
    let find = |names, e| select::column_of(e, names);
    if let (Some(li), Some(ri)) = (find(lnames, left), find(rnames, right)) {
        return Some((li, ri));
    }
    if let (Some(li), Some(ri)) = (find(lnames, right), find(rnames, left)) {
        return Some((li, ri));
    }
    None
}

/// The elements of an array, also of one with several dimensions.
fn unnest(v: Value) -> Vec<Value> {
    match v {
        Value::Array(items) => items
            .into_iter()
            .flat_map(|v| match v {
                Value::Array(_) => unnest(v),
                v => vec![v],
            })
            .collect(),
        Value::Null => Vec::new(),
        other => vec![other],
    }
}

/// The query in `ARRAY(SELECT ...)`.
fn array_query(expr: &Expr) -> Option<&Query> {
    match expr {
        Expr::Function { name, args, .. } if name == "__kvist_array_subquery" => match &args[..] {
            [Expr::Subquery(sq)] => Some(sq),
            _ => None,
        },
        _ => None,
    }
}

/// The query in `ARRAY(SELECT ...)::type` or `(SELECT ...)::type`.
fn cast_array_query(expr: &Expr) -> Option<&Query> {
    let Expr::Cast { expr, .. } = expr else {
        return None;
    };
    match &**expr {
        Expr::Subquery(sq) => Some(sq),
        inner => array_query(inner).or_else(|| cast_array_query(inner)),
    }
}

fn unequal_width(what: &str) -> SqlError {
    SqlError::Pg {
        code: "42601",
        message: format!("each {what} query must have the same number of columns"),
    }
}

/// Fails if a subquery in an expression does not have `n` columns.
fn check_columns(qr: &QueryResult, n: usize) -> SqlResult<()> {
    match qr.columns.len().cmp(&n) {
        Ordering::Equal => Ok(()),
        Ordering::Greater if n == 1 => {
            Err(SqlError::syntax("subquery must return only one column"))
        }
        Ordering::Greater => Err(SqlError::syntax("subquery has too many columns")),
        Ordering::Less => Err(SqlError::syntax("subquery has too few columns")),
    }
}

#[inline(never)]
fn eval_set_checks(
    checks: &[known_sets::ResolvedCheck],
    row: &[Value],
    row_env: &RowEnv<'_>,
    interrupt: &Interrupt,
) -> SqlResult<bool> {
    for wc in checks {
        if !wc.holds(row, row_env, interrupt)? {
            return Ok(false);
        }
    }
    Ok(true)
}

/// What makes two rows equal for `DISTINCT` and set operations.
fn row_key(row: &[Value]) -> GroupKey {
    GroupKey(row.iter().map(HashableValue::from_value).collect())
}

fn matches_all(preds: &[CompiledExpr], row: &[Value]) -> SqlResult<bool> {
    for p in preds {
        if !p.eval_bool(row)? {
            return Ok(false);
        }
    }
    Ok(true)
}

pub(crate) fn is_agg_name(name: &str) -> bool {
    matches!(
        name.to_ascii_lowercase().as_str(),
        "count"
            | "sum"
            | "avg"
            | "min"
            | "max"
            | "bool_and"
            | "bool_or"
            | "every"
            | "bit_and"
            | "bit_or"
            | "bit_xor"
            | "percentile_cont"
            | "percentile_disc"
            | "mode"
            | "array_agg"
            | "string_agg"
            | "json_agg"
            | "jsonb_agg"
            | "json_object_agg"
            | "jsonb_object_agg"
    )
}

/// The argument before `WITHIN GROUP`, which has one value per group.
pub(crate) fn fraction_argument(call: &Expr) -> Option<&Expr> {
    match call {
        Expr::Function { name, args, .. } if is_ordered_set(name) => args.get(1),
        _ => None,
    }
}

fn eval_reg_array(v: Value, mut resolve: impl FnMut(&str) -> SqlResult<i64>) -> SqlResult<Value> {
    fn map_elements(
        arr: Vec<Value>,
        resolve: &mut impl FnMut(&str) -> SqlResult<i64>,
    ) -> SqlResult<Value> {
        let mut items = Vec::with_capacity(arr.len());
        for el in arr {
            match el {
                Value::Null => items.push(Value::Null),
                Value::Int64(oid) => items.push(Value::Int64(oid)),
                Value::Array(sub) => items.push(map_elements(sub, resolve)?),
                other => items.push(Value::Int64(resolve(&other.to_pg_text())?)),
            }
        }
        Ok(Value::Array(items))
    }

    if v.is_null() {
        return Ok(Value::Null);
    }
    let arr = match v {
        Value::Array(arr) => arr,
        other => match other.cast_to(&DataType::Array(Box::new(DataType::Text)))? {
            Value::Array(arr) => arr,
            _ => return Ok(Value::Null),
        },
    };
    map_elements(arr, &mut resolve)
}

fn resolve_role_lookup(raw: &str) -> SqlResult<i64> {
    let name = match sequences::parse_object_name(raw)? {
        (None, name) => name,
        (Some(_), _) => {
            return Err(SqlError::syntax(format!(
                "improper qualified name (too many dotted names): \"{raw}\""
            )));
        }
    };
    match name.as_str() {
        "postgres" => Ok(10),
        _ => Err(SqlError::Pg {
            code: "42704",
            message: format!("role \"{name}\" does not exist"),
        }),
    }
}

fn resolve_other_reg_oid(kind: &str, raw: &str) -> SqlResult<i64> {
    let trimmed = raw.trim();
    if let Ok(oid) = trimmed.parse::<i64>() {
        return Ok(oid);
    }
    let unquoted = if trimmed.starts_with('"') && trimmed.ends_with('"') && trimmed.len() >= 2 {
        trimmed[1..trimmed.len() - 1].replace("\"\"", "\"")
    } else {
        trimmed.to_ascii_lowercase()
    };
    let bare = unquoted.strip_prefix("pg_catalog.").unwrap_or(&unquoted);
    match kind {
        "__kvist_regrole" => match unquoted.as_str() {
            "postgres" => Ok(10),
            "public" | "-" => Ok(0),
            _ => Err(SqlError::Pg {
                code: "42704",
                message: format!("role \"{unquoted}\" does not exist"),
            }),
        },
        "__kvist_regconfig" => match bare {
            "english" => Ok(13748),
            "simple" => Ok(3765),
            "-" => Ok(0),
            _ => Err(SqlError::Pg {
                code: "42704",
                message: format!("text search configuration \"{trimmed}\" does not exist"),
            }),
        },
        "__kvist_regdictionary" => match bare {
            "simple" => Ok(3765),
            "english_stem" => Ok(13747),
            "-" => Ok(0),
            _ => Err(SqlError::Pg {
                code: "42704",
                message: format!("text search dictionary \"{trimmed}\" does not exist"),
            }),
        },
        "__kvist_regcollation" => match bare {
            "default" => Ok(100),
            "c" | "C" | "posix" | "POSIX" => Ok(950),
            "-" => Ok(0),
            _ => Err(SqlError::Pg {
                code: "42704",
                message: format!("collation \"{trimmed}\" does not exist"),
            }),
        },
        "__kvist_regoper" | "__kvist_regoperator" => match bare {
            "-" => Ok(0),
            _ => Err(SqlError::Pg {
                code: "42883",
                message: format!("operator does not exist: {trimmed}"),
            }),
        },
        _ => Err(SqlError::internal(format!("unhandled reg type: {kind}"))),
    }
}

/// Aggregates with `WITHIN GROUP`. The parser puts the expression to sort by before the others.
pub(crate) fn is_ordered_set(name: &str) -> bool {
    ["percentile_cont", "percentile_disc", "mode"]
        .iter()
        .any(|n| name.eq_ignore_ascii_case(n))
}

/// Functions that need the session, so `eval_expr` does not know them.
pub(crate) fn is_session_function(name: &str) -> bool {
    matches!(
        name.to_ascii_lowercase().as_str(),
        "__kvist_regclass"
            | "__kvist_regclass_text"
            | "__kvist_regclass_oid"
            | "__kvist_regclass_array"
            | "__kvist_regproc"
            | "__kvist_regproc_text"
            | "__kvist_regproc_oid"
            | "__kvist_regproc_array"
            | "__kvist_regprocedure"
            | "__kvist_regprocedure_text"
            | "__kvist_regprocedure_oid"
            | "__kvist_regprocedure_array"
            | "__kvist_regtype"
            | "__kvist_regtype_array"
            | "__kvist_regnamespace"
            | "__kvist_regnamespace_array"
            | "__kvist_regrole"
            | "__kvist_regrole_array"
            | "__kvist_regconfig"
            | "__kvist_regconfig_array"
            | "__kvist_regdictionary"
            | "__kvist_regdictionary_array"
            | "__kvist_regoper"
            | "__kvist_regoper_array"
            | "__kvist_regoperator"
            | "__kvist_regoperator_array"
            | "__kvist_regcollation"
            | "__kvist_regcollation_array"
            | "__kvist_array_subquery"
            | "to_regclass"
            | "__kvist_to_regclass_text"
            | "__kvist_to_regclass_oid"
            | "to_regtype"
            | "to_regnamespace"
            | "to_regproc"
            | "to_regprocedure"
            | "to_regrole"
            | "pg_backend_pid"
            | "pg_blocking_pids"
            | "txid_current"
            | "pg_current_xact_id"
            | "obj_description"
            | "col_description"
            | "pg_get_indexdef"
            | "pg_get_constraintdef"
            | "pg_get_viewdef"
            | "pg_get_serial_sequence"
            | "format_type"
            | "current_database"
            | "current_role"
            | "current_schema"
            | "current_schemas"
            | "current_setting"
            | "current_user"
            | "session_user"
            | "set_config"
            | "set_limit"
            | "pg_advisory_lock"
            | "pg_try_advisory_lock"
            | "pg_advisory_unlock"
            | "pg_advisory_unlock_all"
            | "pg_advisory_xact_lock"
            | "pg_try_advisory_xact_lock"
            | "pg_get_functiondef"
            | "pg_get_function_arguments"
            | "pg_get_function_identity_arguments"
            | "pg_get_function_result"
            | "pg_get_triggerdef"
            | "pg_trigger_depth"
            | "pg_is_in_recovery"
            | "pg_sleep"
            | "pg_notify"
            | "pg_basetype"
            | "pg_relation_is_updatable"
            | "json_populate_record"
            | "jsonb_populate_record"
    ) || is_sequence_function(name)
        || is_kvist_session_fn(name)
        || !is_builtin(name)
}

/// Session functions whose value stays fixed for one statement unless settings change.
pub(super) fn is_stable_session_function(name: &str) -> bool {
    name.eq_ignore_ascii_case("current_setting")
        || name.eq_ignore_ascii_case("current_schema")
        || name.eq_ignore_ascii_case("current_schemas")
        || name.eq_ignore_ascii_case("current_database")
        || name.eq_ignore_ascii_case("current_user")
        || name.eq_ignore_ascii_case("current_role")
        || name.eq_ignore_ascii_case("session_user")
        || name.eq_ignore_ascii_case("pg_backend_pid")
}

/// Whether `expr` calls one of the four stable session functions.
pub(super) fn uses_stable_session(expr: &Expr) -> bool {
    let mut found = matches!(expr, Expr::Function { name, .. } if is_stable_session_function(name));
    for_each_child(expr, &mut |e| found = found || uses_stable_session(e));
    found
}

/// Whether `expr` needs subqueries or session functions other than the four stable ones.
pub(super) fn needs_other_session(expr: &Expr) -> bool {
    let mut found = match expr {
        Expr::Subquery(_) | Expr::InSubquery { .. } | Expr::Exists { .. } => true,
        Expr::Function { name, .. } => {
            is_session_function(name) && !is_stable_session_function(name)
        }
        _ => false,
    };
    for_each_child(expr, &mut |e| found = found || needs_other_session(e));
    found
}

/// Whether `expr` calls a built-in function that needs the session.
fn uses_session(expr: &Expr) -> bool {
    let mut found = matches!(expr, Expr::Function { name, .. } if is_builtin(name) && is_session_function(name));
    for_each_child(expr, &mut |e| found = found || uses_session(e));
    found
}

/// Unlike `contains_subquery`, this does not count functions that need the session.
fn has_real_subquery(expr: &Expr) -> bool {
    let mut found = matches!(
        expr,
        Expr::Subquery(_) | Expr::InSubquery { .. } | Expr::Exists { .. }
    );
    for_each_child(expr, &mut |e| found = found || has_real_subquery(e));
    found
}

/// Is this `EXISTS` or `NOT EXISTS`, which then runs for each row that gets here?
fn is_exists(expr: &Expr) -> bool {
    matches!(expr, Expr::Exists { .. })
}

/// Whether `eval_expr` can't evaluate `expr`, because it runs queries or needs the session.
fn contains_subquery(expr: &Expr) -> bool {
    match expr {
        Expr::Subquery(_) | Expr::InSubquery { .. } | Expr::Exists { .. } => true,
        Expr::AnyAll { expr, right, .. } => contains_subquery(expr) || contains_subquery(right),
        Expr::Subscript { expr, index } => contains_subquery(expr) || contains_subquery(index),
        Expr::Function {
            name,
            args,
            filter,
            over,
            ..
        } => {
            is_session_function(name)
                || args.iter().any(contains_subquery)
                || filter.as_deref().is_some_and(contains_subquery)
                || over.as_ref().is_some_and(|w| {
                    w.partition_by.iter().any(contains_subquery)
                        || w.order_by.iter().any(|ob| contains_subquery(&ob.expr))
                        || w.frame.iter().flat_map(|fr| [&fr.start, &fr.end]).any(|b| {
                            matches!(
                                b,
                                FrameBound::Preceding(e) | FrameBound::Following(e)
                                    if contains_subquery(e)
                            )
                        })
                })
        }
        Expr::Binary { left, right, .. } => contains_subquery(left) || contains_subquery(right),
        Expr::Cast {
            expr, type_name, ..
        } => type_name.is_some() || contains_subquery(expr),
        Expr::Unary { expr, .. } | Expr::Field { expr, .. } | Expr::IsNull { expr, .. } => {
            contains_subquery(expr)
        }
        Expr::Between {
            expr, low, high, ..
        } => contains_subquery(expr) || contains_subquery(low) || contains_subquery(high),
        Expr::InList { expr, list, .. } => {
            contains_subquery(expr) || list.iter().any(contains_subquery)
        }
        Expr::ArrayLiteral(items) => items.iter().any(contains_subquery),
        Expr::Case {
            operand,
            when_then,
            else_expr,
        } => {
            operand.as_deref().is_some_and(contains_subquery)
                || when_then
                    .iter()
                    .any(|(w, t)| contains_subquery(w) || contains_subquery(t))
                || else_expr.as_deref().is_some_and(contains_subquery)
        }
        _ => false,
    }
}

/// Whether only the catalog can tell that a query does not write, or it surely does.
fn query_may_write(q: &Query) -> bool {
    q.with.iter().any(|c| !matches!(c.body, CteBody::Query(_)))
        || !Statement::Query(q.clone()).is_read_only()
}

/// Does `query` with a higher limit give the same rows again, each of them once, and then others? Not
/// known for joins.
fn reads_same_rows_again(query: &Query) -> bool {
    let SetExpr::Select(sel) = &query.body else {
        return false;
    };
    let is_table = |f: &TableFactor| matches!(f, TableFactor::Table { .. });
    let is_fixed = |e: &Expr| !contains_volatile(e) && !contains_srf(e);
    sel.from.len() == 1
        && is_table(&sel.from[0])
        && sel.joins.is_empty()
        && sel.where_clause.iter().all(is_fixed)
        && query.order_by.iter().all(|o| is_fixed(&o.expr))
        && (sel.projection.iter()).all(|item| match item {
            SelectItem::Expr { expr, .. } => is_fixed(expr),
            _ => true,
        })
}

/// Whether evaluating `expr` again for the same row may give another result.
pub fn contains_volatile(expr: &Expr) -> bool {
    let any = |exprs: &[Expr]| exprs.iter().any(contains_volatile);
    match expr {
        Expr::Literal(_) | Expr::Param(_) | Expr::Identifier(_) | Expr::CompoundIdent(_) => false,
        Expr::Binary { left, right, .. } => contains_volatile(left) || contains_volatile(right),
        Expr::Unary { expr, .. } | Expr::Cast { expr, .. } | Expr::IsNull { expr, .. } => {
            contains_volatile(expr)
        }
        Expr::Between {
            expr, low, high, ..
        } => contains_volatile(expr) || contains_volatile(low) || contains_volatile(high),
        Expr::InList { expr, list, .. } => contains_volatile(expr) || any(list),
        Expr::AnyAll { expr, right, .. } => contains_volatile(expr) || contains_volatile(right),
        Expr::ArrayLiteral(items) => any(items),
        Expr::Function { args, filter, .. } => {
            is_volatile_call(expr) || any(args) || filter.as_deref().is_some_and(contains_volatile)
        }
        // Rare in conditions, so not worth telling apart.
        _ => true,
    }
}

/// `contains_volatile` for a function itself, without its arguments.
fn is_volatile_call(expr: &Expr) -> bool {
    let Expr::Function { name, .. } = expr else {
        return false;
    };
    is_volatile_builtin(name) || !is_builtin(name)
}

/// The separator of a `string_agg`, if it is the same for all rows, along with whether it is
/// `bytea` (`Some(true)`), `text` (`Some(false)`), or `NULL` (`None`).
fn constant_separator(call: &Expr, env: &RowEnv<'_>) -> Option<(Vec<u8>, Option<bool>)> {
    let Expr::Function { name, args, .. } = call else {
        return None;
    };
    let separator = (args.get(1)).filter(|_| name.eq_ignore_ascii_case("string_agg"))?;
    let mut varies = contains_volatile(separator) || contains_subquery(separator);
    for_each_column(separator, &mut |_, _| varies = true);
    if varies {
        return None;
    }
    // An error is reported once there is a row.
    match eval_expr(separator, env).ok()? {
        Value::Null => Some((Vec::new(), None)),
        Value::Bytea(b) => Some((b, Some(true))),
        v => Some((v.to_pg_text().into_bytes(), Some(false))),
    }
}

/// Does this aggregate need two values from each row, for `AggState::update_pair`?
fn takes_pairs(call: &Expr, env: &RowEnv<'_>) -> bool {
    let Expr::Function { name, args, .. } = call else {
        return false;
    };
    match name.to_ascii_lowercase().as_str() {
        "json_object_agg" | "jsonb_object_agg" => args.len() >= 2,
        "string_agg" => args.len() >= 2 && constant_separator(call, env).is_none(),
        _ => false,
    }
}

fn make_agg_state(ae: &Expr, env: &RowEnv<'_>) -> AggState {
    if let Expr::Function {
        name,
        args,
        distinct,
        ..
    } = ae
    {
        let lower = name.to_ascii_lowercase();
        if lower == "count" && matches!(args.first(), Some(Expr::Wildcard) | None) {
            return AggState::CountStar(0);
        }
        let delim = constant_separator(ae, env);
        AggState::new(&lower, *distinct, delim).unwrap_or(AggState::CountStar(0))
    } else {
        AggState::CountStar(0)
    }
}

/// Returns the value expression to feed into a streaming ordered aggregate (`percentile_cont`,
/// `percentile_disc`, or `string_agg`/`array_agg` with `DISTINCT ORDER BY`), or `None` if the
/// `ORDER BY` expression differs from `args[0]` (e.g. enum `__kvist_enum_rank` or multi-key order).
///
/// For `percentile_cont`, `resolve_scalar` wraps `args[0]` in an implicit cast to `float8` (or
/// `interval` for `time`); unwrapping the `float8` cast preserves compiled column reads while
/// `Percentile::add` performs the identical conversion and overflow check.
fn streaming_ordered_arg<'a>(
    lower_name: &str,
    distinct: bool,
    args: &'a [Expr],
    order_by: &[OrderByExpr],
    bindings: &[(Option<String>, String)],
) -> Option<&'a Expr> {
    if order_by.len() != 1 || args.is_empty() {
        return None;
    }
    let ob_canon = select::canonical(&order_by[0].expr, bindings);
    if matches!(lower_name, "percentile_cont" | "percentile_disc") {
        if distinct || args.len() != 2 {
            return None;
        }
        if select::canonical(&args[0], bindings) == ob_canon {
            return Some(&args[0]);
        }
        if lower_name == "percentile_cont"
            && let Expr::Cast {
                expr: inner,
                data_type,
                type_name: None,
                ..
            } = &args[0]
            && select::canonical(inner, bindings) == ob_canon
        {
            return Some(if *data_type == DataType::Float8 {
                inner
            } else {
                &args[0]
            });
        }
        return None;
    }
    if distinct
        && matches!(lower_name, "string_agg" | "array_agg")
        && select::canonical(&args[0], bindings) == ob_canon
    {
        return Some(&args[0]);
    }
    None
}

/// Like [`make_agg_state`], also configuring streaming `percentile_*` and ordered `DISTINCT`
/// states (unsorted parallel input, sorted/selected at finalize time).
fn make_streaming_agg_state(ae: &Expr, env: &RowEnv<'_>) -> AggState {
    let mut state = make_agg_state(ae, env);
    if let Expr::Function {
        name,
        distinct,
        order_by,
        ..
    } = ae
        && let Some(ob) = order_by.first()
    {
        let lower = name.to_ascii_lowercase();
        if matches!(lower.as_str(), "percentile_cont" | "percentile_disc") {
            state.set_percentile_streaming(ob.asc);
            if let Some(fraction) = fraction_argument(ae)
                && let Ok(val) = eval_expr(fraction, env)
            {
                state.set_fraction(val);
            }
        } else if *distinct && matches!(lower.as_str(), "string_agg" | "array_agg") {
            state.set_distinct_order(ob.asc, ob.nulls_first);
        }
    }
    state
}

/// `DISTINCT`. That of `DISTINCT ON` comes after sorting.
fn apply_distinct(sel: &SelectStmt, rows: Vec<Vec<Value>>) -> SqlResult<Vec<Vec<Value>>> {
    if sel.distinct && sel.distinct_on.is_empty() {
        let mut distinct_mem = MemoryReservation::new();
        let tracking = memory::is_tracking_active();
        let mut seen: HashSet<GroupKey> = HashSet::new();
        let mut kept = Vec::with_capacity(rows.len());
        for r in rows {
            let gk = row_key(&r);
            let kbytes = if tracking {
                estimate_group_key_bytes(&gk.0) + 16
            } else {
                0
            };
            if seen.insert(gk) {
                if tracking {
                    distinct_mem.try_grow(kbytes)?;
                }
                kept.push(r);
            }
        }
        return Ok(kept);
    }
    Ok(rows)
}

fn compare_order_values(a: &Value, b: &Value, asc: bool, nulls_first: Option<bool>) -> Ordering {
    let nf = nulls_first.unwrap_or(!asc); // Postgres default: NULLS LAST for ASC, NULLS FIRST for DESC
    match (a.is_null(), b.is_null()) {
        (true, true) => Ordering::Equal,
        (true, false) => {
            if nf {
                Ordering::Less
            } else {
                Ordering::Greater
            }
        }
        (false, true) => {
            if nf {
                Ordering::Greater
            } else {
                Ordering::Less
            }
        }
        (false, false) => {
            let o = a.cmp_sql(b).unwrap_or(Ordering::Equal);
            if asc { o } else { o.reverse() }
        }
    }
}

/// The name of an output column without an alias, as in PostgreSQL.
pub(crate) fn default_expr_name(expr: &Expr) -> String {
    /// The name, and whether it comes from more than a type or a `CASE`.
    fn find(expr: &Expr) -> Option<(String, bool)> {
        let strong = |name: &str| Some((name.to_string(), true));
        match expr {
            Expr::Identifier(name) => strong(name),
            Expr::CompoundIdent(parts) => strong(parts.last()?),
            Expr::Subscript { expr, .. } => find(expr),
            Expr::Field { name, .. } => strong(name),
            Expr::Cast {
                expr,
                data_type,
                numeric_precision,
                ..
            } => find(expr).filter(|(_, strong)| *strong).or_else(|| {
                // Texts only have a length as `VARCHAR(n)`.
                let is_varchar = *data_type == DataType::Text && numeric_precision.is_some();
                let name = if is_varchar {
                    "varchar".into()
                } else {
                    type_name(data_type)
                };
                Some((name, false))
            }),
            Expr::Case { else_expr, .. } => (else_expr.as_deref().and_then(find))
                .filter(|(_, strong)| *strong)
                .or_else(|| Some(("case".into(), false))),
            Expr::ArrayLiteral(_) => strong("array"),
            Expr::Grouping(_) => strong("grouping"),
            Expr::Exists { negated: false, .. } => strong("exists"),
            Expr::Subquery(q) => {
                let mut body = &q.body;
                loop {
                    match body {
                        SetExpr::Select(sel) => match sel.projection.first()? {
                            SelectItem::Expr {
                                alias: Some(name), ..
                            } => return strong(name),
                            SelectItem::Expr { expr, .. } => {
                                return find(expr).map(|(n, _)| (n, true));
                            }
                            _ => return None,
                        },
                        SetExpr::Query(q) => body = &q.body,
                        SetExpr::Values(_) => return strong("column1"),
                        SetExpr::Union { left, .. }
                        | SetExpr::Intersect { left, .. }
                        | SetExpr::Except { left, .. } => body = left,
                    }
                }
            }
            Expr::Function { name, args, .. } => {
                let name = name.to_ascii_lowercase();
                match name.strip_prefix("__kvist_") {
                    None => strong(base_name(&name)),
                    Some("slice") => find(args.first()?),
                    Some("to_regclass_text" | "to_regclass_oid") => strong("to_regclass"),
                    Some("array_subquery") => strong("array"),
                    Some("row") => strong("row"),
                    Some(cast) if cast.starts_with("reg") => (args.first().and_then(find))
                        .filter(|(_, strong)| *strong)
                        .or_else(|| {
                            let cast = cast.split('_').next().unwrap_or(cast);
                            Some((cast.into(), false))
                        }),
                    Some(_) => None,
                }
            }
            _ => None,
        }
    }
    find(expr).map_or_else(|| "?column?".into(), |(name, _)| name)
}

/// The internal name of a type, like `int4`.
fn type_name(t: &DataType) -> String {
    match t {
        DataType::Bool => "bool",
        DataType::Int2 => "int2",
        DataType::Int4 => "int4",
        DataType::Int8 => "int8",
        DataType::Float4 => "float4",
        DataType::Float8 => "float8",
        DataType::Time => "time",
        DataType::Timetz => "timetz",
        DataType::Timestamp => "timestamp",
        DataType::Timestamptz => "timestamptz",
        DataType::Vector(_) => "vector",
        DataType::Array(inner) => return type_name(inner),
        t => return t.pg_display_name(),
    }
    .into()
}

fn is_kvist_session_fn(name: &str) -> bool {
    matches!(
        name.to_ascii_lowercase().as_str(),
        "kvist_current_commit"
            | "kvist_last_commit"
            | "kvist_register_read_set"
            | "kvist_unregister_read_set"
            | "kvist_unregister_read_sets_by_prefix"
    )
}

fn is_reactive_meta_query(query: &Query) -> bool {
    if let SetExpr::Select(sel) = &query.body
        && sel.from.is_empty()
        && sel.projection.iter().any(|it| match it {
            SelectItem::Expr {
                expr: Expr::Function { name, .. },
                ..
            } => is_kvist_session_fn(name),
            _ => false,
        })
    {
        return true;
    }
    false
}

fn parse_as_of_commit_setting(raw: &str) -> SqlResult<Option<CommitId>> {
    let s = raw.trim().to_ascii_lowercase();
    if s.is_empty() || s == "latest" || s == "default" || s == "off" || s == "none" || s == "null" {
        return Ok(None);
    }
    let id = s.parse::<u64>().map_err(|_| {
        SqlError::invalid_value(format!(
            "invalid kvist.as_of_commit value \"{raw}\" (expected commit integer or 'latest')"
        ))
    })?;
    if id == 0 {
        return Err(SqlError::invalid_value("commit id must be >= 1"));
    }
    Ok(Some(CommitId(id)))
}

fn parse_bool_setting(raw: &str) -> SqlResult<bool> {
    match raw.trim().to_ascii_lowercase().as_str() {
        "on" | "true" | "1" | "yes" => Ok(true),
        "off" | "false" | "0" | "no" | "default" | "" => Ok(false),
        other => Err(SqlError::invalid_value(format!(
            "invalid boolean setting value \"{other}\""
        ))),
    }
}

fn now_epoch_ms() -> u64 {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .map(|d| d.as_millis() as u64)
        .unwrap_or(0)
}
