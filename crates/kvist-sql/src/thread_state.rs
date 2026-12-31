//! What an expression reads from the thread that runs the statement: the time zone, the clock, the
//! limits of `pg_trgm`, and what stops a long calculation. The threads of a parallel scan need the
//! same.

use crate::eval::{pinned_now_us, switch_now_us};
use crate::{interrupt, memory, time_zone, trgm};

/// RAII guard installed for the lifetime of a parallel scan helper thread.
///
/// Dropping it flushes and releases the helper's query memory budget inside the worker closure
/// (on normal return, error, or panic), so `std::thread::scope` never returns while a helper still
/// holds `Arc<QueryMemoryBudget>` or unflushed thread-local deltas.
pub(crate) struct WorkerGuard {
    _mem: Option<memory::MemoryScopeGuard>,
}

/// To be called once at the start of each helper thread that assists this one with a statement.
pub(crate) fn share_worker() -> impl Fn() -> WorkerGuard + Sync {
    let (zone, now) = (time_zone::current(), pinned_now_us());
    let (limits, running) = (trgm::limits(), interrupt::running());
    let mem_budget = memory::current_query();
    move || {
        time_zone::switch_to(zone.clone());
        switch_now_us(now);
        trgm::switch_limits(limits);
        interrupt::switch_running(running.clone());
        let _mem = match mem_budget.clone() {
            Some(budget) => Some(memory::enter_query(budget)),
            None if memory::is_tracking_active() => Some(memory::enter_inactive()),
            None => None,
        };
        WorkerGuard { _mem }
    }
}

#[cfg(test)]
mod tests {
    use std::path::Path;

    /// Set by [`super::share`].
    #[rustfmt::skip]
    const SHARED: &[&str] = &[
        "LIMITS",
        "LOCAL_BATCH_LIMIT",
        "PINNED_NOW_US",
        "RUNNING",
        "SESSION",
    ];

    /// Each thread can have its own: caches and counters, what only the thread of the statement
    /// uses, and what tests set or count. One name per line, so that two changes rarely conflict.
    #[rustfmt::skip]
    const OWN: &[&str] = &[
        "ANTI_JOIN_HITS",
        "ASKED",
        "BEFORE_DISTINCT_ON_SCAN",
        "BEFORE_GROUP_TOPK_SCAN",
        "BEFORE_WINDOW_ORDER_SCAN",
        "BEFORE_WINDOW_TOPN_SCAN",
        "BETWEEN_WINDOW_READS",
        "BUDGET",
        "CACHE",
        "COPIED_VALUES",
        "DECODED_TABLES",
        "DECODED_VIEWS",
        "DECODE_ALL",
        "DISABLE_ANTI_JOIN",
        "DISABLE_DISTINCT_ON",
        "DISABLE_GROUP_TOPK",
        "DISABLE_NON_EQUI_JOIN",
        "DISABLE_SET_OP_FAST",
        "DISABLE_SIMPLE_EXPR",
        "DISABLE_STREAMING_AGG",
        "DISABLE_UNION_LIMIT",
        "DISABLE_WINDOW_LIMIT",
        "DELETE_ALL_RANGE_MIN_ROWS",
        "DISABLE_WINDOW_ORDER_LIMIT",
        "DISABLE_WINDOW_TOPN",
        "DISTINCT_ON_HITS",
        "EARLY_PLANS",
        "FOLDED",
        "FORCE_FULL_CATALOG_SCAN",
    "CAT_PREFIX_SCANS",
        "FORCE_FULL_COMMIT_CHECKS",
        "FORCE_GRAPH_HNSW_INSERT",
        "FORCE_GRAPH_HNSW_SEARCH",
        "FORCE_HNSW_ROW_BY_ROW",
        "FORCE_OLD_FK_SCAN",
        "FORCE_OLD_INDEX_BUILD",
        "FORCE_OLD_RLS_EVAL",
        "FORCE_PER_KEY_DELETE_RANGE",
        "FORCE_UPDATE_ALL_INDEXES",
        "FOUND",
        "GROUPED",
        "GROUP_TOPK_HITS",
        "GROUP_TOPK_MEM_LIMIT",
        "HASHED",
        "HNSW_BATCH_SPILLS",
        "INTERPRETED",
        "IS_OFF",
        "JOIN_SEARCHES",
        "KEEP_WHOLE_BATCHES",
        "KEPT_ROWS",
        "LIMIT",
        "LOCAL_PENDING",
        "MAX_HOLE_PUNCH_SURVIVORS_OVERRIDE",
        "MOST_ROWS",
        "NON_EQUI_JOIN_CONDS",
        "OFF",
        "ON_BEFORE_AUTOCOMMIT_STAGE",
        "ON_HNSW_FINISH_NODE",
        "PUSHED_KEYS",
        "QUALIFY_PUBLIC",
        "READS",
        "READ_EVERYTHING",
        "REWRITE_ON_ADD",
        "RIGHT_JOIN_NORMALIZED",
        "ROWS",
        "SCAN_ALL_ON_DDL",
        "SCAN_BUDGET",
        "SET_OP_HITS",
        "STREAMING_AGG_HITS",
        "TRIES",
        "UNION_LIMIT_HITS",
        "VALUES_MADE",
        "VIEW_LOADS",
        "VOLATILE_CALLS",
        "WINDOW_LIMIT_HITS",
        "WINDOW_ORDER_LIMIT_HITS",
        "WINDOW_TOPN_HITS",
        "WORK",
        "ZONED",
    ];

    fn names(dir: &Path, found: &mut Vec<String>) {
        for entry in std::fs::read_dir(dir).unwrap() {
            let path = entry.unwrap().path();
            if path.is_dir() {
                names(&path, found);
            } else if path.extension().is_some_and(|e| e == "rs") {
                let source = std::fs::read_to_string(&path).unwrap();
                // Only a static of a thread can be a cell.
                for rest in source.split("static ").skip(1) {
                    let Some((name, ty)) = rest.split_once(':') else {
                        continue;
                    };
                    let ty = ty.trim_start().trim_start_matches("std::cell::");
                    if ty.starts_with("Cell<") || ty.starts_with("RefCell<") {
                        found.push(name.to_string());
                    }
                }
            }
        }
    }

    /// If the result of an expression can depend on a new one, [`super::share`] has to set it.
    /// Otherwise the rows of a parallel scan are checked with its default.
    #[test]
    fn every_thread_local_is_shared_or_not_needed() {
        let source = Path::new(env!("CARGO_MANIFEST_DIR")).join("src");
        let mut found = Vec::new();
        names(&source, &mut found);
        assert!(SHARED.iter().all(|s| found.iter().any(|f| f == s)));
        found.retain(|f| !SHARED.contains(&f.as_str()) && !OWN.contains(&f.as_str()));
        assert!(found.is_empty(), "not in one of the lists: {found:?}");
    }
}
