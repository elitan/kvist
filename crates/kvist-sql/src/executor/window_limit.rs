//! Split execution for paginated queries with whole-partition `OVER ()` aggregates:
//! `SELECT ..., count(*) OVER () FROM t [LEFT JOIN ...] [WHERE ...] ORDER BY ... LIMIT k [OFFSET o]`.
//!
//! Reads the page first under a row/scan budget so selective filters or unindexed sorts without a
//! fitting index never pay for two full scans; if the page runs out of rows (`< limit`) and every
//! window is `count(*) OVER ()`, the total is already known (`offset + rows`) with no second scan.
//! Otherwise, runs the streaming multi-core aggregation on the exact same snapshot and fills the
//! window slots in the returned page rows.

use super::exists::is_volatile;
use super::select::{Bindings, check_unambiguous, column_of, for_each_child};
use super::windows::is_whole_partition;
use super::*;
use crate::interrupt::with_budget;

/// Minimum estimated table rows before splitting the page and aggregate scans. Smaller tables stay
/// on the single-pass path (with `WindowColumn::Constant`) so they never pay double planning cost.
const MIN_SPLIT_ROWS: u64 = 1_000;

/// Maximum page row budget for small limits so selective unindexed filters abort in <1 ms instead
/// of scanning tens of thousands of rows before falling back to the parallel single-pass path.
const MAX_SMALL_PAGE_BUDGET: u64 = 4_096;

#[cfg(test)]
thread_local! {
    /// Counts `(page_only, page_and_agg)` executions of the split window-limit path.
    pub(crate) static WINDOW_LIMIT_HITS: Cell<(usize, usize)> = const { Cell::new((0, 0)) };
    /// Optional test hook called between the page read and the aggregate read.
    pub(crate) static BETWEEN_WINDOW_READS: RefCell<Option<Box<dyn FnMut()>>> = const { RefCell::new(None) };
    /// Forces the split path off so tests can compare against the single-pass path.
    pub(crate) static DISABLE_WINDOW_LIMIT: Cell<bool> = const { Cell::new(false) };
}

/// A window slot substituted with a typed placeholder in the page query.
struct WindowSlot {
    marker: String,
    orig_name: String,
    win_idx: usize,
}

/// Can `expr` be evaluated only for returned rows without risking a missed runtime error on skipped
/// rows? Keep this strict: division, casts, arithmetic, and arbitrary functions stay off.
fn is_infallible_expr(expr: &Expr) -> bool {
    match expr {
        Expr::Literal(_) | Expr::Param(_) | Expr::Identifier(_) | Expr::CompoundIdent(_) => true,
        Expr::IsNull { expr, .. } => is_infallible_expr(expr),
        Expr::Unary {
            op: UnaryOp::Not,
            expr,
        } => is_infallible_expr(expr),
        Expr::Binary {
            left,
            op: BinaryOp::And | BinaryOp::Or,
            right,
        } => is_infallible_expr(left) && is_infallible_expr(right),
        Expr::Function {
            name,
            args,
            distinct: false,
            over: None,
            filter: None,
            order_by,
            ..
        } if order_by.is_empty() && name.eq_ignore_ascii_case("coalesce") => {
            args.iter().all(is_infallible_expr)
        }
        _ => false,
    }
}

/// Unwrap a whole-partition aggregate window call `f(args) OVER ()` into a regular aggregate `f(args)`.
/// Returns `(unwrapped_expr, is_count_star)` or `None` if not eligible.
fn unwrap_window_agg(expr: &Expr) -> Option<(Expr, bool)> {
    let Expr::Function {
        name,
        args,
        distinct: false,
        over: Some(spec),
        filter: None,
        order_by,
        function_id,
    } = expr
    else {
        return None;
    };
    let lower = name.to_ascii_lowercase();
    if !is_agg_name(&lower)
        || matches!(
            lower.as_str(),
            "json_agg" | "jsonb_agg" | "json_object_agg" | "jsonb_object_agg"
        )
        || !order_by.is_empty()
        || !is_whole_partition(spec)
        || args.iter().any(|a| is_volatile(a) || contains_subquery(a))
    {
        return None;
    }
    let is_count_star = lower == "count" && matches!(args.as_slice(), [] | [Expr::Wildcard]);
    let unwrapped = Expr::Function {
        name: name.clone(),
        args: args.clone(),
        distinct: false,
        over: None,
        filter: None,
        order_by: Vec::new(),
        function_id: *function_id,
    };
    Some((unwrapped, is_count_star))
}

/// True if every column reference in `expr` resolves to `allowed` and is unambiguous in `all`.
fn expr_only_uses(expr: &Expr, allowed: &Bindings, all: &Bindings) -> bool {
    if check_unambiguous(expr, all).is_err() {
        return false;
    }
    fn walk(expr: &Expr, allowed: &Bindings) -> bool {
        match expr {
            Expr::Identifier(_) | Expr::CompoundIdent(_) => column_of(expr, allowed).is_some(),
            Expr::Subquery(_) | Expr::Exists { .. } => false,
            _ => {
                let mut ok = true;
                for_each_child(expr, &mut |e| {
                    ok = ok && walk(e, allowed);
                });
                ok
            }
        }
    }
    walk(expr, allowed)
}

fn is_exact_int(dt: &DataType) -> bool {
    matches!(dt, DataType::Int2 | DataType::Int4 | DataType::Int8)
}

/// True if `left = right` is exact and injective on a unique index key. Leaves out floats and
/// numerics (upgraded databases can hold legacy `old_keys` entries for `-0.0`, `NaN`, or
/// float-encoded numerics) as well as non-canonical composite/container types.
fn has_exact_eq(left: &DataType, right: &DataType) -> bool {
    if is_exact_int(left) && is_exact_int(right) {
        return true;
    }
    left == right
        && matches!(
            left,
            DataType::Bool
                | DataType::Text
                | DataType::Bytea
                | DataType::Uuid
                | DataType::Date
                | DataType::Time
                | DataType::Timestamp
                | DataType::Timestamptz
                | DataType::Oid
        )
}

/// Check if `join_on` is a conjunction of `right_col = left_expr` equalities with exact type
/// matching that cover every column of a non-deferrable primary key or non-deferrable, non-partial
/// plain-column unique index of `right_table`.
#[allow(clippy::too_many_arguments)]
fn covers_unique_key(
    session: &Session,
    join_on: &Expr,
    left_bindings: &Bindings,
    left_types: &[DataType],
    right_bindings: &Bindings,
    right_types: &[DataType],
    right_table: &TableSchema,
    ctes: &CteMap,
) -> bool {
    if is_volatile(join_on) || contains_subquery(join_on) {
        return false;
    }
    let mut all_bindings = left_bindings.to_vec();
    all_bindings.extend_from_slice(right_bindings);
    let mut conjuncts = Vec::new();
    split_and_conjuncts(join_on, &mut conjuncts);
    if conjuncts.is_empty() {
        return false;
    }
    let mut equated = Vec::new();
    for c in conjuncts {
        let Expr::Binary {
            left,
            op: BinaryOp::Eq,
            right,
        } = c
        else {
            return false;
        };
        if !is_infallible_expr(left) || !is_infallible_expr(right) {
            return false;
        }
        let side = |r: &Expr, l: &Expr| -> Option<usize> {
            if check_unambiguous(r, &all_bindings).is_err()
                || !expr_only_uses(l, left_bindings, &all_bindings)
            {
                return None;
            }
            let col = column_of(r, right_bindings)?;
            let left_ty =
                session.with_types(left_bindings, left_types, ctes, |env| static_type(l, env))?;
            has_exact_eq(&left_ty, &right_types[col]).then_some(col)
        };
        let col = side(left, right).or_else(|| side(right, left));
        let Some(col) = col else {
            return false;
        };
        equated.push(col);
    }
    let covers = |cols: &[usize]| !cols.is_empty() && cols.iter().all(|c| equated.contains(c));
    if !right_table.pk_deferrable && covers(&right_table.primary_key) {
        return true;
    }
    right_table
        .indexes
        .iter()
        .any(|idx| idx.is_unique_key() && !idx.deferrable && covers(&idx.columns))
}

impl Session {
    /// Try executing a `LIMIT`-bounded query whose windows are all whole-partition aggregates by
    /// reading the page first under a budget, then computing the aggregate(s) only when needed on
    /// the same snapshot. Returns `Ok(None)` to fall back to the general path.
    #[inline(never)]
    #[allow(clippy::too_many_arguments)]
    pub(super) fn try_exec_window_limit(
        &self,
        body: &SetExpr,
        plan: &OutputPlan,
        order_by: &[OrderByExpr],
        scan_order: &[OrderByExpr],
        enum_keys: &[Option<EnumType>],
        (lim_val, off_val): (Option<usize>, usize),
        limit_hint: Option<usize>,
        params: &[Value],
        ctes: &CteMap,
    ) -> SqlResult<Option<QueryResult>> {
        #[cfg(test)]
        if DISABLE_WINDOW_LIMIT.get() {
            return Ok(None);
        }
        let SetExpr::Select(sel) = body else {
            return Ok(None);
        };
        let (Some(lim), Some(cap)) = (lim_val, limit_hint) else {
            return Ok(None);
        };
        if !(self.in_statement || self.tx.is_some())
            || !self.outer().is_empty()
            || self.is_tracking_reads()
            || self.needs_ctid.get()
            || self.read_all_columns.get()
            || sel.distinct
            || !sel.distinct_on.is_empty()
            || !sel.group_by.is_empty()
            || sel.having.is_some()
            || has_aggregates(sel)
            || sel.from.len() != 1
            || !sel.joins.iter().all(|j| j.join_type == JoinType::Left)
            || plan.sort.iter().any(|k| matches!(k, SortKey::Expr))
            || scan_order.iter().any(|ob| contains_window(&ob.expr))
            || sel
                .where_clause
                .as_ref()
                .is_some_and(|wc| is_volatile(wc) || contains_subquery(wc))
        {
            return Ok(None);
        }

        // Inspect projection: every window must be a bare top-level whole-partition aggregate, and
        // every other item must be infallible, non-volatile, and free of SRFs/subqueries.
        let mut win_keys: Vec<String> = Vec::new();
        let mut agg_items: Vec<SelectItem> = Vec::new();
        let mut all_count_star = true;
        let mut page_proj: Vec<SelectItem> = Vec::with_capacity(sel.projection.len());
        let mut slots: Vec<WindowSlot> = Vec::new();

        for item in &sel.projection {
            match item {
                SelectItem::Wildcard | SelectItem::QualifiedWildcard(_) => {
                    page_proj.push(item.clone());
                }
                SelectItem::Expr { expr, alias } => {
                    if contains_srf(expr) || is_volatile(expr) || contains_subquery(expr) {
                        return Ok(None);
                    }
                    if contains_window(expr) {
                        let Some((unwrapped, is_cs)) = unwrap_window_agg(expr) else {
                            return Ok(None);
                        };
                        let key = format!("{expr:?}");
                        let win_idx = if let Some(pos) = win_keys.iter().position(|w| w == &key) {
                            pos
                        } else {
                            let pos = win_keys.len();
                            win_keys.push(key);
                            agg_items.push(SelectItem::Expr {
                                expr: unwrapped,
                                alias: None,
                            });
                            all_count_star &= is_cs;
                            pos
                        };
                        let marker = placeholder("wslot", slots.len());
                        let orig_name = alias.clone().unwrap_or_else(|| default_expr_name(expr));
                        slots.push(WindowSlot {
                            marker: marker.clone(),
                            orig_name,
                            win_idx,
                        });
                        page_proj.push(SelectItem::Expr {
                            expr: Expr::Literal(Value::Null),
                            alias: Some(marker),
                        });
                    } else if is_infallible_expr(expr) {
                        page_proj.push(item.clone());
                    } else {
                        return Ok(None);
                    }
                }
            }
        }
        if win_keys.is_empty() {
            return Ok(None);
        }

        // Validate FROM and check table size BEFORE planning joins or aggregates so tiny tables
        // and huge offsets exit immediately with no planning overhead (also pins the snapshot).
        let Some((first_qual, first_table)) = self.plain_table(&sel.from[0], ctes)? else {
            return Ok(None);
        };
        let rough_rows = self.rough_rows(&first_table)?;
        if lim > 0 && (rough_rows < MIN_SPLIT_ROWS || rough_rows / 4 <= cap as u64) {
            return Ok(None);
        }
        if !sel.joins.is_empty()
            && !self.all_unique_left_joins(sel, first_qual, &first_table, &agg_items, ctes)?
        {
            return Ok(None);
        }

        // Page budget: small cap for small limits so selective unindexed filters or unindexed
        // sorts abort after ~2k–4k rows (<1 ms) and fall back cleanly to the parallel single pass.
        let max_budget = (rough_rows / 4).max(1);
        let small_cap = MAX_SMALL_PAGE_BUDGET.max((cap as u64).saturating_mul(4));
        let row_budget = (cap as u64)
            .saturating_mul(16)
            .max(2_048)
            .min(small_cap)
            .min(max_budget);
        let scan_budget = rough_rows / 8;

        let page_sel = SelectStmt {
            projection: page_proj,
            ..(**sel).clone()
        };
        let page_body = SetExpr::Select(Box::new(page_sel));

        // 1. Read the page first under budget.
        let page_res = self.try_plan(|| {
            let res = with_budget(row_budget, scan_budget, || {
                let (mut cols, mut rows) =
                    self.exec_set_expr(&page_body, params, ctes, scan_order, Some(cap), None)?;
                let width = cols.len().saturating_sub(plan.hidden.len());
                if !cols.is_empty() {
                    plan.check_width(width)?;
                }
                // Restore placeholder column names before sorting so sort sees original names.
                let mut col_slots = Vec::with_capacity(slots.len());
                for (col_idx, col) in cols.iter_mut().enumerate() {
                    if let Some(slot) = slots.iter().find(|s| s.marker == col.name) {
                        col.name.clone_from(&slot.orig_name);
                        col_slots.push((col_idx, slot.win_idx));
                    }
                }
                if !plan.sort.is_empty() {
                    rows = self.sort_query_rows(
                        rows,
                        &cols,
                        &plan.sort,
                        order_by,
                        enum_keys,
                        width,
                        Some((lim, off_val)),
                        params,
                        ctes,
                    )?;
                }
                Ok((cols, rows, col_slots))
            });
            match res {
                Ok(triple) => Ok(Some(triple)),
                // Only budget exhaustion (57014 while interrupt.check() is still Ok) falls back
                // quietly; real timeouts, cancellations, store errors, and SQL errors propagate.
                Err(e) if e.sqlstate() == "57014" => self.if_retry_may_help(e).map(|()| None),
                Err(e) => Err(e),
            }
        })?;
        let Some((mut cols, mut rows, mut col_slots)) = page_res else {
            return Ok(None);
        };

        let width = cols.len().saturating_sub(plan.hidden.len());
        if !plan.hidden.is_empty() {
            cols.truncate(width);
            rows.iter_mut().for_each(|row| row.truncate(width));
            col_slots.retain(|&(col_idx, _)| col_idx < width);
        }

        // Apply OFFSET & LIMIT.
        if off_val > 0 {
            if off_val >= rows.len() {
                rows.clear();
            } else {
                rows.drain(0..off_val);
            }
        }
        rows.truncate(lim);

        // 2. Skip the aggregate scan when count(*) is already known from an exhausted page, or on
        // LIMIT 0 with no WHERE that could error.
        let page_only = (lim == 0 && all_count_star && sel.where_clause.is_none())
            || (all_count_star && rows.len() < lim);
        if page_only {
            #[cfg(test)]
            WINDOW_LIMIT_HITS.set({
                let (po, pa) = WINDOW_LIMIT_HITS.get();
                (po + 1, pa)
            });
            let total = Value::Int64(off_val.saturating_add(rows.len()) as i64);
            for &(col_idx, _) in &col_slots {
                cols[col_idx].data_type = DataType::Int8;
                for row in &mut rows {
                    row[col_idx] = total.clone();
                }
            }
            return Ok(Some(QueryResult::rows(cols, rows)));
        }

        #[cfg(test)]
        BETWEEN_WINDOW_READS.with_borrow_mut(|hook| {
            if let Some(f) = hook.as_mut() {
                f();
            }
        });

        self.interrupt.check()?;

        // 3. Plan and run the streaming aggregate on the same pinned snapshot.
        let agg_sel = SelectStmt {
            distinct: false,
            distinct_on: Vec::new(),
            projection: agg_items,
            from: vec![sel.from[0].clone()],
            joins: Vec::new(),
            where_clause: sel.where_clause.clone(),
            group_by: Vec::new(),
            group_by_distinct: false,
            having: None,
        };
        let Some((agg, reads)) = self.plan_streaming_agg(&agg_sel, &[], params, ctes, true)? else {
            return Ok(None);
        };
        let Some((agg_cols, mut agg_rows)) =
            self.run_streaming_agg(&agg, reads, params, ctes, None)?
        else {
            return Ok(None);
        };
        #[cfg(test)]
        WINDOW_LIMIT_HITS.set({
            let (po, pa) = WINDOW_LIMIT_HITS.get();
            (po, pa + 1)
        });
        let agg_vals = agg_rows
            .pop()
            .unwrap_or_else(|| vec![Value::Null; win_keys.len()]);
        for &(col_idx, win_idx) in &col_slots {
            cols[col_idx].data_type = agg_cols[win_idx].data_type.clone();
            let val = &agg_vals[win_idx];
            for row in &mut rows {
                row[col_idx] = val.clone();
            }
        }
        Ok(Some(QueryResult::rows(cols, rows)))
    }

    fn all_unique_left_joins(
        &self,
        sel: &SelectStmt,
        first_qual: &str,
        first_table: &TableSchema,
        agg_items: &[SelectItem],
        ctes: &CteMap,
    ) -> SqlResult<bool> {
        let first_bindings = column_bindings(first_table, first_qual);
        let mut all_bindings = first_bindings.clone();
        let mut all_types = column_types(first_table);
        let mut quals = vec![first_qual.to_ascii_lowercase()];

        for join in &sel.joins {
            if join.join_type != JoinType::Left || is_lateral(&join.right) || join.has_using() {
                return Ok(false);
            }
            let Some(on_expr) = &join.on else {
                return Ok(false);
            };
            let Some((right_qual, right_table)) = self.plain_table(&join.right, ctes)? else {
                return Ok(false);
            };
            let right_lower = right_qual.to_ascii_lowercase();
            if quals.contains(&right_lower) {
                return Ok(false);
            }
            let right_bindings = column_bindings(&right_table, right_qual);
            let right_types = column_types(&right_table);
            if !covers_unique_key(
                self,
                on_expr,
                &all_bindings,
                &all_types,
                &right_bindings,
                &right_types,
                &right_table,
                ctes,
            ) {
                return Ok(false);
            }
            all_bindings.extend(right_bindings);
            all_types.extend(right_types);
            quals.push(right_lower);
        }

        if let Some(wc) = &sel.where_clause
            && !expr_only_uses(wc, &first_bindings, &all_bindings)
        {
            return Ok(false);
        }
        for item in agg_items {
            if let SelectItem::Expr {
                expr: Expr::Function { args, .. },
                ..
            } = item
            {
                for arg in args {
                    if !matches!(arg, Expr::Wildcard)
                        && !expr_only_uses(arg, &first_bindings, &all_bindings)
                    {
                        return Ok(false);
                    }
                }
            }
        }
        Ok(true)
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::parser::parse_one;
    use kvist_store::{SimIo, StoreConfig, SystemClock};

    fn new_store() -> KvistStore {
        KvistStore::open_with_io(
            Arc::new(SimIo::new()),
            Arc::new(SimIo::new()),
            Arc::new(SystemClock),
            StoreConfig::default(),
        )
        .unwrap()
    }

    fn exec(s: &mut Session, sql: &str) -> Vec<Vec<Value>> {
        s.execute_sql(sql).unwrap().pop().unwrap().rows
    }

    fn reset_hits() {
        WINDOW_LIMIT_HITS.set((0, 0));
    }

    #[test]
    fn same_snapshot_across_concurrent_commit() {
        let store = new_store();
        let mut s = Session::new(store.clone(), "main");
        s.execute_sql(
            "CREATE TABLE t (id INT PRIMARY KEY, v INT);
             INSERT INTO t SELECT i, i FROM generate_series(1, 2500) i;",
        )
        .unwrap();

        for mode in ["autocommit", "read_committed", "repeatable_read"] {
            let store_clone = store.clone();
            let next_id = match mode {
                "autocommit" => 10_001,
                "read_committed" => 10_002,
                _ => 10_003,
            };
            let before_count = exec(&mut s, "SELECT count(*) FROM t")[0][0].clone();
            let fired = Arc::new(std::sync::atomic::AtomicBool::new(false));
            let fired_c = Arc::clone(&fired);

            BETWEEN_WINDOW_READS.set(Some(Box::new(move || {
                fired_c.store(true, std::sync::atomic::Ordering::SeqCst);
                let mut other = Session::new(store_clone.clone(), "main");
                other
                    .execute_sql(&format!("INSERT INTO t VALUES ({next_id}, {next_id})"))
                    .unwrap();
            })));

            reset_hits();
            let sql = "SELECT id, count(*) OVER () AS total FROM t ORDER BY id LIMIT 5";
            let rows = match mode {
                "autocommit" => exec(&mut s, sql),
                "read_committed" => {
                    s.execute_sql("BEGIN ISOLATION LEVEL READ COMMITTED")
                        .unwrap();
                    let r = exec(&mut s, sql);
                    s.execute_sql("COMMIT").unwrap();
                    r
                }
                _ => {
                    s.execute_sql("BEGIN ISOLATION LEVEL REPEATABLE READ")
                        .unwrap();
                    let r = exec(&mut s, sql);
                    s.execute_sql("COMMIT").unwrap();
                    r
                }
            };
            BETWEEN_WINDOW_READS.set(None);

            assert!(fired.load(std::sync::atomic::Ordering::SeqCst), "{mode}");
            assert_eq!(WINDOW_LIMIT_HITS.get(), (0, 1), "{mode}");
            assert_eq!(rows.len(), 5, "{mode}");
            // Must see the snapshot from before the concurrent commit between page and agg.
            for row in &rows {
                assert_eq!(row[1], before_count, "{mode}");
            }
        }
    }

    #[test]
    fn page_only_skips_count_and_checks_errors() {
        let store = new_store();
        let mut s = Session::new(store.clone(), "main");
        s.execute_sql(
            "CREATE TABLE t (id INT PRIMARY KEY, status TEXT, v INT);
             INSERT INTO t SELECT i, CASE WHEN i <= 15 THEN 'rare' ELSE 'common' END, i
                 FROM generate_series(1, 2500) i;
             CREATE INDEX idx_status_id ON t (status, id);",
        )
        .unwrap();

        // Fewer than limit rows -> page-only shortcut computes offset + rows without count(*).
        reset_hits();
        let rows = exec(
            &mut s,
            "SELECT id, count(*) OVER () FROM t WHERE status = 'rare' ORDER BY id LIMIT 10 OFFSET 10",
        );
        assert_eq!(WINDOW_LIMIT_HITS.get(), (1, 0));
        assert_eq!(rows.len(), 5);
        assert_eq!(rows[0], vec![Value::Int64(11), Value::Int64(15)]);
        assert_eq!(rows[4], vec![Value::Int64(15), Value::Int64(15)]);

        // OFFSET past end -> empty page, no count(*) needed.
        reset_hits();
        let res = s
            .execute_sql(
                "SELECT id, count(*) OVER () AS total FROM t WHERE status = 'rare' ORDER BY id LIMIT 10 OFFSET 50",
            )
            .unwrap();
        assert_eq!(WINDOW_LIMIT_HITS.get(), (1, 0));
        assert!(res[0].rows.is_empty());
        assert_eq!(res[0].columns[1].name, "total");
        assert_eq!(res[0].columns[1].data_type, DataType::Int8);

        // WHERE error on an exhausted page-only scan still fires.
        let err = s
            .execute_sql(
                "SELECT id, count(*) OVER () FROM t WHERE status = 'rare' AND 1 / (id - 12) >= 0 ORDER BY id LIMIT 20",
            )
            .unwrap_err();
        assert_eq!(err.sqlstate(), "22012");

        // WHERE error beyond the returned page still fires during the aggregate scan.
        let err = s
            .execute_sql(
                "SELECT id, count(*) OVER () FROM t WHERE status = 'rare' AND 1 / (id - 12) >= 0 ORDER BY id LIMIT 5",
            )
            .unwrap_err();
        assert_eq!(err.sqlstate(), "22012");

        // Projection error on a skipped row stays off split path and still fires.
        reset_hits();
        let err = s
            .execute_sql("SELECT id, 1 / (id - 500), count(*) OVER () FROM t ORDER BY id LIMIT 5")
            .unwrap_err();
        assert_eq!(WINDOW_LIMIT_HITS.get(), (0, 0));
        assert_eq!(err.sqlstate(), "22012");

        // Non-count(*) aggregate argument error still fires even when OFFSET is past end.
        let err = s
            .execute_sql(
                "SELECT id, sum(1 / (id - 12)) OVER () FROM t WHERE status = 'rare' ORDER BY id LIMIT 10 OFFSET 50",
            )
            .unwrap_err();
        assert_eq!(err.sqlstate(), "22012");
    }

    #[test]
    fn budget_falls_back_on_selective_unindexed_filter() {
        let store = new_store();
        let mut s = Session::new(store.clone(), "main");
        s.execute_sql(
            "CREATE TABLE t (id INT PRIMARY KEY, name TEXT, v INT);
             INSERT INTO t SELECT i,
                 CASE WHEN i > 2985 THEN 'match-' || i ELSE 'other-' || i END,
                 (i * 7919) % 1000
             FROM generate_series(1, 3000) i;",
        )
        .unwrap();

        // Matches are at the very end -> exceeds page budget and falls back cleanly.
        reset_hits();
        let rows = exec(
            &mut s,
            "SELECT id, count(*) OVER () FROM t WHERE name LIKE 'match-%' ORDER BY id LIMIT 5",
        );
        assert_eq!(WINDOW_LIMIT_HITS.get(), (0, 0));
        assert_eq!(rows.len(), 5);
        assert_eq!(rows[0], vec![Value::Int64(2986), Value::Int64(15)]);

        // Unindexed ORDER BY -> exceeds scan/row budget and falls back cleanly.
        reset_hits();
        let rows = exec(
            &mut s,
            "SELECT id, v, count(*) OVER () FROM t ORDER BY v, id LIMIT 5",
        );
        assert_eq!(WINDOW_LIMIT_HITS.get(), (0, 0));
        assert_eq!(rows.len(), 5);
        assert_eq!(rows[0][2], Value::Int64(3000));
    }

    #[test]
    fn unique_left_join_and_serializable_and_prepared() {
        let store = new_store();
        let mut s = Session::new(store.clone(), "main");
        s.execute_sql(
            "CREATE TABLE u (id INT PRIMARY KEY, code TEXT UNIQUE, name TEXT);
             INSERT INTO u SELECT i, 'u' || i, 'user-' || i FROM generate_series(1, 100) i;
             CREATE TABLE t (id INT PRIMARY KEY, user_id INT, status TEXT, v INT);
             INSERT INTO t SELECT i, CASE WHEN i % 10 = 0 THEN NULL ELSE (i % 100) + 1 END,
                 CASE WHEN i % 3 = 0 THEN 'open' ELSE 'closed' END, i % 50
             FROM generate_series(1, 2500) i;",
        )
        .unwrap();

        // LEFT JOIN on PK uses split path.
        reset_hits();
        let left_new = exec(
            &mut s,
            "SELECT t.id, u.name, count(*) OVER () AS total
             FROM t LEFT JOIN u ON u.id = t.user_id ORDER BY t.id LIMIT 5",
        );
        assert_eq!(WINDOW_LIMIT_HITS.get(), (0, 1));
        DISABLE_WINDOW_LIMIT.set(true);
        let left_old = exec(
            &mut s,
            "SELECT t.id, u.name, count(*) OVER () AS total
             FROM t LEFT JOIN u ON u.id = t.user_id ORDER BY t.id LIMIT 5",
        );
        DISABLE_WINDOW_LIMIT.set(false);
        assert_eq!(left_new, left_old);

        // INNER JOIN stays off split path (handled by single pass + WindowColumn::Constant).
        reset_hits();
        let _ = exec(
            &mut s,
            "SELECT t.id, u.name, count(*) OVER () AS total
             FROM t JOIN u ON u.id = t.user_id ORDER BY t.id LIMIT 5",
        );
        assert_eq!(WINDOW_LIMIT_HITS.get(), (0, 0));

        // DISTINCT, DISTINCT ON, GROUP BY, FOR UPDATE, and volatile WHERE stay off split path.
        reset_hits();
        let dist = exec(
            &mut s,
            "SELECT DISTINCT status, count(*) OVER () FROM t ORDER BY status LIMIT 2",
        );
        assert_eq!(WINDOW_LIMIT_HITS.get(), (0, 0));
        assert_eq!(dist.len(), 2);
        assert_eq!(dist[0][1], Value::Int64(2500));

        reset_hits();
        let grp = exec(
            &mut s,
            "SELECT status, count(*), count(*) OVER () FROM t GROUP BY status ORDER BY status LIMIT 2",
        );
        assert_eq!(WINDOW_LIMIT_HITS.get(), (0, 0));
        assert_eq!(grp.len(), 2);
        assert_eq!(grp[0][2], Value::Int64(2));

        let lock_err = s
            .execute_sql("SELECT id, count(*) OVER () FROM t ORDER BY id LIMIT 5 FOR UPDATE")
            .unwrap_err();
        assert_eq!(lock_err.sqlstate(), "0A000");

        s.execute_sql("CREATE SEQUENCE seq_wh").unwrap();
        reset_hits();
        let _ = exec(
            &mut s,
            "SELECT id, count(*) OVER () FROM t WHERE id <= 20 AND nextval('seq_wh') > 0 ORDER BY id LIMIT 5",
        );
        assert_eq!(WINDOW_LIMIT_HITS.get(), (0, 0));
        assert_eq!(
            exec(&mut s, "SELECT last_value FROM seq_wh")[0][0],
            Value::Int64(20)
        );

        // Prepared statement with parameters in WHERE, LIMIT, OFFSET.
        reset_hits();
        let stmt = parse_one(
            "SELECT id, count(*) OVER () AS total, sum(v) OVER () AS s
             FROM t WHERE status = $1 ORDER BY id LIMIT $2 OFFSET $3",
        )
        .unwrap();
        let res = s
            .execute_stmt(
                &stmt,
                &[
                    Value::Text("open".into()),
                    Value::Int64(5),
                    Value::Int64(10),
                ],
            )
            .unwrap();
        assert_eq!(WINDOW_LIMIT_HITS.get(), (0, 1));
        assert_eq!(res.columns[1].name, "total");
        assert_eq!(res.columns[1].data_type, DataType::Int8);
        assert_eq!(res.columns[2].name, "s");
        assert_eq!(res.columns[2].data_type, DataType::Int8);
        assert_eq!(res.rows.len(), 5);

        // SERIALIZABLE records full table read and detects concurrent insert conflict.
        let mut s1 = Session::new(store.clone(), "main");
        let mut s2 = Session::new(store.clone(), "main");
        s1.execute_sql("CREATE TABLE log (x INT)").unwrap();
        reset_hits();
        s1.execute_sql(
            "BEGIN ISOLATION LEVEL SERIALIZABLE;
             SELECT id, count(*) OVER () FROM t ORDER BY id LIMIT 5;",
        )
        .unwrap();
        assert_eq!(WINDOW_LIMIT_HITS.get(), (0, 1));
        s2.execute_sql("INSERT INTO t VALUES (9999, 1, 'open', 1)")
            .unwrap();
        s1.execute_sql("INSERT INTO log VALUES (1)").unwrap();
        let commit_err = s1.execute_sql("COMMIT").unwrap_err();
        assert_eq!(commit_err.sqlstate(), "40001");

        // Transaction with uncommitted writes + savepoints sees consistent page & total.
        let mut s_tx = Session::new(store.clone(), "main");
        s_tx.execute_sql("BEGIN").unwrap();
        s_tx.execute_sql("INSERT INTO t VALUES (2501, 1, 'open', 5)")
            .unwrap();
        s_tx.execute_sql("SAVEPOINT sp1").unwrap();
        s_tx.execute_sql("DELETE FROM t WHERE id = 1").unwrap();
        reset_hits();
        let tx_rows = exec(
            &mut s_tx,
            "SELECT id, count(*) OVER () FROM t ORDER BY id LIMIT 3",
        );
        assert_eq!(WINDOW_LIMIT_HITS.get(), (0, 1));
        assert_eq!(tx_rows[0][0], Value::Int64(2));
        let cnt_after_del = tx_rows[0][1].clone();
        s_tx.execute_sql("ROLLBACK TO SAVEPOINT sp1").unwrap();
        reset_hits();
        let tx_rows2 = exec(
            &mut s_tx,
            "SELECT id, count(*) OVER () FROM t ORDER BY id LIMIT 3",
        );
        assert_eq!(WINDOW_LIMIT_HITS.get(), (0, 1));
        assert_eq!(tx_rows2[0][0], Value::Int64(1));
        assert_ne!(tx_rows2[0][1], cnt_after_del);
        s_tx.execute_sql("ROLLBACK").unwrap();

        // kvist.as_of_commit sees the pinned commit for both page and total.
        let pin = exec(&mut s, "SELECT kvist_current_commit()")[0][0].to_pg_text();
        let before = exec(&mut s, "SELECT count(*) FROM t")[0][0].clone();
        s.execute_sql("INSERT INTO t VALUES (2502, 1, 'open', 5)")
            .unwrap();
        s.execute_sql(&format!("SET kvist.as_of_commit = {pin}"))
            .unwrap();
        reset_hits();
        let pinned_rows = exec(
            &mut s,
            "SELECT id, count(*) OVER () FROM t ORDER BY id DESC LIMIT 3",
        );
        assert_eq!(WINDOW_LIMIT_HITS.get(), (0, 1));
        assert_ne!(pinned_rows[0][0], Value::Int64(2502));
        assert_eq!(pinned_rows[0][1], before);
        s.execute_sql("SET kvist.as_of_commit = 'latest'").unwrap();
    }

    #[test]
    fn random_queries_match_old_path() {
        let store = new_store();
        let mut s = Session::new(store.clone(), "main");
        s.execute_sql(
            "CREATE TABLE u (id INT PRIMARY KEY, label TEXT);
             INSERT INTO u SELECT i, 'lbl-' || i FROM generate_series(1, 50) i;
             CREATE TABLE t (
                 id INT PRIMARY KEY,
                 uid INT,
                 cat INT,
                 ts INT,
                 val INT,
                 note TEXT
             );
             INSERT INTO t SELECT i,
                 CASE WHEN i % 7 = 0 THEN NULL ELSE (i % 50) + 1 END,
                 i % 8,
                 ((i::BIGINT * 1103515245 + 12345) % 500)::INT,
                 CASE WHEN i % 11 = 0 THEN NULL ELSE (i * 37) % 100 END,
                 CASE WHEN i % 13 = 0 THEN NULL ELSE 'n-' || (i % 20) END
             FROM generate_series(1, 2400) i;
             CREATE INDEX idx_cat_ts ON t (cat, ts);",
        )
        .unwrap();

        let mut seed: u64 = 0x5eed_cafe_1234_5678;
        let mut next = || -> usize {
            seed = seed.wrapping_mul(6364136223846793005).wrapping_add(1);
            (seed >> 33) as usize
        };

        let mut total_hits = 0usize;
        let mut page_only_hits = 0usize;
        const QUERIES: usize = 80;
        for q in 0..QUERIES {
            let use_left_join = next().is_multiple_of(4);
            let cols = match next() % 4 {
                0 => "t.id, count(*) OVER () AS total",
                1 => "t.*, count(*) OVER () AS total",
                2 => "t.id, t.cat, count(*) OVER (), sum(t.val) OVER ()",
                _ if use_left_join => "t.id, u.label, count(*) OVER () AS total",
                _ => "t.id, t.note, count(*) OVER (), min(t.val) OVER (), max(t.ts) OVER ()",
            };
            let from = if use_left_join {
                "FROM t LEFT JOIN u ON u.id = t.uid"
            } else {
                "FROM t"
            };
            let wh = match next() % 5 {
                0 => String::new(),
                1 => format!("WHERE t.cat = {}", next() % 8),
                2 => format!("WHERE t.id <= {}", 5 + (next() % 40)),
                3 => format!("WHERE t.cat = {} AND t.val IS NOT NULL", next() % 8),
                _ => "WHERE t.id < 0".into(),
            };
            let ord = match next() % 4 {
                0 => "ORDER BY t.id ASC",
                1 => "ORDER BY t.id DESC",
                2 => "ORDER BY t.cat, t.ts DESC, t.id",
                _ => "ORDER BY t.ts, t.id",
            };
            let lim = match next() % 5 {
                0 => 0,
                1 => 1,
                2 => 5,
                3 => 15,
                _ => 25,
            };
            let off = match next() % 4 {
                0 => 0,
                1 => 3,
                2 => 20,
                _ => 60,
            };
            let sql = format!("SELECT {cols} {from} {wh} {ord} LIMIT {lim} OFFSET {off}");

            reset_hits();
            let got = s.execute_sql(&sql).unwrap().pop().unwrap();
            let (po, pa) = WINDOW_LIMIT_HITS.get();
            page_only_hits += po;
            total_hits += po + pa;

            DISABLE_WINDOW_LIMIT.set(true);
            let want = s.execute_sql(&sql).unwrap().pop().unwrap();
            DISABLE_WINDOW_LIMIT.set(false);

            assert_eq!(got.columns, want.columns, "columns mismatch on #{q}: {sql}");
            assert_eq!(got.rows, want.rows, "rows mismatch on #{q}: {sql}");
        }
        assert!(
            total_hits >= QUERIES / 2,
            "expected split path to run on at least half of queries, got {total_hits}/{QUERIES}"
        );
        assert!(
            page_only_hits >= 5,
            "expected page-only path to run several times, got {page_only_hits}"
        );
    }

    #[test]
    fn subqueries_in_where_stay_off_split_path() {
        let store = new_store();
        let mut s = Session::new(store.clone(), "main");
        s.execute_sql(
            "CREATE TABLE t (id INT PRIMARY KEY, k INT);
             INSERT INTO t SELECT i, i FROM generate_series(1, 3000) i;
             CREATE TABLE s (id INT PRIMARY KEY, k INT);
             INSERT INTO s SELECT i, i FROM generate_series(1, 3000) i;",
        )
        .unwrap();

        // Matches live at the tail so a budgeted page read would hit budget and poison early_error
        // or hash_exists if subqueries were allowed on the split path.
        for sql in [
            "SELECT id, count(*) OVER () FROM t WHERE k IN (SELECT k FROM s WHERE id > 2990) ORDER BY id LIMIT 5",
            "SELECT id, count(*) OVER () FROM t WHERE EXISTS (SELECT 1 FROM s WHERE s.k = t.k AND s.id > 2990) ORDER BY id LIMIT 5",
            "SELECT id, count(*) OVER () FROM t WHERE k >= (SELECT max(k) - 5 FROM s) ORDER BY id LIMIT 5",
        ] {
            reset_hits();
            super::subquery::FOLDED.set(0);
            let got = s.execute_sql(sql).unwrap().pop().unwrap();
            let folded_new = super::subquery::FOLDED.get();
            assert_eq!(WINDOW_LIMIT_HITS.get(), (0, 0), "{sql}");

            DISABLE_WINDOW_LIMIT.set(true);
            super::subquery::FOLDED.set(0);
            let want = s.execute_sql(sql).unwrap().pop().unwrap();
            let folded_old = super::subquery::FOLDED.get();
            DISABLE_WINDOW_LIMIT.set(false);

            assert_eq!(got.columns, want.columns, "{sql}");
            assert_eq!(got.rows, want.rows, "{sql}");
            assert!(
                folded_new <= folded_old,
                "{sql}: new folded {folded_new} > old {folded_old}"
            );
        }
    }

    #[test]
    fn left_join_unique_guards_types_deferrable_partial_and_nulls() {
        let store = new_store();
        let mut s = Session::new(store.clone(), "main");
        s.execute_sql(
            "CREATE TABLE t (id INT PRIMARY KEY, fk_f8 FLOAT8, fk_i INT, fk_txt TEXT);
             INSERT INTO t SELECT i,
                 CASE WHEN i = 1 THEN 9007199254740992::FLOAT8 ELSE i::FLOAT8 END,
                 (i % 50) + 1,
                 CASE WHEN i % 5 = 0 THEN NULL ELSE 'k' || (i % 50) END
             FROM generate_series(1, 2500) i;
             CREATE TABLE u_big (id BIGINT PRIMARY KEY, name TEXT);
             INSERT INTO u_big VALUES (9007199254740992, 'a'), (9007199254740993, 'b');
             CREATE TABLE u_def_pk (id INT PRIMARY KEY DEFERRABLE INITIALLY DEFERRED, name TEXT);
             INSERT INTO u_def_pk SELECT i, 'u' || i FROM generate_series(1, 50) i;
             CREATE TABLE u_def_uq (id INT PRIMARY KEY, k INT UNIQUE DEFERRABLE INITIALLY DEFERRED);
             INSERT INTO u_def_uq SELECT i, i FROM generate_series(1, 50) i;
             CREATE TABLE u_part (id INT PRIMARY KEY, k INT, active BOOL);
             CREATE UNIQUE INDEX u_part_k ON u_part (k) WHERE active;
             INSERT INTO u_part SELECT i, i, true FROM generate_series(1, 50) i;
             INSERT INTO u_part VALUES (101, 1, false), (102, 1, false);
             CREATE TABLE u_nnd (id INT PRIMARY KEY, code TEXT UNIQUE NULLS NOT DISTINCT);
             INSERT INTO u_nnd VALUES (1, NULL);
             INSERT INTO u_nnd SELECT i + 1, 'k' || i FROM generate_series(1, 49) i;",
        )
        .unwrap();

        // Cross-type INT8 PK vs FLOAT8: 9007199254740992::FLOAT8 equals both 9007199254740992 and
        // 9007199254740993 as floats -> total is 2501, not 2500.
        let sql_f8 = "SELECT t.id, u_big.name, count(*) OVER () FROM t LEFT JOIN u_big ON u_big.id = t.fk_f8 ORDER BY t.id, u_big.name LIMIT 5";
        reset_hits();
        let got = exec(&mut s, sql_f8);
        assert_eq!(WINDOW_LIMIT_HITS.get(), (0, 0));
        assert_eq!(got[0][2], Value::Int64(2501));

        // Partial unique index allows duplicates outside predicate -> must stay off split path.
        let sql_part = "SELECT t.id, u_part.id, count(*) OVER () FROM t LEFT JOIN u_part ON u_part.k = t.fk_i ORDER BY t.id, u_part.id LIMIT 5";
        reset_hits();
        let got = exec(&mut s, sql_part);
        assert_eq!(WINDOW_LIMIT_HITS.get(), (0, 0));
        DISABLE_WINDOW_LIMIT.set(true);
        let want = exec(&mut s, sql_part);
        DISABLE_WINDOW_LIMIT.set(false);
        assert_eq!(got, want);
        assert_eq!(got[0][2], Value::Int64(2600));

        // DEFERRABLE PK and DEFERRABLE UNIQUE can hold duplicates inside a transaction.
        s.execute_sql("BEGIN").unwrap();
        s.execute_sql(
            "INSERT INTO u_def_pk VALUES (1, 'dup'); INSERT INTO u_def_uq VALUES (101, 1);",
        )
        .unwrap();
        for sql in [
            "SELECT t.id, u_def_pk.name, count(*) OVER () FROM t LEFT JOIN u_def_pk ON u_def_pk.id = t.fk_i ORDER BY t.id, u_def_pk.name LIMIT 5",
            "SELECT t.id, u_def_uq.id, count(*) OVER () FROM t LEFT JOIN u_def_uq ON u_def_uq.k = t.fk_i ORDER BY t.id, u_def_uq.id LIMIT 5",
        ] {
            reset_hits();
            let got = exec(&mut s, sql);
            assert_eq!(WINDOW_LIMIT_HITS.get(), (0, 0), "{sql}");
            DISABLE_WINDOW_LIMIT.set(true);
            let want = exec(&mut s, sql);
            DISABLE_WINDOW_LIMIT.set(false);
            assert_eq!(got, want, "{sql}");
            assert_eq!(got[0][2], Value::Int64(2550), "{sql}");
        }
        s.execute_sql("ROLLBACK").unwrap();

        // NULLS NOT DISTINCT: `=` never matches NULL, non-NULLs are unique -> matches old path.
        let sql_nnd = "SELECT t.id, u_nnd.id, count(*) OVER () FROM t LEFT JOIN u_nnd ON u_nnd.code = t.fk_txt ORDER BY t.id LIMIT 5";
        reset_hits();
        let got = exec(&mut s, sql_nnd);
        assert_eq!(WINDOW_LIMIT_HITS.get(), (0, 1));
        DISABLE_WINDOW_LIMIT.set(true);
        let want = exec(&mut s, sql_nnd);
        DISABLE_WINDOW_LIMIT.set(false);
        assert_eq!(got, want);

        // Unique FLOAT8 and NUMERIC keys: current Kvist rejects -0.0/NaN/1.00 duplicates, and
        // has_exact_eq also leaves float/numeric keys off the split path (legacy old_keys safety).
        s.execute_sql(
            "CREATE TABLE u_f8 (k FLOAT8 UNIQUE, name TEXT);
             INSERT INTO u_f8 VALUES (0.0, 'z'), ('NaN'::FLOAT8, 'n');
             CREATE TABLE u_num (k NUMERIC UNIQUE, name TEXT);
             INSERT INTO u_num VALUES (1.0, 'one'), ('NaN'::NUMERIC, 'n');
             ALTER TABLE t ADD COLUMN fk_num NUMERIC;
             UPDATE t SET fk_num = 1.00 WHERE id = 1;",
        )
        .unwrap();
        assert_eq!(
            s.execute_sql("INSERT INTO u_f8 VALUES (-0.0, 'negz')")
                .unwrap_err()
                .sqlstate(),
            "23505"
        );
        assert_eq!(
            s.execute_sql("INSERT INTO u_f8 VALUES ('NaN'::FLOAT8, 'n2')")
                .unwrap_err()
                .sqlstate(),
            "23505"
        );
        assert_eq!(
            s.execute_sql("INSERT INTO u_num VALUES (1.00, 'one2')")
                .unwrap_err()
                .sqlstate(),
            "23505"
        );
        assert_eq!(
            s.execute_sql("INSERT INTO u_num VALUES ('NaN'::NUMERIC, 'n2')")
                .unwrap_err()
                .sqlstate(),
            "23505"
        );
        for sql in [
            "SELECT t.id, u_f8.name, count(*) OVER () FROM t LEFT JOIN u_f8 ON u_f8.k = t.fk_f8 ORDER BY t.id LIMIT 3",
            "SELECT t.id, u_num.name, count(*) OVER () FROM t LEFT JOIN u_num ON u_num.k = t.fk_num ORDER BY t.id LIMIT 3",
        ] {
            reset_hits();
            let got = exec(&mut s, sql);
            assert_eq!(WINDOW_LIMIT_HITS.get(), (0, 0), "{sql}");
            DISABLE_WINDOW_LIMIT.set(true);
            let want = exec(&mut s, sql);
            DISABLE_WINDOW_LIMIT.set(false);
            assert_eq!(got, want, "{sql}");
        }
    }

    #[test]
    fn order_by_window_alias_and_positions_match_old_path() {
        let store = new_store();
        let mut s = Session::new(store.clone(), "main");
        s.execute_sql(
            "CREATE TABLE t (id INT PRIMARY KEY, v INT);
             INSERT INTO t SELECT i, CASE WHEN i % 10 = 0 THEN NULL ELSE (i * 37) % 100 END
                 FROM generate_series(1, 2500) i;",
        )
        .unwrap();

        for sql in [
            "SELECT id, count(*) OVER () AS v FROM t ORDER BY v, id LIMIT 5",
            "SELECT id, count(*) OVER () AS v FROM t ORDER BY 2, id LIMIT 5",
            "SELECT *, count(*) OVER () AS v FROM t ORDER BY v, id LIMIT 5",
            "SELECT id, count(*) OVER () AS v FROM t ORDER BY v + 1, id LIMIT 5",
            "SELECT id, count(*) OVER () AS v FROM t ORDER BY coalesce(v, 0), id LIMIT 5",
            "SELECT id, count(*) OVER () AS v FROM t ORDER BY (v IS NULL), id LIMIT 5",
        ] {
            let got = s.execute_sql(sql).unwrap().pop().unwrap();
            DISABLE_WINDOW_LIMIT.set(true);
            let want = s.execute_sql(sql).unwrap().pop().unwrap();
            DISABLE_WINDOW_LIMIT.set(false);
            assert_eq!(got.columns, want.columns, "{sql}");
            assert_eq!(got.rows, want.rows, "{sql}");
        }
    }

    #[test]
    fn page_errors_and_cancel_and_table_as_of() {
        let store = new_store();
        let mut s = Session::new(store.clone(), "main");
        s.execute_sql(
            "CREATE TABLE u (id INT PRIMARY KEY, name TEXT);
             INSERT INTO u SELECT i, 'u' || i FROM generate_series(1, 100) i;
             CREATE TABLE t (id INT PRIMARY KEY, uid INT);
             INSERT INTO t SELECT i, (i % 100) + 1 FROM generate_series(1, 2500) i;",
        )
        .unwrap();

        // Uniform table-level AS OF hits the split path; mixed now+then stays off it.
        std::thread::sleep(std::time::Duration::from_millis(20));
        let before = exec(&mut s, "SELECT now()")[0][0].to_pg_text();
        std::thread::sleep(std::time::Duration::from_millis(20));
        s.execute_sql("INSERT INTO t SELECT i, 1 FROM generate_series(2501, 2520) i; UPDATE u SET name = 'new' WHERE id = 1;")
            .unwrap();
        for (sql, expect_hit) in [
            (
                format!(
                    "SELECT id, count(*) OVER () FROM t AS OF '{before}' ORDER BY id DESC LIMIT 3"
                ),
                true,
            ),
            (
                format!(
                    "SELECT t.id, u.name, count(*) OVER () FROM t LEFT JOIN u AS OF '{before}' u ON u.id = t.uid ORDER BY t.id LIMIT 3"
                ),
                false,
            ),
        ] {
            reset_hits();
            let got = s.execute_sql(&sql).unwrap().pop().unwrap();
            if expect_hit {
                assert_ne!(WINDOW_LIMIT_HITS.get(), (0, 0), "{sql}");
            } else {
                assert_eq!(WINDOW_LIMIT_HITS.get(), (0, 0), "{sql}");
            }
            DISABLE_WINDOW_LIMIT.set(true);
            let want = s.execute_sql(&sql).unwrap().pop().unwrap();
            DISABLE_WINDOW_LIMIT.set(false);
            assert_eq!(got.columns, want.columns, "{sql}");
            assert_eq!(got.rows, want.rows, "{sql}");
        }

        // Page WHERE error propagates directly without falling back to a full scan.
        super::subquery::FOLDED.set(0);
        let err = s
            .execute_sql(
                "SELECT id, count(*) OVER () FROM t WHERE 1 / (id - 3) >= 0 ORDER BY id LIMIT 5",
            )
            .unwrap_err();
        assert_eq!(err.sqlstate(), "22012");
        assert_eq!(super::subquery::FOLDED.get(), 0);

        // Real statement cancellation stops the statement with 57014 instead of falling back.
        let intr = s.interrupt();
        let cancel_handle = Arc::clone(&intr);
        let fired = Arc::new(std::sync::atomic::AtomicBool::new(false));
        let fired_c = Arc::clone(&fired);
        BETWEEN_WINDOW_READS.set(Some(Box::new(move || {
            fired_c.store(true, std::sync::atomic::Ordering::SeqCst);
            cancel_handle.cancel();
        })));
        let err = s
            .execute_sql("SELECT id, count(*) OVER () FROM t ORDER BY id LIMIT 5")
            .unwrap_err();
        BETWEEN_WINDOW_READS.set(None);
        assert!(fired.load(std::sync::atomic::Ordering::SeqCst));
        assert_eq!(err.sqlstate(), "57014");
    }
}
