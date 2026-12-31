//! Index group-skip execution for "newest row(s) per group" queries:
//! `SELECT ... FROM (SELECT ..., row_number() OVER (PARTITION BY P ORDER BY O) rn FROM t [WHERE ...]) s WHERE rn = 1 | rn <= k [AND ...] [ORDER BY ...] [LIMIT ...]`.
//!
//! Uses the shared [`super::group_skip`] index walker to jump from group to group in O(log N),
//! keeping only the top `k` matching rows per group instead of reading and sorting the whole table.

use super::group_skip::{GroupSkipOutcome, GroupSkipSpec, OuterGroupOrder};
use super::group_topk::GroupTopKSpec;
use super::select::{
    Bindings, check_unambiguous, collect_windows, column_of, item_name, placeholder,
};
use super::topk::MAX_TOPK_CAP;
use super::window_order_limit::{
    const_i64, is_infallible_pred, is_infallible_value_expr, is_pure_tree, table_col,
};
use super::windows::{InputRows, WindowColumn};
use super::*;
use crate::interrupt::with_budget;

/// Maximum per-group rank bound `k` handled by the group-skip fast path.
const MAX_PER_GROUP: usize = 100;

#[cfg(test)]
thread_local! {
    /// Counts executions of the group-skip top-N per partition fast path.
    pub(crate) static WINDOW_TOPN_HITS: Cell<usize> = const { Cell::new(0) };
    /// Forces the fast path off so tests can compare against the general path.
    pub(crate) static DISABLE_WINDOW_TOPN: Cell<bool> = const { Cell::new(false) };
    /// Optional test hook invoked inside the budgeted group-skip block.
    pub(crate) static BEFORE_WINDOW_TOPN_SCAN: RefCell<Option<Box<dyn FnMut()>>> = const { RefCell::new(None) };
}

/// True if `expr` references the `rn` output column of the inner subquery.
fn is_rn_ref(expr: &Expr, rn_name: &str, sub_alias: Option<&str>) -> bool {
    match expr {
        Expr::Identifier(n) => n.eq_ignore_ascii_case(rn_name),
        Expr::CompoundIdent(parts) => match parts.as_slice() {
            [q, n] => {
                n.eq_ignore_ascii_case(rn_name)
                    && sub_alias.is_some_and(|a| a.eq_ignore_ascii_case(q))
            }
            _ => false,
        },
        _ => false,
    }
}

/// Extract an upper bound `k` (`1 <= k <= MAX_PER_GROUP`) from a single conjunct on `rn`.
/// Returns `Some((k, exact_bound_only))` where `exact_bound_only` is true when the conjunct is
/// completely satisfied by `1 <= rn <= k` (so it does not need re-filtering in `extra_outer_where`).
fn extract_rn_bound(
    cond: &Expr,
    rn_name: &str,
    sub_alias: Option<&str>,
    params: &[Value],
) -> Option<(usize, bool)> {
    let Expr::Binary { left, op, right } = cond else {
        return None;
    };
    let check = |col: &Expr, op: BinaryOp, val: &Expr| -> Option<(usize, bool)> {
        if !is_rn_ref(col, rn_name, sub_alias) {
            return None;
        }
        let n = const_i64(val, params)?;
        match op {
            BinaryOp::Eq if n == 1 => Some((1, true)),
            BinaryOp::Eq if n > 1 && n <= MAX_PER_GROUP as i64 => Some((n as usize, false)),
            BinaryOp::Lte if n >= 1 && n <= MAX_PER_GROUP as i64 => Some((n as usize, true)),
            BinaryOp::Lt if n >= 2 && n <= (MAX_PER_GROUP as i64) + 1 => {
                Some(((n - 1) as usize, true))
            }
            _ => None,
        }
    };
    let flipped = match op {
        BinaryOp::Eq => Some(BinaryOp::Eq),
        BinaryOp::Lte => Some(BinaryOp::Gte),
        BinaryOp::Lt => Some(BinaryOp::Gt),
        BinaryOp::Gte => Some(BinaryOp::Lte),
        BinaryOp::Gt => Some(BinaryOp::Lt),
        _ => None,
    };
    check(left, *op, right).or_else(|| {
        let fop = flipped?;
        check(right, fop, left)
    })
}

/// Output column names and underlying table column (when a plain column pass-through) produced by
/// `inner_sel.projection`, applying subquery `col_aliases`.
fn describe_inner_outputs(
    inner_sel: &SelectStmt,
    table: &TableSchema,
    alias: Option<&str>,
    rn_item_idx: usize,
    col_aliases: &[String],
) -> Option<(Vec<String>, Vec<Option<usize>>, usize)> {
    let mut names = Vec::new();
    let mut table_cols = Vec::new();
    let mut rn_out_idx = None;
    for (idx, item) in inner_sel.projection.iter().enumerate() {
        match item {
            SelectItem::Wildcard => {
                for (ci, col) in table.columns.iter().enumerate() {
                    names.push(col.name.clone());
                    table_cols.push(Some(ci));
                }
            }
            SelectItem::QualifiedWildcard(q) => {
                let qual = alias.unwrap_or(&table.name);
                if !q.eq_ignore_ascii_case(qual) {
                    return None;
                }
                for (ci, col) in table.columns.iter().enumerate() {
                    names.push(col.name.clone());
                    table_cols.push(Some(ci));
                }
            }
            SelectItem::Expr { expr, .. } => {
                if idx == rn_item_idx {
                    rn_out_idx = Some(names.len());
                    names.push(item_name(item)?);
                    table_cols.push(None);
                } else {
                    names.push(item_name(item)?);
                    table_cols.push(table_col(expr, table, alias));
                }
            }
        }
    }
    for (name, calias) in names.iter_mut().zip(col_aliases) {
        name.clone_from(calias);
    }
    Some((names, table_cols, rn_out_idx?))
}

impl Session {
    /// Dispatch all window query fast paths in one out-of-line frame so `exec_query_body` stays
    /// small on recursive queries.
    #[inline(never)]
    #[allow(clippy::too_many_arguments)]
    pub(super) fn try_exec_window_fast_paths(
        &self,
        body: &SetExpr,
        plan: &OutputPlan,
        order_by: &[OrderByExpr],
        scan_order: &[OrderByExpr],
        enum_keys: &[Option<EnumType>],
        lim_off: (Option<usize>, usize),
        limit_hint: Option<usize>,
        params: &[Value],
        ctes: &CteMap,
    ) -> SqlResult<Option<QueryResult>> {
        if !plan.distinct_on.is_empty() {
            return self
                .try_exec_distinct_on(body, plan, order_by, enum_keys, lim_off, params, ctes);
        }
        if let Some(res) = self.try_exec_window_limit(
            body, plan, order_by, scan_order, enum_keys, lim_off, limit_hint, params, ctes,
        )? {
            return Ok(Some(res));
        }
        if let Some(res) = self.try_exec_ordered_window_limit(
            body, plan, order_by, scan_order, enum_keys, lim_off, limit_hint, params, ctes,
        )? {
            return Ok(Some(res));
        }
        self.try_exec_window_topn(
            body, plan, order_by, scan_order, enum_keys, lim_off, limit_hint, params, ctes,
        )
    }

    /// Try executing a "newest row(s) per group" query via index group-skipping.
    /// Returns `Ok(None)` to fall back to the general path.
    #[inline(never)]
    #[allow(clippy::too_many_arguments)]
    pub(super) fn try_exec_window_topn(
        &self,
        body: &SetExpr,
        plan: &OutputPlan,
        order_by: &[OrderByExpr],
        scan_order: &[OrderByExpr],
        enum_keys: &[Option<EnumType>],
        (lim_val, off_val): (Option<usize>, usize),
        _limit_hint: Option<usize>,
        params: &[Value],
        ctes: &CteMap,
    ) -> SqlResult<Option<QueryResult>> {
        #[cfg(test)]
        if DISABLE_WINDOW_TOPN.get() {
            return Ok(None);
        }
        let SetExpr::Select(outer_sel) = body else {
            return Ok(None);
        };
        if !(self.in_statement || self.tx.is_some())
            || !self.outer().is_empty()
            || self.is_historical_read()
            || self.is_tracking_reads()
            || self.needs_ctid.get()
            || self.read_all_columns.get()
            || outer_sel.distinct
            || !outer_sel.distinct_on.is_empty()
            || !outer_sel.group_by.is_empty()
            || outer_sel.having.is_some()
            || has_aggregates(outer_sel)
            || outer_sel.from.len() != 1
            || !outer_sel.joins.is_empty()
            || outer_sel.where_clause.is_none()
        {
            return Ok(None);
        }

        let TableFactor::Subquery {
            query: inner_q,
            alias: sub_alias,
            col_aliases,
            ..
        } = &outer_sel.from[0]
        else {
            return Ok(None);
        };
        if !inner_q.with.is_empty()
            || inner_q.locking.is_some()
            || inner_q.limit.is_some()
            || inner_q.offset.is_some()
            || !inner_q.order_by.is_empty()
        {
            return Ok(None);
        }
        let SetExpr::Select(inner_sel) = &inner_q.body else {
            return Ok(None);
        };
        if inner_sel.distinct
            || !inner_sel.distinct_on.is_empty()
            || !inner_sel.group_by.is_empty()
            || inner_sel.having.is_some()
            || has_aggregates(inner_sel)
            || inner_sel.from.len() != 1
            || !inner_sel.joins.is_empty()
        {
            return Ok(None);
        }

        // Check purity on outer projection & WHERE (no windows in outer SELECT).
        // When we do not stop early (`outer_order` is None), the outer projection runs on the exact
        // same surviving rows as the old path, so any pure, window-free expression (casts,
        // arithmetic, `to_char`, etc.) is safe. Early stop requires infallibility so skipped groups
        // cannot hide an error.
        let Some(outer_wc) = outer_sel.where_clause.as_ref() else {
            return Ok(None);
        };
        if !is_pure_tree(outer_wc) || contains_window(outer_wc) {
            return Ok(None);
        }
        let mut outer_proj_infallible = true;
        for item in &outer_sel.projection {
            if let SelectItem::Expr { expr, .. } = item {
                if !is_pure_tree(expr) || contains_window(expr) {
                    return Ok(None);
                }
                outer_proj_infallible &= is_infallible_value_expr(expr);
            }
        }
        if inner_sel
            .where_clause
            .as_ref()
            .is_some_and(|wc| !is_pure_tree(wc))
        {
            return Ok(None);
        }

        // Inspect inner projection: must have exactly one bare `row_number() OVER (PARTITION BY ... ORDER BY ...)`.
        let mut rn_item_idx: Option<usize> = None;
        for (idx, item) in inner_sel.projection.iter().enumerate() {
            if let SelectItem::Expr { expr, .. } = item {
                if !is_pure_tree(expr) {
                    return Ok(None);
                }
                let mut wins = Vec::new();
                collect_windows(expr, &mut wins);
                if wins.is_empty() {
                    if !is_infallible_value_expr(expr) {
                        return Ok(None);
                    }
                    continue;
                }
                if wins.len() != 1 || rn_item_idx.is_some() {
                    return Ok(None);
                }
                let Expr::Function {
                    name,
                    args,
                    distinct: false,
                    over: Some(spec),
                    filter: None,
                    order_by: fn_order,
                    ..
                } = expr
                else {
                    return Ok(None);
                };
                if !name.eq_ignore_ascii_case("row_number")
                    || !args.is_empty()
                    || !fn_order.is_empty()
                    || spec.partition_by.is_empty()
                {
                    return Ok(None);
                }
                rn_item_idx = Some(idx);
            }
        }
        let Some(rn_item_idx) = rn_item_idx else {
            return Ok(None);
        };

        let Some((qual, table)) = self.plain_table(&inner_sel.from[0], ctes)? else {
            return Ok(None);
        };
        let rough_rows = if lim_val == Some(0) {
            0
        } else {
            let r = self.rough_rows(&table)?;
            if r < group_skip::MIN_TABLE_ROWS {
                return Ok(None);
            }
            r
        };
        let alias = match &inner_sel.from[0] {
            TableFactor::Table { alias, .. } => alias.as_deref(),
            _ => None,
        };
        let names = column_bindings(&table, qual);
        let types = column_types(&table);

        // Apply enum ordering rewrites across both outer and inner queries (no-op without enums).
        let outer_sel_cow = self.with_enum_order(outer_sel, params, ctes)?;
        let outer_sel = outer_sel_cow.as_ref();
        let Some(outer_wc) = outer_sel.where_clause.as_ref() else {
            return Ok(None);
        };
        let TableFactor::Subquery { query: inner_q, .. } = &outer_sel.from[0] else {
            return Ok(None);
        };
        let SetExpr::Select(inner_sel) = &inner_q.body else {
            return Ok(None);
        };

        // Describe inner output columns and make sure `rn` name is unambiguous.
        let Some((inner_out_names, inner_out_tcols, rn_out_idx)) =
            describe_inner_outputs(inner_sel, &table, alias, rn_item_idx, col_aliases)
        else {
            return Ok(None);
        };
        let rn_name = &inner_out_names[rn_out_idx];
        let rn_count = inner_out_names
            .iter()
            .filter(|n| n.eq_ignore_ascii_case(rn_name))
            .count();
        if rn_count != 1 {
            return Ok(None);
        }

        // Split outer WHERE into `rn <= k` bound and any residual outer conditions.
        let mut outer_conjuncts = Vec::new();
        split_and_conjuncts(outer_wc, &mut outer_conjuncts);
        let mut per_group: Option<usize> = None;
        let mut extra_outer_where: Vec<&Expr> = Vec::new();
        for c in outer_conjuncts {
            if let Some((k, exact)) = extract_rn_bound(c, rn_name, sub_alias.as_deref(), params) {
                per_group = Some(per_group.map_or(k, |cur| cur.min(k)));
                if !exact {
                    extra_outer_where.push(c);
                }
            } else {
                extra_outer_where.push(c);
            }
        }
        let Some(per_group) = per_group else {
            return Ok(None);
        };

        // Check inner output types are all statically known and extra outer WHERE is infallible.
        let inner_resolved_where = match &inner_sel.where_clause {
            Some(wc) => {
                if !is_infallible_pred(wc, &names, &types, params) {
                    return Ok(None);
                }
                Some(self.resolve_condition(wc, "WHERE", &names, &types, ctes)?)
            }
            None => None,
        };
        let inner_folded_where = inner_resolved_where
            .as_deref()
            .map(|c| self.condition_for_indexes((&table, qual), c, params));
        let inner_wc = inner_folded_where.as_deref();

        // Build inner projection with `rn` replaced by a placeholder to verify static types.
        let inner_resolved_sel = self.resolve_select(inner_sel, &names, &types, ctes)?;
        let mut proj_items: Vec<SelectItem> = inner_resolved_sel.projection.clone();
        let rn_alias = match &proj_items[rn_item_idx] {
            SelectItem::Expr { expr, alias } => {
                alias.clone().or_else(|| Some(default_expr_name(expr)))
            }
            _ => return Ok(None),
        };
        proj_items[rn_item_idx] = SelectItem::Expr {
            expr: Expr::Identifier(placeholder("win", 0)),
            alias: rn_alias,
        };
        let mut ext_names = names.clone();
        let mut ext_types = types.clone();
        ext_names.push((None, placeholder("win", 0)));
        ext_types.push(DataType::Int8);

        // Compute static types of inner output columns for outer WHERE infallibility checks.
        let inner_col_infos = self.select_columns(&proj_items, &ext_names, &ext_types, ctes);
        if inner_col_infos.len() != inner_out_names.len()
            || inner_col_infos.iter().any(|(_, t)| t.is_none())
        {
            return Ok(None);
        }
        let outer_bindings: Vec<(Option<String>, String)> = inner_out_names
            .iter()
            .map(|n| (sub_alias.clone(), n.clone()))
            .collect();
        let outer_types: Vec<DataType> = inner_col_infos
            .iter()
            .map(|(_, t)| t.clone().unwrap_or(DataType::Text))
            .collect();
        for c in &extra_outer_where {
            if !is_infallible_pred(c, &outer_bindings, &outer_types, params) {
                return Ok(None);
            }
        }

        // Extract window spec from the enum-rewritten inner select.
        let SelectItem::Expr {
            expr: Expr::Function {
                over: Some(spec), ..
            },
            ..
        } = &inner_sel.projection[rn_item_idx]
        else {
            return Ok(None);
        };
        let mut part_cols = Vec::with_capacity(spec.partition_by.len());
        for e in &spec.partition_by {
            let Some(c) = table_col(e, &table, alias) else {
                return Ok(None);
            };
            if !part_cols.contains(&c) {
                part_cols.push(c);
            }
        }
        if spec
            .order_by
            .iter()
            .any(|ob| table_col(&ob.expr, &table, alias).is_none())
        {
            return Ok(None);
        }
        if self.limit_depends_on_time(inner_wc, &spec.order_by, (&table, alias), params) {
            return Ok(None);
        }

        // LIMIT 0: return empty result with exact output columns after validating outer WHERE.
        if lim_val == Some(0) {
            let empty_in =
                InputRows::with_windows(Vec::new(), vec![WindowColumn::PerRow(Vec::new())]);
            let (inner_cols, _) = self.project_rows(
                &proj_items,
                &ext_names,
                &ext_types,
                empty_in,
                None,
                params,
                ctes,
            )?;
            let out_bindings: Vec<(Option<String>, String)> = inner_cols
                .iter()
                .enumerate()
                .map(|(i, c)| {
                    let cname = col_aliases
                        .get(i)
                        .cloned()
                        .unwrap_or_else(|| c.name.clone());
                    (sub_alias.clone(), cname)
                })
                .collect();
            let out_types: Vec<DataType> = inner_cols.iter().map(|c| c.data_type.clone()).collect();
            for c in &extra_outer_where {
                let _ = self.resolve_condition(c, "WHERE", &out_bindings, &out_types, ctes)?;
            }
            let outer_resolved = self.resolve_select(outer_sel, &out_bindings, &out_types, ctes)?;
            let (mut cols, _) = self.project_items(
                &outer_resolved.projection,
                &out_bindings,
                &out_types,
                Vec::new(),
                None,
                params,
                ctes,
            )?;
            let width = cols.len().saturating_sub(plan.hidden.len());
            if !cols.is_empty() {
                plan.check_width(width)?;
            }
            if !plan.hidden.is_empty() {
                cols.truncate(width);
            }
            #[cfg(test)]
            WINDOW_TOPN_HITS.set(WINDOW_TOPN_HITS.get() + 1);
            return Ok(Some(QueryResult::rows(cols, Vec::new())));
        }

        // Determine if outer ORDER BY + LIMIT aligns with partition columns for early stop.
        let outer_order = if outer_proj_infallible
            && extra_outer_where.is_empty()
            && plan.distinct_on.is_empty()
            && enum_keys.iter().all(Option::is_none)
            && !scan_order.is_empty()
            && let Some(lim) = lim_val
            && let cap = off_val.saturating_add(lim)
            && cap > 0
            && cap <= MAX_TOPK_CAP
        {
            outer_partition_order(
                scan_order,
                &outer_bindings,
                &inner_out_tcols,
                &part_cols,
                cap,
            )
        } else {
            None
        };

        let tracks_reads =
            (self.tx.as_ref()).is_some_and(|tx| tx.isolation == IsolationLevel::Serializable);

        let used = UsedNames::of(inner_sel, &[], &[]);
        let mut columns = used.columns_of(qual, &table);
        if let Some(where_clause) = inner_wc {
            let all = || Columns::new(table.id, vec![true; table.columns.len()]);
            columns = Some(columns.unwrap_or_else(all).with_filter(LazyFilter {
                where_clause,
                table: &table,
                names: &names,
                params,
                made: OnceLock::new(),
            }));
        }

        let row_budget = (rough_rows / 4).max(4_096);
        let scan_budget = (rough_rows / 8).max(1);

        let mut fallback_base: Option<Box<ScanPlan>> = None;
        let skipped = self.try_plan(|| {
            let res = with_budget(row_budget, scan_budget, || {
                #[cfg(test)]
                BEFORE_WINDOW_TOPN_SCAN.with_borrow_mut(|hook| {
                    if let Some(f) = hook.as_mut() {
                        f();
                    }
                });
                self.with_scan_view(|view| {
                    let gspec = GroupSkipSpec {
                        table: &table,
                        alias,
                        qual,
                        partition_cols: &part_cols,
                        order_by: &spec.order_by,
                        where_clause: inner_wc,
                        per_group,
                        outer_order,
                        columns,
                        params,
                        tracks_reads,
                        rough_rows,
                    };
                    match group_skip::run(self, gspec, view)? {
                        GroupSkipOutcome::Hit(mut res) => {
                            self.count_read(view, table.id, Some(res.seen))?;
                            // Sort surviving rows by ascending row_key to preserve exact old-path order
                            // (both without outer ORDER BY and for tie-breaking under outer ORDER BY).
                            res.rows.sort_by(|a, b| a.row_key.cmp(&b.row_key));
                            Ok(Some(res.rows))
                        }
                        GroupSkipOutcome::Fallback(base) => {
                            fallback_base = Some(base);
                            Ok(None)
                        }
                    }
                })
            });
            match res {
                Ok(rows) => Ok(rows),
                Err(e) if e.sqlstate() == "57014" => self.if_retry_may_help(e).map(|()| None),
                Err(e) => Err(e),
            }
        })?;
        #[cfg(test)]
        let used_group_skip = skipped.is_some();
        let (group_rows, _group_mem) = match skipped {
            Some(rows) => (rows, crate::memory::MemoryReservation::new()),
            None => {
                if rough_rows < group_topk::MIN_TABLE_ROWS || per_group > group_topk::MAX_PER_GROUP
                {
                    return Ok(None);
                }
                let Some(base) = fallback_base else {
                    return Ok(None);
                };
                let out_mask = UsedNames::output_of(inner_sel)
                    .columns_of(qual, &table)
                    .map_or_else(|| vec![true; table.columns.len()], |c| c.wanted);
                let streamed = self.try_plan(|| {
                    let tspec = GroupTopKSpec {
                        table: &table,
                        alias,
                        qual,
                        partition_cols: &part_cols,
                        order_by: &spec.order_by,
                        where_clause: inner_wc,
                        per_group,
                        base: base.as_ref(),
                        out_mask: &out_mask,
                        params,
                        rough_rows,
                    };
                    Ok(group_topk::run(self, tspec)?.map(|res| (res.rows, res._mem)))
                })?;
                let Some(pair) = streamed else {
                    return Ok(None);
                };
                pair
            }
        };

        // Project inner rows with precomputed `rn` values.
        let mut raw_rows = Vec::with_capacity(group_rows.len());
        let mut rn_vals = Vec::with_capacity(group_rows.len());
        for gr in group_rows {
            raw_rows.push(gr.row);
            rn_vals.push(Value::Int64(gr.rn));
        }
        let input_rows = InputRows::with_windows(raw_rows, vec![WindowColumn::PerRow(rn_vals)]);
        let (inner_cols, mut inner_rows) = self.project_rows(
            &proj_items,
            &ext_names,
            &ext_types,
            input_rows,
            None,
            params,
            ctes,
        )?;
        drop(_group_mem);

        let out_bindings: Vec<(Option<String>, String)> = inner_cols
            .iter()
            .enumerate()
            .map(|(i, c)| {
                let cname = col_aliases
                    .get(i)
                    .cloned()
                    .unwrap_or_else(|| c.name.clone());
                (sub_alias.clone(), cname)
            })
            .collect();
        let out_types: Vec<DataType> = inner_cols.iter().map(|c| c.data_type.clone()).collect();

        // Apply any residual outer WHERE conditions.
        if !extra_outer_where.is_empty() && !inner_rows.is_empty() {
            let mut resolved_extra = Vec::with_capacity(extra_outer_where.len());
            for c in &extra_outer_where {
                resolved_extra.push(self.resolve_condition(
                    c,
                    "WHERE",
                    &out_bindings,
                    &out_types,
                    ctes,
                )?);
            }
            inner_rows = self.filter_rows(
                inner_rows,
                (&out_bindings, &out_types),
                &resolved_extra,
                None,
                params,
                ctes,
            )?;
        }

        // When there is no outer ORDER BY and there is a LIMIT, cut `inner_rows` to
        // `offset + limit` before projecting outer expressions — matching `exec_select`'s
        // `limit_hint` so a fallible outer expression past LIMIT cannot fail when the old path
        // succeeds.
        if plan.sort.is_empty()
            && let Some(lim) = lim_val
        {
            inner_rows.truncate(off_val.saturating_add(lim));
        }

        // Project outer SELECT list, sort, strip hidden columns, and apply OFFSET / LIMIT.
        let outer_resolved = self.resolve_select(outer_sel, &out_bindings, &out_types, ctes)?;
        let (mut cols, mut out_rows) = self.project_items(
            &outer_resolved.projection,
            &out_bindings,
            &out_types,
            inner_rows,
            None,
            params,
            ctes,
        )?;
        let width = cols.len().saturating_sub(plan.hidden.len());
        if !cols.is_empty() {
            plan.check_width(width)?;
        }
        if !plan.sort.is_empty() {
            let bound = plan
                .distinct_on
                .is_empty()
                .then_some(lim_val.map(|lim| (lim, off_val)))
                .flatten();
            out_rows = self.sort_query_rows(
                out_rows, &cols, &plan.sort, order_by, enum_keys, width, bound, params, ctes,
            )?;
        }
        if !plan.hidden.is_empty() {
            cols.truncate(width);
            out_rows.iter_mut().for_each(|row| row.truncate(width));
        }
        if off_val > 0 {
            if off_val >= out_rows.len() {
                out_rows.clear();
            } else {
                out_rows.drain(0..off_val);
            }
        }
        if let Some(lim) = lim_val {
            out_rows.truncate(lim);
        }

        #[cfg(test)]
        if used_group_skip {
            WINDOW_TOPN_HITS.set(WINDOW_TOPN_HITS.get() + 1);
        }
        Ok(Some(QueryResult::rows(cols, out_rows)))
    }
}

/// If the leading columns of `scan_order` cover all `part_cols` in a permutation, return an
/// [`OuterGroupOrder`] so [`group_skip`] can stop after `row_limit` rows.
fn outer_partition_order(
    scan_order: &[OrderByExpr],
    outer_bindings: &Bindings,
    inner_out_tcols: &[Option<usize>],
    part_cols: &[usize],
    row_limit: usize,
) -> Option<OuterGroupOrder> {
    let mut cols = Vec::with_capacity(part_cols.len());
    let mut seen = Vec::with_capacity(part_cols.len());
    for ob in scan_order {
        if cols.len() == part_cols.len() {
            break;
        }
        if check_unambiguous(&ob.expr, outer_bindings).is_err() {
            return None;
        }
        let out_idx = column_of(&ob.expr, outer_bindings)?;
        let tcol = inner_out_tcols.get(out_idx).copied().flatten()?;
        if seen.contains(&tcol) {
            continue;
        }
        if !part_cols.contains(&tcol) {
            return None;
        }
        seen.push(tcol);
        cols.push((tcol, ob.asc, ob.nulls_first));
    }
    (cols.len() == part_cols.len()).then_some(OuterGroupOrder { cols, row_limit })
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

    fn exec(s: &mut Session, sql: &str) -> QueryResult {
        s.execute_sql(sql).unwrap().pop().unwrap()
    }

    fn assert_matches_old(s: &mut Session, sql: &str, expect_hit: bool) {
        WINDOW_TOPN_HITS.set(0);
        group_topk::GROUP_TOPK_HITS.set(0);
        let got = exec(s, sql);
        let hits = WINDOW_TOPN_HITS.get();
        if expect_hit {
            assert_eq!(hits, 1, "expected group-skip hit for: {sql}");
            assert_eq!(
                group_topk::GROUP_TOPK_HITS.get(),
                0,
                "indexed window top-n must use group_skip, not group_topk: {sql}"
            );
        } else {
            assert_eq!(hits, 0, "expected fallback for: {sql}");
        }
        DISABLE_WINDOW_TOPN.set(true);
        let want = exec(s, sql);
        DISABLE_WINDOW_TOPN.set(false);
        assert_eq!(got.columns, want.columns, "columns mismatch: {sql}");
        assert_eq!(got.rows, want.rows, "rows mismatch: {sql}");
    }

    #[test]
    fn newest_per_group_core_ties_nulls_and_ctes() {
        let store = new_store();
        let mut s = Session::new(store, "main");
        // 20 groups x ~100 rows each = 2,000 rows, including NULL group and NULL b values and ties.
        s.execute_sql(
            "CREATE TABLE t (
                id INT8 PRIMARY KEY,
                a INT8,
                b INT8,
                c INT8,
                x INT8,
                status TEXT
            );
            INSERT INTO t SELECT
                i,
                CASE WHEN i % 20 = 0 THEN NULL ELSE (i - 1) % 19 END,
                CASE WHEN i % 31 = 0 THEN NULL ELSE ((i * 7919) % 400) / 4 END,
                (i - 1) % 2,
                (i * 37) % 100,
                CASE WHEN i % 5 = 0 THEN 'active' ELSE 'archived' END
            FROM generate_series(1, 2000) i;
            CREATE INDEX idx_ab ON t (a, b);
            CREATE INDEX idx_acb ON t (a, c, b);",
        )
        .unwrap();

        for sql in [
            "SELECT * FROM (SELECT *, row_number() OVER (PARTITION BY a ORDER BY b DESC) rn FROM t) s WHERE rn = 1",
            "SELECT * FROM (SELECT *, row_number() OVER (PARTITION BY a ORDER BY b DESC) rn FROM t) s WHERE rn <= 3",
            "SELECT * FROM (SELECT *, row_number() OVER (PARTITION BY a ORDER BY b DESC) rn FROM t) s WHERE rn < 4",
            "SELECT * FROM (SELECT *, row_number() OVER (PARTITION BY a ORDER BY b DESC) rn FROM t) s WHERE 1 = rn",
            "SELECT * FROM (SELECT *, row_number() OVER (PARTITION BY a ORDER BY b DESC) rn FROM t) s WHERE 3 >= rn",
            "SELECT * FROM (SELECT *, row_number() OVER (PARTITION BY a ORDER BY b ASC) rn FROM t) s WHERE rn = 1",
            "SELECT * FROM (SELECT *, row_number() OVER (PARTITION BY a ORDER BY b DESC NULLS LAST) rn FROM t) s WHERE rn <= 2",
            "SELECT * FROM (SELECT *, row_number() OVER (PARTITION BY a ORDER BY b ASC NULLS FIRST) rn FROM t) s WHERE rn <= 2",
            "SELECT s.id, s.a, s.b FROM (SELECT id, a, b, row_number() OVER (PARTITION BY a ORDER BY b DESC) rn FROM t) s WHERE s.rn = 1 ORDER BY s.a LIMIT 5 OFFSET 2",
            "SELECT * FROM (SELECT *, row_number() OVER (PARTITION BY a ORDER BY b DESC) rn FROM t) s WHERE rn <= 3 ORDER BY a DESC NULLS LAST LIMIT 7 OFFSET 1",
            "SELECT * FROM (SELECT *, row_number() OVER (PARTITION BY a ORDER BY b DESC) rn FROM t) s WHERE rn = 1 ORDER BY a ASC NULLS FIRST LIMIT 5",
            "SELECT * FROM (SELECT *, row_number() OVER (PARTITION BY a ORDER BY b DESC) rn FROM t WHERE status = 'active') s WHERE rn <= 2",
            "SELECT * FROM (SELECT *, row_number() OVER (PARTITION BY a ORDER BY b DESC) rn FROM t) s WHERE rn <= 3 AND x > 40",
            "SELECT * FROM (SELECT *, row_number() OVER (PARTITION BY a ORDER BY b DESC) rn FROM t) s WHERE rn = 2",
            // Multi-column PARTITION BY and partial inner ORDER BY (extra unindexed tie-breaker x)
            "SELECT * FROM (SELECT *, row_number() OVER (PARTITION BY a, c ORDER BY b DESC) rn FROM t) s WHERE rn = 1",
            "SELECT * FROM (SELECT *, row_number() OVER (PARTITION BY a ORDER BY b DESC, x DESC) rn FROM t) s WHERE rn <= 2",
            // Non-materialized CTE (inlined by with_in_place)
            "WITH ranked AS (SELECT id, a, b, row_number() OVER (PARTITION BY a ORDER BY b DESC) rn FROM t) SELECT id, a, b FROM ranked WHERE rn = 1",
            // Hidden outer ORDER BY column and subquery column aliases
            "SELECT id, b FROM (SELECT id, a, b, row_number() OVER (PARTITION BY a ORDER BY b DESC) rn FROM t) s WHERE rn = 1 ORDER BY a LIMIT 5",
            "SELECT i, ts FROM (SELECT id, a, b, row_number() OVER (PARTITION BY a ORDER BY b DESC) FROM t) s(i, grp, ts, r) WHERE r = 1 ORDER BY grp LIMIT 5",
            // LIMIT 0
            "SELECT * FROM (SELECT *, row_number() OVER (PARTITION BY a ORDER BY b DESC) rn FROM t) s WHERE rn = 1 LIMIT 0",
        ] {
            assert_matches_old(&mut s, sql, true);
        }

        // Cases that must stay on the old path.
        for sql in [
            "SELECT * FROM (SELECT *, rank() OVER (PARTITION BY a ORDER BY b DESC) rn FROM t) s WHERE rn = 1",
            "SELECT * FROM (SELECT *, dense_rank() OVER (PARTITION BY a ORDER BY b DESC) rn FROM t) s WHERE rn = 1",
            "SELECT * FROM (SELECT *, row_number() OVER (PARTITION BY a ORDER BY x DESC) rn FROM t) s WHERE rn = 1",
            "SELECT DISTINCT a FROM (SELECT *, row_number() OVER (PARTITION BY a ORDER BY b DESC) rn FROM t) s WHERE rn = 1",
        ] {
            assert_matches_old(&mut s, sql, false);
        }
    }

    #[test]
    fn huge_tie_group_skew_and_high_cardinality_guard() {
        let store = new_store();
        let mut s = Session::new(store, "main");
        // 1. Huge tie group at max(b): 800 rows in group a = 0 all tied at b = 9999.
        // Forward tie scan picks lowest row_key (id = 1, 2, 3) in O(k) without reading all 800!
        s.execute_sql(
            "CREATE TABLE ties (id INT8 PRIMARY KEY, a INT8, b INT8);
             INSERT INTO ties SELECT i, CASE WHEN i <= 800 THEN 0 ELSE (i % 10) + 1 END,
                 CASE WHEN i <= 800 THEN 9999 ELSE i END
             FROM generate_series(1, 2000) i;
             CREATE INDEX idx_ties_ab ON ties (a, b);",
        )
        .unwrap();
        assert_matches_old(
            &mut s,
            "SELECT * FROM (SELECT *, row_number() OVER (PARTITION BY a ORDER BY b DESC) rn FROM ties) s WHERE rn <= 3",
            true,
        );
        assert_matches_old(
            &mut s,
            "SELECT * FROM (SELECT *, row_number() OVER (PARTITION BY a ORDER BY b DESC) rn FROM ties WHERE a = 0) s WHERE rn <= 3",
            true,
        );

        // 2. Skewed groups: group a = 0 has half of all rows (1000), groups 1..1000 have 1 row each.
        // Upfront front+back sample sees median = 1 -> skips jumping (no LIMIT), but WITH LIMIT 10 jumps!
        s.execute_sql(
            "CREATE TABLE skew (id INT8 PRIMARY KEY, a INT8, b INT8);
             INSERT INTO skew SELECT i, CASE WHEN i <= 1000 THEN 0 ELSE i - 1000 END, i
             FROM generate_series(1, 2000) i;
             CREATE INDEX idx_skew_ab ON skew (a, b);",
        )
        .unwrap();
        assert_matches_old(
            &mut s,
            "SELECT * FROM (SELECT *, row_number() OVER (PARTITION BY a ORDER BY b DESC) rn FROM skew) s WHERE rn = 1",
            false,
        );
        assert_matches_old(
            &mut s,
            "SELECT * FROM (SELECT *, row_number() OVER (PARTITION BY a ORDER BY b DESC) rn FROM skew) s WHERE rn = 1 ORDER BY a LIMIT 10",
            true,
        );

        // 3. 1 row per group (high cardinality): skips jumping without LIMIT, jumps WITH LIMIT 10!
        s.execute_sql(
            "CREATE TABLE uniq (id INT8 PRIMARY KEY, a INT8, b INT8);
             INSERT INTO uniq SELECT i, i, i * 3 FROM generate_series(1, 2000) i;
             CREATE INDEX idx_uniq_ab ON uniq (a, b);",
        )
        .unwrap();
        assert_matches_old(
            &mut s,
            "SELECT * FROM (SELECT *, row_number() OVER (PARTITION BY a ORDER BY b DESC) rn FROM uniq) s WHERE rn = 1",
            false,
        );
        assert_matches_old(
            &mut s,
            "SELECT * FROM (SELECT *, row_number() OVER (PARTITION BY a ORDER BY b DESC) rn FROM uniq) s WHERE rn = 1 ORDER BY a LIMIT 10",
            true,
        );

        // 4. Multi-window (> CHECK_WINDOW = 256) uniform groups: 400 groups x 25 rows = 10,000 rows
        // must complete on the fast path without falsely aborting at CHECK_WINDOW.
        s.execute_sql(
            "CREATE TABLE many_grps (id INT8 PRIMARY KEY, a INT8, b INT8);
             INSERT INTO many_grps SELECT i, i % 400, (i * 7919) % 10000 FROM generate_series(1, 10000) i;
             CREATE INDEX idx_many_grps_ab ON many_grps (a, b);",
        )
        .unwrap();
        assert_matches_old(
            &mut s,
            "SELECT id, a, b FROM (SELECT id, a, b, row_number() OVER (PARTITION BY a ORDER BY b DESC) rn FROM many_grps) s WHERE rn = 1",
            true,
        );

        // 5. Wide composite-PK table: projecting only (a, b) skips 6 KB overflow pages via shortened views.
        s.execute_sql(
            "CREATE TABLE wide_cpk (a INT8 NOT NULL, b INT8 NOT NULL, pad TEXT NOT NULL, PRIMARY KEY (a, b));
             INSERT INTO wide_cpk SELECT i % 20, i, repeat('x', 6000) FROM generate_series(1, 1000) i;",
        )
        .unwrap();
        assert_matches_old(
            &mut s,
            "SELECT a, b FROM (SELECT a, b, row_number() OVER (PARTITION BY a ORDER BY b DESC) rn FROM wide_cpk) s WHERE rn = 1",
            true,
        );
        assert_matches_old(
            &mut s,
            "SELECT a, b, length(pad) FROM (SELECT a, b, pad, row_number() OVER (PARTITION BY a ORDER BY b DESC) rn FROM wide_cpk) s WHERE rn = 1",
            true,
        );

        // 6. End-skew: 90% of rows in groups of 64 at the front, last 10% in groups of 2 at the
        // end. Must finish on the fast path instead of giving up when almost done.
        s.execute_sql(
            "CREATE TABLE end_skew (id INT8 PRIMARY KEY, a INT8, b INT8);
             INSERT INTO end_skew SELECT i,
                 CASE WHEN i <= 9000 THEN (i - 1) / 64 ELSE 1000 + (i - 9001) / 2 END,
                 i
             FROM generate_series(1, 10000) i;
             CREATE INDEX idx_end_skew_ab ON end_skew (a, b);",
        )
        .unwrap();
        assert_matches_old(
            &mut s,
            "SELECT id, a, b FROM (SELECT id, a, b, row_number() OVER (PARTITION BY a ORDER BY b DESC) rn FROM end_skew) s WHERE rn = 1",
            true,
        );

        // 7. Front-skew: first 10% in groups of 2 at the front, last 90% in groups of 64.
        s.execute_sql(
            "CREATE TABLE front_skew (id INT8 PRIMARY KEY, a INT8, b INT8);
             INSERT INTO front_skew SELECT i,
                 CASE WHEN i <= 1000 THEN (i - 1) / 2 ELSE 1000 + (i - 1001) / 64 END,
                 i
             FROM generate_series(1, 10000) i;
             CREATE INDEX idx_front_skew_ab ON front_skew (a, b);",
        )
        .unwrap();
        assert_matches_old(
            &mut s,
            "SELECT id, a, b FROM (SELECT id, a, b, row_number() OVER (PARTITION BY a ORDER BY b DESC) rn FROM front_skew) s WHERE rn = 1",
            false,
        );
    }

    #[test]
    fn no_pk_tx_savepoints_serializable_where_budget_and_errors() {
        let store = new_store();
        let mut s = Session::new(store.clone(), "main");
        // Table WITHOUT primary key (implicit rowid), ties, open tx + savepoints.
        s.execute_sql(
            "CREATE TABLE npk (a INT8, b INT8, x INT8);
             INSERT INTO npk SELECT i % 10, (i * 7) % 30, i FROM generate_series(1, 1500) i;
             CREATE INDEX idx_npk_ab ON npk (a, b);",
        )
        .unwrap();
        assert_matches_old(
            &mut s,
            "SELECT * FROM (SELECT *, row_number() OVER (PARTITION BY a ORDER BY b DESC) rn FROM npk) s WHERE rn <= 3",
            true,
        );
        s.execute_sql("BEGIN").unwrap();
        s.execute_sql("INSERT INTO npk VALUES (0, 999, 99999), (0, 999, 88888)")
            .unwrap();
        s.execute_sql("SAVEPOINT sp1").unwrap();
        s.execute_sql("DELETE FROM npk WHERE a = 1 AND b >= 25")
            .unwrap();
        assert_matches_old(
            &mut s,
            "SELECT * FROM (SELECT *, row_number() OVER (PARTITION BY a ORDER BY b DESC) rn FROM npk) s WHERE rn <= 2",
            true,
        );
        s.execute_sql("ROLLBACK TO SAVEPOINT sp1").unwrap();
        assert_matches_old(
            &mut s,
            "SELECT * FROM (SELECT *, row_number() OVER (PARTITION BY a ORDER BY b DESC) rn FROM npk) s WHERE rn <= 2",
            true,
        );
        s.execute_sql("ROLLBACK").unwrap();

        // PK table for SERIALIZABLE, selective WHERE budget, AS OF, prepared, live, errors, cancel.
        s.execute_sql(
            "CREATE TABLE t (id INT8 PRIMARY KEY, a INT8, b INT8, status TEXT);
             INSERT INTO t SELECT i, i % 10, i,
                 CASE WHEN i <= 20 THEN 'rare' ELSE 'common' END
             FROM generate_series(1, 3000) i;
             CREATE INDEX idx_t_ab ON t (a, b);
             CREATE TABLE log (v INT);
             CREATE SEQUENCE seq_topn;",
        )
        .unwrap();

        // Selective WHERE matching only at the bottom (b <= 20 out of 3000) hits waste budget & falls back.
        assert_matches_old(
            &mut s,
            "SELECT * FROM (SELECT *, row_number() OVER (PARTITION BY a ORDER BY b DESC) rn FROM t WHERE status = 'rare') s WHERE rn = 1",
            false,
        );

        // SERIALIZABLE: concurrent insert with b higher than current max(b) conflicts (40001).
        let mut s1 = Session::new(store.clone(), "main");
        let mut s2 = Session::new(store.clone(), "main");
        WINDOW_TOPN_HITS.set(0);
        s1.execute_sql(
            "BEGIN ISOLATION LEVEL SERIALIZABLE;
             SELECT * FROM (SELECT *, row_number() OVER (PARTITION BY a ORDER BY b DESC) rn FROM t) s WHERE rn = 1;",
        )
        .unwrap();
        assert_eq!(WINDOW_TOPN_HITS.get(), 1);
        s2.execute_sql("INSERT INTO t VALUES (9999, 0, 99999, 'common')")
            .unwrap();
        s1.execute_sql("INSERT INTO log VALUES (1)").unwrap();
        assert_eq!(s1.execute_sql("COMMIT").unwrap_err().sqlstate(), "40001");

        // SERIALIZABLE: concurrent insert adding a new group conflicts (40001).
        let mut s1 = Session::new(store.clone(), "main");
        WINDOW_TOPN_HITS.set(0);
        s1.execute_sql(
            "BEGIN ISOLATION LEVEL SERIALIZABLE;
             SELECT * FROM (SELECT *, row_number() OVER (PARTITION BY a ORDER BY b DESC) rn FROM t) s WHERE rn = 1;",
        )
        .unwrap();
        assert_eq!(WINDOW_TOPN_HITS.get(), 1);
        s2.execute_sql("INSERT INTO t VALUES (9998, -1, 1, 'common')")
            .unwrap();
        s1.execute_sql("INSERT INTO log VALUES (2)").unwrap();
        assert_eq!(s1.execute_sql("COMMIT").unwrap_err().sqlstate(), "40001");

        // SERIALIZABLE: concurrent insert inside the skipped interior of group a = 0 commits cleanly.
        let mut s1 = Session::new(store.clone(), "main");
        WINDOW_TOPN_HITS.set(0);
        s1.execute_sql(
            "BEGIN ISOLATION LEVEL SERIALIZABLE;
             SELECT * FROM (SELECT *, row_number() OVER (PARTITION BY a ORDER BY b DESC) rn FROM t) s WHERE rn = 1;",
        )
        .unwrap();
        assert_eq!(WINDOW_TOPN_HITS.get(), 1);
        s2.execute_sql("INSERT INTO t VALUES (10000, 0, 500, 'common')")
            .unwrap();
        s1.execute_sql("INSERT INTO log VALUES (3)").unwrap();
        s1.execute_sql("COMMIT").unwrap();

        // Live query stays off fast path.
        WINDOW_TOPN_HITS.set(0);
        s.execute_sql(
            "BEGIN; SET LOCAL kvist.track_reads = on;
             SELECT * FROM (SELECT *, row_number() OVER (PARTITION BY a ORDER BY b DESC) rn FROM t) s WHERE rn = 1;
             COMMIT;",
        )
        .unwrap();
        assert_eq!(WINDOW_TOPN_HITS.get(), 0);

        // Session AS OF hits fast path; table-level AS OF stays off.
        let pin = exec(&mut s, "SELECT kvist_current_commit()").rows[0][0].to_pg_text();
        s.execute_sql("INSERT INTO t VALUES (20001, 0, 200000, 'common')")
            .unwrap();
        // Session AS OF stays off fast path so later RLS policies are always enforced.
        s.execute_sql(&format!("SET kvist.as_of_commit = {pin}"))
            .unwrap();
        assert_matches_old(
            &mut s,
            "SELECT * FROM (SELECT *, row_number() OVER (PARTITION BY a ORDER BY b DESC) rn FROM t) s WHERE rn = 1",
            false,
        );
        s.execute_sql("SET kvist.as_of_commit = 'latest'").unwrap();

        // Prepared statement with parameters.
        let stmt = parse_one(
            "SELECT id, a, b FROM (SELECT id, a, b, row_number() OVER (PARTITION BY a ORDER BY b DESC) rn FROM t WHERE status = $1) s WHERE rn <= $2 ORDER BY a LIMIT $3",
        )
        .unwrap();
        let params = [
            Value::Text("common".into()),
            Value::Int64(2),
            Value::Int64(5),
        ];
        WINDOW_TOPN_HITS.set(0);
        let got = s.execute_stmt(&stmt, &params).unwrap();
        assert_eq!(WINDOW_TOPN_HITS.get(), 1);
        DISABLE_WINDOW_TOPN.set(true);
        let want = s.execute_stmt(&stmt, &params).unwrap();
        DISABLE_WINDOW_TOPN.set(false);
        assert_eq!(got.columns, want.columns);
        assert_eq!(got.rows, want.rows);

        // Errors in skipped rows and volatile functions stay off fast path.
        for sql in [
            "SELECT * FROM (SELECT id, 1 / (id - 500) AS d, row_number() OVER (PARTITION BY a ORDER BY b DESC) rn FROM t) s WHERE rn = 1",
            "SELECT * FROM (SELECT *, row_number() OVER (PARTITION BY a ORDER BY b DESC) rn FROM t WHERE 1 / (id - 500) >= 0) s WHERE rn = 1",
        ] {
            WINDOW_TOPN_HITS.set(0);
            let err = s.execute_sql(sql).unwrap_err();
            assert_eq!(WINDOW_TOPN_HITS.get(), 0, "{sql}");
            assert_eq!(err.sqlstate(), "22012", "{sql}");
        }
        WINDOW_TOPN_HITS.set(0);
        let _ = exec(
            &mut s,
            "SELECT * FROM (SELECT *, row_number() OVER (PARTITION BY a ORDER BY b DESC) rn FROM t WHERE id <= 20 AND nextval('seq_topn') > 0) s WHERE rn = 1",
        );
        assert_eq!(WINDOW_TOPN_HITS.get(), 0);
        assert_eq!(
            exec(&mut s, "SELECT last_value FROM seq_topn").rows[0][0],
            Value::Int64(20)
        );

        // Real cancellation propagates as 57014.
        let intr = s.interrupt();
        let cancel_handle = Arc::clone(&intr);
        BEFORE_WINDOW_TOPN_SCAN.set(Some(Box::new(move || {
            cancel_handle.cancel();
        })));
        let err = s
            .execute_sql(
                "SELECT * FROM (SELECT *, row_number() OVER (PARTITION BY a ORDER BY b DESC) rn FROM t) s WHERE rn = 1",
            )
            .unwrap_err();
        BEFORE_WINDOW_TOPN_SCAN.set(None);
        assert_eq!(err.sqlstate(), "57014");
    }

    #[test]
    fn outer_exprs_partial_types_include_short_rows_and_cpk() {
        let store = new_store();
        let mut s = Session::new(store, "main");
        s.execute_sql(
            "CREATE TYPE tier_kind AS ENUM ('gold', 'silver', 'bronze');
             CREATE TABLE rich (
                 id INT8 PRIMARY KEY,
                 a INT8,
                 b INT8,
                 grp TEXT,
                 ts TIMESTAMPTZ,
                 tier tier_kind,
                 deleted_at TIMESTAMPTZ,
                 x INT8
             );
             INSERT INTO rich SELECT
                 i,
                 i % 15,
                 (i * 31) % 200,
                 CASE WHEN i % 17 = 0 THEN NULL ELSE 'g' || ((i % 12)::text) END,
                 CASE WHEN i % 23 = 0 THEN NULL ELSE ('2025-01-01 00:00:00+00'::timestamptz + ((i * 37) % 500) * INTERVAL '1 hour') END,
                 CASE i % 3 WHEN 0 THEN 'gold'::tier_kind WHEN 1 THEN 'silver'::tier_kind ELSE 'bronze'::tier_kind END,
                 CASE WHEN i % 5 = 0 THEN '2025-02-01 00:00:00+00'::timestamptz ELSE NULL END,
                 (i * 13) % 90
             FROM generate_series(1, 2000) i;
             CREATE INDEX idx_rich_ab ON rich (a, b);
             CREATE INDEX idx_rich_grp_ts ON rich (grp, ts);
             CREATE INDEX idx_rich_tier_b ON rich (tier, b);

             -- Partial index as the only index on a table
             CREATE TABLE partial_t (id INT8 PRIMARY KEY, a INT8, b INT8, deleted_at TIMESTAMPTZ);
             INSERT INTO partial_t SELECT i, i % 10, (i * 19) % 500,
                 CASE WHEN i % 4 = 0 THEN '2025-03-01 00:00:00+00'::timestamptz ELSE NULL END
             FROM generate_series(1, 2000) i;
             CREATE INDEX idx_partial_live ON partial_t (a, b) WHERE deleted_at IS NULL;

             -- INCLUDE index as the only index
             CREATE TABLE inc_t (id INT8 PRIMARY KEY, a INT8, b INT8, x INT8);
             INSERT INTO inc_t SELECT i, i % 12, (i * 29) % 400, i * 2 FROM generate_series(1, 2000) i;
             CREATE INDEX idx_inc_ab ON inc_t (a, b) INCLUDE (x);

             -- Short rows (#406): columns added after initial rows exist
             CREATE TABLE short_t (id INT8 PRIMARY KEY, a INT8, b INT8);
             INSERT INTO short_t SELECT i, i % 10, i FROM generate_series(1, 1500) i;
             ALTER TABLE short_t ADD COLUMN tag INT8 DEFAULT 77;
             ALTER TABLE short_t ADD COLUMN note TEXT DEFAULT 'def';
             INSERT INTO short_t SELECT i, i % 10, i, 99, 'new' FROM generate_series(1501, 2000) i;
             CREATE INDEX idx_short_ab ON short_t (a, b);

             -- Composite PRIMARY KEY as the ONLY index
             CREATE TABLE cpk_t (a INT8 NOT NULL, b INT8 NOT NULL, x INT8, PRIMARY KEY (a, b));
             INSERT INTO cpk_t SELECT i % 15, i, (i * 11) % 70 FROM generate_series(1, 2000) i;",
        )
        .unwrap();

        // 1. Outer alias swapping names (`b AS a`, `ORDER BY a LIMIT 5` must sort by `b`)
        assert_matches_old(
            &mut s,
            "SELECT id, b AS a FROM (SELECT id, a, b, row_number() OVER (PARTITION BY a ORDER BY b DESC) rn FROM rich) s WHERE rn = 1 ORDER BY a LIMIT 5",
            true,
        );
        assert_matches_old(
            &mut s,
            "SELECT id, b AS a FROM (SELECT id, a, b, row_number() OVER (PARTITION BY a ORDER BY b DESC) rn FROM rich) s WHERE rn <= 2 ORDER BY a DESC LIMIT 5",
            true,
        );

        // 2. Non-infallible pure outer SELECT expressions allowed when not stopping early
        for sql in [
            "SELECT id, b + 1 AS b1, b::text AS bt FROM (SELECT id, a, b, row_number() OVER (PARTITION BY a ORDER BY b DESC) rn FROM rich) s WHERE rn = 1",
            "SELECT id, to_char(ts, 'YYYY-MM-DD') AS day FROM (SELECT id, grp, ts, row_number() OVER (PARTITION BY grp ORDER BY ts DESC) rn FROM rich) s WHERE rn = 1",
            "SELECT id, b + 1 AS b1 FROM (SELECT id, a, b, row_number() OVER (PARTITION BY a ORDER BY b DESC) rn FROM rich) s WHERE rn = 1 ORDER BY a LIMIT 5",
        ] {
            assert_matches_old(&mut s, sql, true);
        }
        // Error in outer SELECT on a surviving group past LIMIT 5 must still raise 22012
        // when ORDER BY is present (early stop is disabled because `1 / (a - 14)` is fallible).
        let err = s
            .execute_sql(
                "SELECT id, 1 / (a - 14) FROM (SELECT id, a, b, row_number() OVER (PARTITION BY a ORDER BY b DESC) rn FROM rich) s WHERE rn = 1 ORDER BY a LIMIT 5",
            )
            .unwrap_err();
        assert_eq!(err.sqlstate(), "22012");

        // Without ORDER BY, a fallible outer expression on a row past OFFSET + LIMIT must NOT fail
        // (matches `exec_select`'s `limit_hint` truncation before outer projection).
        s.execute_sql(
            "CREATE TABLE div_lim (id INT8 PRIMARY KEY, a INT8, b INT8, d INT8);
             INSERT INTO div_lim SELECT i, i % 15, i, CASE WHEN i % 15 >= 6 THEN 0 ELSE 2 END
             FROM generate_series(1, 1500) i;
             CREATE INDEX idx_div_lim_ab ON div_lim (a, b);",
        )
        .unwrap();
        // Surviving `rn = 1` rows ordered by ascending row_key have ids 1486..=1500, where
        // the first 5 rows (`i % 15 = 1..5`) have `d = 2` and the 6th row (`i % 15 = 6`) has `d = 0`.
        for sql in [
            "SELECT id, 100 / d FROM (SELECT id, a, b, d, row_number() OVER (PARTITION BY a ORDER BY b DESC) rn FROM div_lim) s WHERE rn = 1 LIMIT 5",
            "SELECT id, 100 / d FROM (SELECT id, a, b, d, row_number() OVER (PARTITION BY a ORDER BY b DESC) rn FROM div_lim) s WHERE rn = 1 LIMIT 3 OFFSET 2",
        ] {
            assert_matches_old(&mut s, sql, true);
        }
        // Reaching row 6 via OFFSET+LIMIT or via ORDER BY must raise 22012 on both paths.
        for sql in [
            "SELECT id, 100 / d FROM (SELECT id, a, b, d, row_number() OVER (PARTITION BY a ORDER BY b DESC) rn FROM div_lim) s WHERE rn = 1 LIMIT 3 OFFSET 4",
            "SELECT id, 100 / d FROM (SELECT id, a, b, d, row_number() OVER (PARTITION BY a ORDER BY b DESC) rn FROM div_lim) s WHERE rn = 1 ORDER BY a LIMIT 5",
        ] {
            let e_new = s.execute_sql(sql).unwrap_err();
            DISABLE_WINDOW_TOPN.set(true);
            let e_old = s.execute_sql(sql).unwrap_err();
            DISABLE_WINDOW_TOPN.set(false);
            assert_eq!(e_new.sqlstate(), "22012", "{sql}");
            assert_eq!(e_old.sqlstate(), "22012", "{sql}");
        }
        // Same check through a prepared statement with parameterized LIMIT / OFFSET.
        let prep_div = parse_one(
            "SELECT id, 100 / d FROM (SELECT id, a, b, d, row_number() OVER (PARTITION BY a ORDER BY b DESC) rn FROM div_lim) s WHERE rn = 1 LIMIT $1 OFFSET $2",
        )
        .unwrap();
        for params in [
            [Value::Int64(5), Value::Int64(0)],
            [Value::Int64(3), Value::Int64(2)],
        ] {
            WINDOW_TOPN_HITS.set(0);
            let got = s.execute_stmt(&prep_div, &params).unwrap();
            assert_eq!(WINDOW_TOPN_HITS.get(), 1);
            DISABLE_WINDOW_TOPN.set(true);
            let want = s.execute_stmt(&prep_div, &params).unwrap();
            DISABLE_WINDOW_TOPN.set(false);
            assert_eq!(got.columns, want.columns);
            assert_eq!(got.rows, want.rows);
        }
        let fail_params = [Value::Int64(3), Value::Int64(4)];
        let e_new = s.execute_stmt(&prep_div, &fail_params).unwrap_err();
        DISABLE_WINDOW_TOPN.set(true);
        let e_old = s.execute_stmt(&prep_div, &fail_params).unwrap_err();
        DISABLE_WINDOW_TOPN.set(false);
        assert_eq!(e_new.sqlstate(), "22012");
        assert_eq!(e_old.sqlstate(), "22012");

        // 3. Partial index: hits when WHERE matches predicate, falls back when it does not.
        assert_matches_old(
            &mut s,
            "SELECT * FROM (SELECT *, row_number() OVER (PARTITION BY a ORDER BY b DESC) rn FROM partial_t WHERE deleted_at IS NULL) s WHERE rn <= 2",
            true,
        );
        assert_matches_old(
            &mut s,
            "SELECT * FROM (SELECT *, row_number() OVER (PARTITION BY a ORDER BY b DESC) rn FROM partial_t) s WHERE rn = 1",
            false,
        );

        // 4. TEXT and TIMESTAMPTZ partition/order columns with NULLs and NULLS FIRST/LAST.
        for sql in [
            "SELECT * FROM (SELECT *, row_number() OVER (PARTITION BY grp ORDER BY ts DESC) rn FROM rich) s WHERE rn = 1",
            "SELECT * FROM (SELECT *, row_number() OVER (PARTITION BY grp ORDER BY ts DESC NULLS LAST) rn FROM rich) s WHERE rn <= 2",
            "SELECT * FROM (SELECT *, row_number() OVER (PARTITION BY grp ORDER BY ts ASC NULLS FIRST) rn FROM rich) s WHERE rn <= 2 ORDER BY grp NULLS FIRST LIMIT 6",
        ] {
            assert_matches_old(&mut s, sql, true);
        }

        // 5. ENUM partition column (stays safely on old path; exact match including declaration order).
        for sql in [
            "SELECT * FROM (SELECT *, row_number() OVER (PARTITION BY tier ORDER BY b DESC) rn FROM rich) s WHERE rn <= 2",
            "SELECT * FROM (SELECT *, row_number() OVER (PARTITION BY tier ORDER BY b DESC) rn FROM rich) s WHERE rn = 1 ORDER BY tier LIMIT 2",
        ] {
            assert_matches_old(&mut s, sql, false);
        }

        // 6. INCLUDE index.
        assert_matches_old(
            &mut s,
            "SELECT id, a, b, x FROM (SELECT id, a, b, x, row_number() OVER (PARTITION BY a ORDER BY b DESC) rn FROM inc_t) s WHERE rn <= 2 ORDER BY a LIMIT 5",
            true,
        );

        // 7. Short rows (#406: columns added via ALTER TABLE ADD COLUMN DEFAULT).
        for sql in [
            "SELECT id, a, b, tag, note FROM (SELECT id, a, b, tag, note, row_number() OVER (PARTITION BY a ORDER BY b ASC) rn FROM short_t) s WHERE rn <= 2",
            "SELECT id, a, b, tag, note FROM (SELECT id, a, b, tag, note, row_number() OVER (PARTITION BY a ORDER BY b ASC) rn FROM short_t WHERE tag = 77) s WHERE rn = 1",
            "SELECT id, a, b, tag, note FROM (SELECT id, a, b, tag, note, row_number() OVER (PARTITION BY a ORDER BY b DESC) rn FROM short_t WHERE tag = 99) s WHERE rn = 1",
        ] {
            assert_matches_old(&mut s, sql, true);
        }

        // 8. Composite PRIMARY KEY as the ONLY index.
        for sql in [
            "SELECT a, b, x FROM (SELECT a, b, x, row_number() OVER (PARTITION BY a ORDER BY b DESC) rn FROM cpk_t) s WHERE rn = 1",
            "SELECT a, b, x FROM (SELECT a, b, x, row_number() OVER (PARTITION BY a ORDER BY b ASC) rn FROM cpk_t) s WHERE rn <= 3 ORDER BY a DESC LIMIT 6 OFFSET 1",
        ] {
            assert_matches_old(&mut s, sql, true);
        }

        // 9. Row-level security (#420): a role under a policy sees only the newest VISIBLE row
        // per group (`plain_table` returns None -> stays off fast path).
        s.execute_sql(
            "CREATE TABLE rls_t (id INT8 PRIMARY KEY, a INT8, b INT8, visible BOOL);
             INSERT INTO rls_t SELECT i, i % 10, i, (i <= 1000) FROM generate_series(1, 1500) i;
             CREATE INDEX idx_rls_ab ON rls_t (a, b);
             ALTER TABLE rls_t ENABLE ROW LEVEL SECURITY;
             CREATE POLICY only_visible ON rls_t FOR SELECT TO app_user USING (visible);",
        )
        .unwrap();
        s.execute_sql("SET ROLE app_user").unwrap();
        let rls_sql = "SELECT id, a, b, visible FROM (SELECT id, a, b, visible, row_number() OVER (PARTITION BY a ORDER BY b DESC) rn FROM rls_t) s WHERE rn = 1 ORDER BY a";
        assert_matches_old(&mut s, rls_sql, false);
        let rls_res = exec(&mut s, rls_sql);
        assert_eq!(rls_res.rows.len(), 10);
        for row in &rls_res.rows {
            assert_eq!(row[3], Value::Bool(true), "hidden row leaked under RLS");
            assert!(
                matches!(row[2], Value::Int64(b) if (991..=1000).contains(&b)),
                "expected newest visible row per group, got {:?}",
                row[2]
            );
        }
        s.execute_sql("RESET ROLE").unwrap();
        // Superuser bypasses ENABLE without FORCE and uses the fast path.
        assert_matches_old(&mut s, rls_sql, true);
    }

    #[test]
    fn random_topn_queries_match_old_path() {
        let store = new_store();
        let mut s = Session::new(store, "main");
        s.execute_sql(
            "CREATE TYPE rnd_tier AS ENUM ('low', 'mid', 'high');
            CREATE TABLE t (
                id INT8 PRIMARY KEY,
                a INT8,
                b INT8,
                x INT8,
                tag TEXT,
                grp TEXT,
                ts TIMESTAMPTZ,
                tier rnd_tier,
                deleted_at TIMESTAMPTZ
            );
            INSERT INTO t SELECT
                i,
                CASE WHEN i % 25 = 0 THEN NULL ELSE (i * 3) % 15 END,
                CASE WHEN i % 19 = 0 THEN NULL ELSE ((i * 7919) % 300) / 5 END,
                (i * 37) % 100,
                CASE WHEN i % 4 = 0 THEN 'a' ELSE 'b' END,
                CASE WHEN i % 21 = 0 THEN NULL ELSE 'k' || ((i % 12)::text) END,
                CASE WHEN i % 29 = 0 THEN NULL ELSE ('2025-01-01 00:00:00+00'::timestamptz + ((i * 53) % 400) * INTERVAL '1 minute') END,
                CASE i % 3 WHEN 0 THEN 'low'::rnd_tier WHEN 1 THEN 'mid'::rnd_tier ELSE 'high'::rnd_tier END,
                CASE WHEN i % 6 = 0 THEN '2025-04-01 00:00:00+00'::timestamptz ELSE NULL END
            FROM generate_series(1, 1500) i;
            ALTER TABLE t ADD COLUMN added INT8 DEFAULT 42;
            INSERT INTO t SELECT
                i,
                CASE WHEN i % 25 = 0 THEN NULL ELSE (i * 3) % 15 END,
                CASE WHEN i % 19 = 0 THEN NULL ELSE ((i * 7919) % 300) / 5 END,
                (i * 37) % 100,
                CASE WHEN i % 4 = 0 THEN 'a' ELSE 'b' END,
                CASE WHEN i % 21 = 0 THEN NULL ELSE 'k' || ((i % 12)::text) END,
                CASE WHEN i % 29 = 0 THEN NULL ELSE ('2025-01-01 00:00:00+00'::timestamptz + ((i * 53) % 400) * INTERVAL '1 minute') END,
                CASE i % 3 WHEN 0 THEN 'low'::rnd_tier WHEN 1 THEN 'mid'::rnd_tier ELSE 'high'::rnd_tier END,
                CASE WHEN i % 6 = 0 THEN '2025-04-01 00:00:00+00'::timestamptz ELSE NULL END,
                7
            FROM generate_series(1501, 2000) i;
            CREATE INDEX idx_ab ON t (a, b) INCLUDE (x);
            CREATE INDEX idx_grp_ts ON t (grp, ts);
            CREATE INDEX idx_live_ab ON t (a, b) WHERE deleted_at IS NULL;
            CREATE INDEX idx_tier_b ON t (tier, b);
            CREATE TABLE cpk (a INT8 NOT NULL, b INT8 NOT NULL, x INT8, PRIMARY KEY (a, b));
            INSERT INTO cpk SELECT i % 15, i, (i * 17) % 90 FROM generate_series(1, 2000) i;",
        )
        .unwrap();

        let mut seed: u64 = 0xfeed_beef_9876_5432;
        let mut next = || -> usize {
            seed = seed.wrapping_mul(6364136223846793005).wrapping_add(1);
            (seed >> 33) as usize
        };

        let mut hits = 0usize;
        const QUERIES: usize = 120;
        for q in 0..QUERIES {
            let mode = next() % 5;
            let rn_cond = match next() % 5 {
                0 => "rn = 1",
                1 => "rn <= 2",
                2 => "rn <= 3",
                3 => "rn < 3",
                _ => "rn = 2",
            };
            let sql = match mode {
                0 | 1 => {
                    // Main table `t` on (a, b) with INCLUDE, partial index, short rows, swapped aliases, outer exprs.
                    let inner_ord = match next() % 6 {
                        0 => "ORDER BY b DESC",
                        1 => "ORDER BY b ASC",
                        2 => "ORDER BY b DESC NULLS LAST",
                        3 => "ORDER BY b ASC NULLS FIRST",
                        4 => "ORDER BY b DESC, id DESC",
                        _ => "ORDER BY b DESC, x ASC",
                    };
                    let inner_wh = match next() % 5 {
                        0 => "",
                        1 => "WHERE tag = 'b'",
                        2 => "WHERE deleted_at IS NULL",
                        3 => "WHERE added = 42",
                        _ => "WHERE a >= 2 AND a <= 10",
                    };
                    let outer_extra = match next() % 3 {
                        0 => "",
                        1 => " AND x >= 10",
                        _ => " AND b IS NOT NULL",
                    };
                    let (outer_proj, outer_tail) = match next() % 6 {
                        0 => ("*", ""),
                        1 => ("id, a, b + 1 AS b1, added", "ORDER BY a LIMIT 5"),
                        2 => ("id, b AS a", "ORDER BY a DESC LIMIT 5"),
                        3 => ("*", "ORDER BY a DESC LIMIT 7 OFFSET 2"),
                        4 => ("*", "ORDER BY a NULLS FIRST, rn LIMIT 6"),
                        _ => ("id, a, b", "ORDER BY id DESC LIMIT 10"),
                    };
                    format!(
                        "SELECT {outer_proj} FROM (SELECT id, a, b, x, added, row_number() OVER (PARTITION BY a {inner_ord}) rn FROM t {inner_wh}) s WHERE {rn_cond}{outer_extra} {outer_tail}"
                    )
                }
                2 => {
                    // TEXT partition + TIMESTAMPTZ order
                    let inner_ord = match next() % 4 {
                        0 => "ORDER BY ts DESC",
                        1 => "ORDER BY ts ASC",
                        2 => "ORDER BY ts DESC NULLS LAST",
                        _ => "ORDER BY ts ASC NULLS FIRST",
                    };
                    let outer_proj = if next().is_multiple_of(2) {
                        "id, grp, to_char(ts, 'YYYY-MM-DD HH24:MI') AS fmt"
                    } else {
                        "*"
                    };
                    let outer_tail = match next() % 3 {
                        0 => "",
                        1 => "ORDER BY grp NULLS FIRST LIMIT 6",
                        _ => "ORDER BY grp DESC LIMIT 5 OFFSET 1",
                    };
                    format!(
                        "SELECT {outer_proj} FROM (SELECT id, grp, ts, row_number() OVER (PARTITION BY grp {inner_ord}) rn FROM t) s WHERE {rn_cond} {outer_tail}"
                    )
                }
                3 => {
                    // ENUM partition column
                    let outer_tail = if next().is_multiple_of(2) {
                        "ORDER BY tier LIMIT 2"
                    } else {
                        ""
                    };
                    format!(
                        "SELECT id, tier, b FROM (SELECT id, tier, b, row_number() OVER (PARTITION BY tier ORDER BY b DESC) rn FROM t) s WHERE {rn_cond} {outer_tail}"
                    )
                }
                _ => {
                    // Composite PRIMARY KEY as only index
                    let inner_ord = if next().is_multiple_of(2) {
                        "ORDER BY b DESC"
                    } else {
                        "ORDER BY b ASC"
                    };
                    let outer_tail = match next() % 3 {
                        0 => "",
                        1 => "ORDER BY a LIMIT 5",
                        _ => "ORDER BY a DESC LIMIT 6 OFFSET 1",
                    };
                    format!(
                        "SELECT a, b, x + 1 AS x1 FROM (SELECT a, b, x, row_number() OVER (PARTITION BY a {inner_ord}) rn FROM cpk) s WHERE {rn_cond} {outer_tail}"
                    )
                }
            };
            WINDOW_TOPN_HITS.set(0);
            let got = exec(&mut s, &sql);
            hits += WINDOW_TOPN_HITS.get();
            DISABLE_WINDOW_TOPN.set(true);
            let want = exec(&mut s, &sql);
            DISABLE_WINDOW_TOPN.set(false);
            assert_eq!(got.columns, want.columns, "columns mismatch #{q}: {sql}");
            assert_eq!(got.rows, want.rows, "rows mismatch #{q}: {sql}");
        }
        assert!(
            hits >= QUERIES / 2,
            "expected fast path on at least half of random queries, got {hits}/{QUERIES}"
        );
    }
}
