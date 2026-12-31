//! Index group-skip execution for `SELECT DISTINCT ON (...)` queries:
//! `SELECT DISTINCT ON (P) ... FROM t [WHERE ...] ORDER BY P [, O ...] [LIMIT ...] [OFFSET ...]`.
//!
//! Reuses the shared [`super::group_skip`] index walker with `per_group = 1` so Kvist jumps
//! directly from group to group in O(log N) instead of reading, sorting, and deduplicating the
//! whole table.

use super::group_skip::{GroupSkipOutcome, GroupSkipSpec, OuterGroupOrder};
use super::group_topk::GroupTopKSpec;
use super::ordered::is_sortable_column;
use super::select::SortKey;
use super::topk::MAX_TOPK_CAP;
use super::window_order_limit::{
    is_infallible_pred, is_infallible_value_expr, is_pure_tree, table_col,
};
use super::*;
use crate::interrupt::with_budget;

#[cfg(test)]
thread_local! {
    /// Counts executions of the group-skip `DISTINCT ON` fast path.
    pub(crate) static DISTINCT_ON_HITS: Cell<usize> = const { Cell::new(0) };
    /// Forces the fast path off so tests can compare against the general path.
    pub(crate) static DISABLE_DISTINCT_ON: Cell<bool> = const { Cell::new(false) };
    /// Optional test hook invoked inside the budgeted group-skip block.
    pub(crate) static BEFORE_DISTINCT_ON_SCAN: RefCell<Option<Box<dyn FnMut()>>> = const { RefCell::new(None) };
}

/// Map each expanded visible projection item (excluding `plan.hidden`) to its underlying table
/// column when it is a plain column reference.
fn visible_projection_tcols(
    projection: &[SelectItem],
    hidden_len: usize,
    table: &TableSchema,
    alias: Option<&str>,
) -> Option<Vec<Option<usize>>> {
    let visible_len = projection.len().checked_sub(hidden_len)?;
    let mut out = Vec::new();
    for item in &projection[..visible_len] {
        match item {
            SelectItem::Wildcard => {
                for ci in 0..table.columns.len() {
                    out.push(Some(ci));
                }
            }
            SelectItem::QualifiedWildcard(q) => {
                let qual = alias.unwrap_or(&table.name);
                if !q.eq_ignore_ascii_case(qual) {
                    return None;
                }
                for ci in 0..table.columns.len() {
                    out.push(Some(ci));
                }
            }
            SelectItem::Expr { expr, .. } => {
                out.push(table_col(expr, table, alias));
            }
        }
    }
    Some(out)
}

impl Session {
    /// Try executing a `SELECT DISTINCT ON (...)` query via the shared index group-skip walker.
    /// Returns `Ok(None)` to fall back to the general path.
    #[inline(never)]
    #[allow(clippy::too_many_arguments)]
    pub(super) fn try_exec_distinct_on(
        &self,
        body: &SetExpr,
        plan: &OutputPlan,
        order_by: &[OrderByExpr],
        enum_keys: &[Option<EnumType>],
        (lim_val, off_val): (Option<usize>, usize),
        params: &[Value],
        ctes: &CteMap,
    ) -> SqlResult<Option<QueryResult>> {
        #[cfg(test)]
        if DISABLE_DISTINCT_ON.get() {
            return Ok(None);
        }
        let SetExpr::Select(sel) = body else {
            return Ok(None);
        };
        if !(self.in_statement || self.tx.is_some())
            || !self.outer().is_empty()
            || self.is_historical_read()
            || self.is_tracking_reads()
            || self.needs_ctid.get()
            || self.read_all_columns.get()
            || plan.distinct_on.is_empty()
            || order_by.is_empty()
            || order_by.len() != plan.sort.len()
            || enum_keys.iter().any(Option::is_some)
            || !sel.group_by.is_empty()
            || sel.having.is_some()
            || has_aggregates(sel)
            || sel.from.len() != 1
            || !sel.joins.is_empty()
        {
            return Ok(None);
        }

        // On the old path, projection runs on all matching rows before DISTINCT ON deduplication,
        // so every projection item (including hidden ORDER BY / DISTINCT ON keys) must be pure,
        // infallible, and free of windows/aggregates/SRFs.
        for item in &sel.projection {
            if let SelectItem::Expr { expr, .. } = item
                && (!is_pure_tree(expr)
                    || !is_infallible_value_expr(expr)
                    || contains_window(expr)
                    || contains_aggregate(expr)
                    || contains_grouping(expr)
                    || contains_srf(expr))
            {
                return Ok(None);
            }
        }
        if sel
            .where_clause
            .as_ref()
            .is_some_and(|wc| !is_pure_tree(wc))
        {
            return Ok(None);
        }

        // `plain_table` returns None for RLS-guarded tables, views, CTEs, subqueries, and
        // table-level `AS OF`, safely keeping them on the general path.
        let Some((qual, table)) = self.plain_table(&sel.from[0], ctes)? else {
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
        let alias = match &sel.from[0] {
            TableFactor::Table { alias, .. } => alias.as_deref(),
            _ => None,
        };

        // Resolve `plan.distinct_on` and `plan.sort` keys to plain table columns.
        let Some(vis_tcols) =
            visible_projection_tcols(&sel.projection, plan.hidden.len(), &table, alias)
        else {
            return Ok(None);
        };
        let hidden_tcols: Vec<Option<usize>> = plan
            .hidden
            .iter()
            .map(|e| table_col(e, &table, alias))
            .collect();
        let resolve_key = |k: &SortKey| -> Option<usize> {
            match k {
                SortKey::Column(i) => vis_tcols.get(*i).copied().flatten(),
                SortKey::Hidden(h) => hidden_tcols.get(*h).copied().flatten(),
                SortKey::Expr => None,
            }
        };

        let mut part_cols = Vec::with_capacity(plan.distinct_on.len());
        for k in &plan.distinct_on {
            let Some(c) = resolve_key(k) else {
                return Ok(None);
            };
            if !part_cols.contains(&c) {
                part_cols.push(c);
            }
        }

        // Split `order_by` into the leading group columns (`outer_cols`) and the per-group
        // tie-breaking order (`inner_order`).
        let mut outer_cols: Vec<(usize, bool, Option<bool>)> = Vec::with_capacity(part_cols.len());
        let mut seen_outer: Vec<usize> = Vec::with_capacity(part_cols.len());
        let mut inner_start = 0usize;
        for (idx, (k, ob)) in plan.sort.iter().zip(order_by).enumerate() {
            let Some(c) = resolve_key(k) else {
                return Ok(None);
            };
            if !part_cols.contains(&c) {
                break;
            }
            if !seen_outer.contains(&c) {
                seen_outer.push(c);
                outer_cols.push((c, ob.asc, ob.nulls_first));
            }
            inner_start = idx + 1;
        }
        if outer_cols.len() != part_cols.len() {
            return Ok(None);
        }

        let mut inner_order = Vec::with_capacity(order_by.len().saturating_sub(inner_start));
        let mut inner_tcols = Vec::with_capacity(order_by.len().saturating_sub(inner_start));
        for (k, ob) in plan.sort[inner_start..]
            .iter()
            .zip(&order_by[inner_start..])
        {
            let Some(c) = resolve_key(k) else {
                return Ok(None);
            };
            inner_tcols.push(c);
            inner_order.push(OrderByExpr {
                expr: Expr::Identifier(table.columns[c].name.clone()),
                asc: ob.asc,
                nulls_first: ob.nulls_first,
            });
        }

        // Reject types that cannot be ordered via index keys (e.g. JSON, JSONB, arrays) before
        // the `LIMIT 0` shortcut so errors and results always match the general path.
        if !part_cols
            .iter()
            .chain(&inner_tcols)
            .all(|&c| is_sortable_column(&table.columns[c]))
        {
            return Ok(None);
        }

        let names = column_bindings(&table, qual);
        let types = column_types(&table);
        let sel_cow = self.with_enum_order(sel, params, ctes)?;
        let sel = sel_cow.as_ref();
        let resolved_where = match &sel.where_clause {
            Some(wc) => {
                if !is_infallible_pred(wc, &names, &types, params) {
                    return Ok(None);
                }
                Some(self.resolve_condition(wc, "WHERE", &names, &types, ctes)?)
            }
            None => None,
        };
        let folded_where = resolved_where
            .as_deref()
            .map(|c| self.condition_for_indexes((&table, qual), c, params));
        let wc = folded_where.as_deref();

        if self.limit_depends_on_time(wc, &inner_order, (&table, alias), params) {
            return Ok(None);
        }

        let resolved_sel = self.resolve_select(sel, &names, &types, ctes)?;
        let col_infos = self.select_columns(&resolved_sel.projection, &names, &types, ctes);
        if col_infos.iter().any(|(_, t)| t.is_none()) {
            return Ok(None);
        }

        // LIMIT 0: return empty result with exact output columns.
        if lim_val == Some(0) {
            let (mut cols, _) = self.project_items(
                &resolved_sel.projection,
                &names,
                &types,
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
            DISTINCT_ON_HITS.set(DISTINCT_ON_HITS.get() + 1);
            return Ok(Some(QueryResult::rows(cols, Vec::new())));
        }

        let outer_order = lim_val
            .map(|lim| off_val.saturating_add(lim))
            .filter(|&cap| cap > 0 && cap <= MAX_TOPK_CAP)
            .map(|row_limit| OuterGroupOrder {
                cols: outer_cols,
                row_limit,
            });

        let tracks_reads =
            (self.tx.as_ref()).is_some_and(|tx| tx.isolation == IsolationLevel::Serializable);

        let used = UsedNames::of(sel, &[], &[]);
        let mut columns = used.columns_of(qual, &table);
        if let Some(where_clause) = wc {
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
                BEFORE_DISTINCT_ON_SCAN.with_borrow_mut(|hook| {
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
                        order_by: &inner_order,
                        where_clause: wc,
                        per_group: 1,
                        outer_order,
                        columns,
                        params,
                        tracks_reads,
                        rough_rows,
                    };
                    match group_skip::run(self, gspec, view)? {
                        GroupSkipOutcome::Hit(mut res) => {
                            self.count_read(view, table.id, Some(res.seen))?;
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
                if rough_rows < group_topk::MIN_TABLE_ROWS {
                    return Ok(None);
                }
                let Some(base) = fallback_base else {
                    return Ok(None);
                };
                let out_mask = UsedNames::output_of(sel)
                    .columns_of(qual, &table)
                    .map_or_else(|| vec![true; table.columns.len()], |c| c.wanted);
                let streamed = self.try_plan(|| {
                    let tspec = GroupTopKSpec {
                        table: &table,
                        alias,
                        qual,
                        partition_cols: &part_cols,
                        order_by: &inner_order,
                        where_clause: wc,
                        per_group: 1,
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

        let raw_rows: Vec<Vec<Value>> = group_rows.into_iter().map(|gr| gr.row).collect();
        let (mut cols, mut out_rows) = self.project_items(
            &resolved_sel.projection,
            &names,
            &types,
            raw_rows,
            None,
            params,
            ctes,
        )?;
        drop(_group_mem);
        let width = cols.len().saturating_sub(plan.hidden.len());
        if !cols.is_empty() {
            plan.check_width(width)?;
        }
        if !plan.sort.is_empty() {
            let bound = lim_val.map(|lim| (lim, off_val));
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
            DISTINCT_ON_HITS.set(DISTINCT_ON_HITS.get() + 1);
        }
        Ok(Some(QueryResult::rows(cols, out_rows)))
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::executor::window_topn::{DISABLE_WINDOW_TOPN, WINDOW_TOPN_HITS};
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
        DISTINCT_ON_HITS.set(0);
        group_topk::GROUP_TOPK_HITS.set(0);
        let got = exec(s, sql);
        let hits = DISTINCT_ON_HITS.get();
        if expect_hit {
            assert_eq!(hits, 1, "expected DISTINCT ON fast path hit for: {sql}");
            assert_eq!(
                group_topk::GROUP_TOPK_HITS.get(),
                0,
                "indexed DISTINCT ON must use group_skip, not group_topk: {sql}"
            );
        } else {
            assert_eq!(hits, 0, "expected DISTINCT ON fallback for: {sql}");
        }
        DISABLE_DISTINCT_ON.set(true);
        let want = exec(s, sql);
        DISABLE_DISTINCT_ON.set(false);
        assert_eq!(got.columns, want.columns, "columns mismatch: {sql}");
        assert_eq!(got.rows, want.rows, "rows mismatch: {sql}");
    }

    #[test]
    fn distinct_on_core_ties_nulls_extra_order_and_fallbacks() {
        let store = new_store();
        let mut s = Session::new(store, "main");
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
            CREATE INDEX idx_acb ON t (a, c, b);
            CREATE INDEX idx_a_only ON t (a);
            CREATE TABLE other (a INT8 PRIMARY KEY, label TEXT);
            INSERT INTO other SELECT i, 'lbl' || i::text FROM generate_series(0, 20) i;",
        )
        .unwrap();

        for sql in [
            "SELECT DISTINCT ON (a) * FROM t ORDER BY a, b DESC",
            "SELECT DISTINCT ON (a) id, a, b FROM t ORDER BY a ASC, b ASC",
            "SELECT DISTINCT ON (a) id, a, b FROM t ORDER BY a DESC, b DESC",
            "SELECT DISTINCT ON (a) id, a, b FROM t ORDER BY a DESC NULLS LAST, b DESC NULLS LAST LIMIT 6 OFFSET 2",
            "SELECT DISTINCT ON (a) id, a, b FROM t ORDER BY a ASC NULLS FIRST, b ASC NULLS FIRST LIMIT 5",
            // Hidden DISTINCT ON / ORDER BY columns
            "SELECT DISTINCT ON (a) id, b FROM t ORDER BY a, b DESC LIMIT 5",
            "SELECT DISTINCT ON (a) id FROM t ORDER BY a, b DESC LIMIT 5",
            // Positional and aliased references
            "SELECT DISTINCT ON (2) id, a, b AS ts FROM t ORDER BY 2, ts DESC LIMIT 6",
            // Extra ORDER BY columns after the index columns (partial inner order)
            "SELECT DISTINCT ON (a) id, a, b, x FROM t ORDER BY a, b DESC, x DESC",
            "SELECT DISTINCT ON (a) id, a, b, x FROM t ORDER BY a, b ASC, x ASC LIMIT 7",
            // Multi-column DISTINCT ON and permutation in ORDER BY
            "SELECT DISTINCT ON (a, c) id, a, c, b FROM t ORDER BY a, c, b DESC",
            "SELECT DISTINCT ON (a, c) id, a, c, b FROM t ORDER BY c DESC, a ASC, b DESC",
            // Leading ORDER BY with no inner ORDER BY uses idx_a_only (exact row_key tie order)
            "SELECT DISTINCT ON (a) id, a, b FROM t ORDER BY a",
            // WHERE filter
            "SELECT DISTINCT ON (a) id, a, b FROM t WHERE status = 'active' ORDER BY a, b DESC",
            // LIMIT 0
            "SELECT DISTINCT ON (a) id, a, b FROM t ORDER BY a, b DESC LIMIT 0",
        ] {
            assert_matches_old(&mut s, sql, true);
        }

        // Cases that must stay on the old path and still return identical rows.
        for sql in [
            // Without ORDER BY
            "SELECT DISTINCT ON (a) id, a, b FROM t",
            // ORDER BY does not cover all DISTINCT ON columns
            "SELECT DISTINCT ON (a, c) id, a, c, b FROM t ORDER BY a",
            // Unindexed inner ORDER BY column
            "SELECT DISTINCT ON (a) id, a, x FROM t ORDER BY a, x DESC",
            // Expression in DISTINCT ON, SELECT, or ORDER BY
            "SELECT DISTINCT ON (a + 1) id, a, b FROM t ORDER BY a + 1, b DESC",
            "SELECT DISTINCT ON (a) id, a, b + 1 AS b1 FROM t ORDER BY a, b DESC",
            "SELECT DISTINCT ON (a) id, a, b FROM t ORDER BY a, b + 1 DESC",
            // Join
            "SELECT DISTINCT ON (t.a) t.id, t.a, t.b, other.label FROM t JOIN other ON t.a = other.a ORDER BY t.a, t.b DESC",
        ] {
            assert_matches_old(&mut s, sql, false);
        }

        // Selective lookup on a different index (`WHERE x = 42`) must stay on the lookup index
        // rather than wasting point lookups across `(a, b)`.
        s.execute_sql("CREATE INDEX idx_t_x ON t (x)").unwrap();
        assert_matches_old(
            &mut s,
            "SELECT DISTINCT ON (a) id, a, b FROM t WHERE x = 42 ORDER BY a, b DESC",
            false,
        );

        // FOR UPDATE is rejected identically to the old path (0A000).
        let err_for_upd = s
            .execute_sql("SELECT DISTINCT ON (a) id, a, b FROM t ORDER BY a, b DESC FOR UPDATE")
            .unwrap_err();
        DISABLE_DISTINCT_ON.set(true);
        let err_old = s
            .execute_sql("SELECT DISTINCT ON (a) id, a, b FROM t ORDER BY a, b DESC FOR UPDATE")
            .unwrap_err();
        DISABLE_DISTINCT_ON.set(false);
        assert_eq!(err_for_upd.sqlstate(), err_old.sqlstate());
        assert_eq!(err_for_upd.sqlstate(), "0A000");

        // Error in skipped row's SELECT expression must still raise 22012 (stays on old path).
        DISTINCT_ON_HITS.set(0);
        let err = s
            .execute_sql("SELECT DISTINCT ON (a) id, 1 / (id - 500) FROM t ORDER BY a, b DESC")
            .unwrap_err();
        assert_eq!(DISTINCT_ON_HITS.get(), 0);
        assert_eq!(err.sqlstate(), "22012");
    }

    #[test]
    fn distinct_on_rls_types_partial_include_short_cpk_tx_serializable() {
        let store = new_store();
        let mut s = Session::new(store.clone(), "main");
        s.execute_sql(
            "CREATE TYPE don_tier AS ENUM ('gold', 'silver', 'bronze');
             CREATE TABLE rich (
                 id INT8 PRIMARY KEY,
                 a INT8,
                 b INT8,
                 grp TEXT,
                 ts TIMESTAMPTZ,
                 tier don_tier,
                 deleted_at TIMESTAMPTZ,
                 x INT8
             );
             INSERT INTO rich SELECT
                 i, i % 15, (i * 31) % 200,
                 CASE WHEN i % 17 = 0 THEN NULL ELSE 'g' || ((i % 12)::text) END,
                 CASE WHEN i % 23 = 0 THEN NULL ELSE ('2025-01-01 00:00:00+00'::timestamptz + ((i * 37) % 500) * INTERVAL '1 hour') END,
                 CASE i % 3 WHEN 0 THEN 'gold'::don_tier WHEN 1 THEN 'silver'::don_tier ELSE 'bronze'::don_tier END,
                 CASE WHEN i % 5 = 0 THEN '2025-02-01 00:00:00+00'::timestamptz ELSE NULL END,
                 (i * 13) % 90
             FROM generate_series(1, 1500) i;
             ALTER TABLE rich ADD COLUMN added INT8 DEFAULT 77;
             INSERT INTO rich SELECT
                 i, i % 15, (i * 31) % 200,
                 CASE WHEN i % 17 = 0 THEN NULL ELSE 'g' || ((i % 12)::text) END,
                 CASE WHEN i % 23 = 0 THEN NULL ELSE ('2025-01-01 00:00:00+00'::timestamptz + ((i * 37) % 500) * INTERVAL '1 hour') END,
                 CASE i % 3 WHEN 0 THEN 'gold'::don_tier WHEN 1 THEN 'silver'::don_tier ELSE 'bronze'::don_tier END,
                 CASE WHEN i % 5 = 0 THEN '2025-02-01 00:00:00+00'::timestamptz ELSE NULL END,
                 (i * 13) % 90,
                 99
             FROM generate_series(1501, 2000) i;
             CREATE INDEX idx_rich_ab ON rich (a, b) INCLUDE (x);
             CREATE INDEX idx_rich_grp_ts ON rich (grp, ts);
             CREATE INDEX idx_rich_tier_b ON rich (tier, b);

             CREATE TABLE partial_t (id INT8 PRIMARY KEY, a INT8, b INT8, deleted_at TIMESTAMPTZ);
             INSERT INTO partial_t SELECT i, i % 10, (i * 19) % 500,
                 CASE WHEN i % 4 = 0 THEN '2025-03-01 00:00:00+00'::timestamptz ELSE NULL END
             FROM generate_series(1, 2000) i;
             CREATE INDEX idx_partial_live ON partial_t (a, b) WHERE deleted_at IS NULL;

             CREATE TABLE cpk_t (a INT8 NOT NULL, b INT8 NOT NULL, x INT8, PRIMARY KEY (a, b));
             INSERT INTO cpk_t SELECT i % 15, i, (i * 11) % 70 FROM generate_series(1, 2000) i;

             CREATE TABLE npk (a INT8, b INT8, x INT8);
             INSERT INTO npk SELECT i % 10, (i * 7) % 30, i FROM generate_series(1, 1500) i;
             CREATE INDEX idx_npk_ab ON npk (a, b);

             CREATE TABLE rls_t (id INT8 PRIMARY KEY, a INT8, b INT8, visible BOOL);
             INSERT INTO rls_t SELECT i, i % 10, i, (i <= 1000) FROM generate_series(1, 1500) i;
             CREATE INDEX idx_rls_ab ON rls_t (a, b);
             ALTER TABLE rls_t ENABLE ROW LEVEL SECURITY;
             CREATE POLICY only_visible ON rls_t FOR SELECT TO app_user USING (visible);

             CREATE TABLE log (v INT);",
        )
        .unwrap();

        // Alias swap (`b AS a`): DISTINCT ON (a) resolves to output column `b`, so must match old path.
        assert_matches_old(
            &mut s,
            "SELECT DISTINCT ON (a) id, b AS a FROM rich ORDER BY a, id DESC LIMIT 5",
            false,
        );
        // TEXT/TIMESTAMPTZ, INCLUDE, short rows, partial index, composite PK, no-PK.
        for sql in [
            "SELECT DISTINCT ON (grp) id, grp, ts, added FROM rich ORDER BY grp NULLS FIRST, ts DESC NULLS LAST LIMIT 6",
            "SELECT DISTINCT ON (a) id, a, b, x, added FROM rich WHERE added = 77 ORDER BY a, b DESC",
            "SELECT DISTINCT ON (a) id, a, b FROM partial_t WHERE deleted_at IS NULL ORDER BY a, b DESC",
            "SELECT DISTINCT ON (a) a, b, x FROM cpk_t ORDER BY a DESC, b DESC LIMIT 5 OFFSET 1",
            "SELECT DISTINCT ON (a) a, b, x FROM cpk_t ORDER BY a",
            "SELECT DISTINCT ON (a) a, b, x FROM npk ORDER BY a, b DESC",
        ] {
            assert_matches_old(&mut s, sql, true);
        }
        // Partial index skipped without predicate; ENUM stays safely on old path.
        for sql in [
            "SELECT DISTINCT ON (a) id, a, b FROM partial_t ORDER BY a, b DESC",
            "SELECT DISTINCT ON (tier) id, tier, b FROM rich ORDER BY tier, b DESC",
        ] {
            assert_matches_old(&mut s, sql, false);
        }

        // Row-Level Security: role under policy sees only newest VISIBLE row per group.
        s.execute_sql("SET ROLE app_user").unwrap();
        let rls_sql = "SELECT DISTINCT ON (a) id, a, b, visible FROM rls_t ORDER BY a, b DESC";
        assert_matches_old(&mut s, rls_sql, false);
        let rls_res = exec(&mut s, rls_sql);
        assert_eq!(rls_res.rows.len(), 10);
        for row in &rls_res.rows {
            assert_eq!(row[3], Value::Bool(true));
            assert!(matches!(row[2], Value::Int64(b) if (991..=1000).contains(&b)));
        }
        s.execute_sql("RESET ROLE").unwrap();
        assert_matches_old(&mut s, rls_sql, true);

        // Open transaction + savepoints on table without PK.
        s.execute_sql("BEGIN").unwrap();
        s.execute_sql("INSERT INTO npk VALUES (0, 999, 99999), (0, 999, 88888)")
            .unwrap();
        s.execute_sql("SAVEPOINT sp1").unwrap();
        s.execute_sql("DELETE FROM npk WHERE a = 1 AND b >= 25")
            .unwrap();
        assert_matches_old(
            &mut s,
            "SELECT DISTINCT ON (a) a, b, x FROM npk ORDER BY a, b DESC",
            true,
        );
        s.execute_sql("ROLLBACK TO SAVEPOINT sp1").unwrap();
        assert_matches_old(
            &mut s,
            "SELECT DISTINCT ON (a) a, b, x FROM npk ORDER BY a, b DESC",
            true,
        );
        s.execute_sql("ROLLBACK").unwrap();

        // SERIALIZABLE conflict (higher b & new group) vs non-conflict (skipped interior).
        let mut s1 = Session::new(store.clone(), "main");
        let mut s2 = Session::new(store.clone(), "main");
        DISTINCT_ON_HITS.set(0);
        s1.execute_sql(
            "BEGIN ISOLATION LEVEL SERIALIZABLE;
             SELECT DISTINCT ON (a) id, a, b FROM rls_t ORDER BY a, b DESC;",
        )
        .unwrap();
        assert_eq!(DISTINCT_ON_HITS.get(), 1);
        s2.execute_sql("INSERT INTO rls_t VALUES (9999, 0, 99999, true)")
            .unwrap();
        s1.execute_sql("INSERT INTO log VALUES (1)").unwrap();
        assert_eq!(s1.execute_sql("COMMIT").unwrap_err().sqlstate(), "40001");

        let mut s1 = Session::new(store.clone(), "main");
        DISTINCT_ON_HITS.set(0);
        s1.execute_sql(
            "BEGIN ISOLATION LEVEL SERIALIZABLE;
             SELECT DISTINCT ON (a) id, a, b FROM rls_t ORDER BY a, b DESC;",
        )
        .unwrap();
        assert_eq!(DISTINCT_ON_HITS.get(), 1);
        s2.execute_sql("INSERT INTO rls_t VALUES (10000, 0, 500, true)")
            .unwrap();
        s1.execute_sql("INSERT INTO log VALUES (2)").unwrap();
        s1.execute_sql("COMMIT").unwrap();

        // Live query stays off fast path.
        DISTINCT_ON_HITS.set(0);
        s.execute_sql(
            "BEGIN; SET LOCAL kvist.track_reads = on;
             SELECT DISTINCT ON (a) id, a, b FROM rls_t ORDER BY a, b DESC;
             COMMIT;",
        )
        .unwrap();
        assert_eq!(DISTINCT_ON_HITS.get(), 0);

        // Prepared statement with parameters.
        let stmt = parse_one(
            "SELECT DISTINCT ON (a) id, a, b FROM rls_t WHERE visible = $1 ORDER BY a, b DESC LIMIT $2 OFFSET $3",
        )
        .unwrap();
        let params = [Value::Bool(false), Value::Int64(5), Value::Int64(1)];
        DISTINCT_ON_HITS.set(0);
        let got = s.execute_stmt(&stmt, &params).unwrap();
        assert_eq!(DISTINCT_ON_HITS.get(), 1);
        DISABLE_DISTINCT_ON.set(true);
        let want = s.execute_stmt(&stmt, &params).unwrap();
        DISABLE_DISTINCT_ON.set(false);
        assert_eq!(got.columns, want.columns);
        assert_eq!(got.rows, want.rows);

        // Session AS OF stays off fast path so later RLS policies are always enforced.
        let pin = exec(&mut s, "SELECT kvist_current_commit()").rows[0][0].to_pg_text();
        s.execute_sql("INSERT INTO rls_t VALUES (20001, 0, 200000, true)")
            .unwrap();
        s.execute_sql(&format!("SET kvist.as_of_commit = {pin}"))
            .unwrap();
        assert_matches_old(&mut s, rls_sql, false);
        s.execute_sql("SET kvist.as_of_commit = 'latest'").unwrap();

        // Real cancellation propagates as 57014.
        let intr = s.interrupt();
        let cancel_handle = Arc::clone(&intr);
        BEFORE_DISTINCT_ON_SCAN.set(Some(Box::new(move || {
            cancel_handle.cancel();
        })));
        let err = s.execute_sql(rls_sql).unwrap_err();
        BEFORE_DISTINCT_ON_SCAN.set(None);
        assert_eq!(err.sqlstate(), "57014");

        // Unorderable / non-index-sortable types (JSON, JSONB, arrays) with LIMIT 0 must give
        // the exact same result or error as the general path (and never take the LIMIT 0 shortcut).
        s.execute_sql(
            "CREATE TABLE unord (id INT8 PRIMARY KEY, j JSON, jb JSONB, arr INT8[], b INT8);
             INSERT INTO unord VALUES (1, '{\"a\":1}', '{\"a\":1}', ARRAY[1,2], 10);",
        )
        .unwrap();
        for sql in [
            "SELECT DISTINCT ON (j) id, j FROM unord ORDER BY j LIMIT 0",
            "SELECT DISTINCT ON (jb) id, jb FROM unord ORDER BY jb LIMIT 0",
            "SELECT DISTINCT ON (arr) id, arr FROM unord ORDER BY arr LIMIT 0",
            "SELECT DISTINCT ON (j) id, j FROM unord ORDER BY j",
        ] {
            DISTINCT_ON_HITS.set(0);
            let got = s.execute_sql(sql);
            assert_eq!(DISTINCT_ON_HITS.get(), 0, "expected fallback for: {sql}");
            DISABLE_DISTINCT_ON.set(true);
            let want = s.execute_sql(sql);
            DISABLE_DISTINCT_ON.set(false);
            match (got, want) {
                (Ok(mut g), Ok(mut w)) => {
                    let g = g.pop().unwrap();
                    let w = w.pop().unwrap();
                    assert_eq!(g.columns, w.columns, "columns mismatch: {sql}");
                    assert_eq!(g.rows, w.rows, "rows mismatch: {sql}");
                }
                (Err(ge), Err(we)) => {
                    assert_eq!(ge.sqlstate(), we.sqlstate(), "sqlstate mismatch: {sql}");
                }
                (g, w) => panic!("result/error mismatch for {sql}: got={g:?} want={w:?}"),
            }
        }

        // LIMIT NULL and parameterized LIMIT $1 with Value::Null behave identically to no LIMIT
        // (hits fast path on large groups, and does NOT early-stop on 1-row groups).
        assert_matches_old(
            &mut s,
            "SELECT DISTINCT ON (a) id, a, b FROM rls_t ORDER BY a, b DESC LIMIT NULL",
            true,
        );
        let prep_null_lim = parse_one(
            "SELECT DISTINCT ON (a) id, a, b FROM rls_t ORDER BY a, b DESC LIMIT $1 OFFSET $2",
        )
        .unwrap();
        let null_params = [Value::Null, Value::Null];
        DISTINCT_ON_HITS.set(0);
        let got = s.execute_stmt(&prep_null_lim, &null_params).unwrap();
        assert_eq!(DISTINCT_ON_HITS.get(), 1);
        DISABLE_DISTINCT_ON.set(true);
        let want = s.execute_stmt(&prep_null_lim, &null_params).unwrap();
        DISABLE_DISTINCT_ON.set(false);
        assert_eq!(got.columns, want.columns);
        assert_eq!(got.rows, want.rows);
        assert_eq!(got.rows.len(), 10);

        s.execute_sql(
            "CREATE TABLE uniq_don (id INT8 PRIMARY KEY, a INT8, b INT8);
             INSERT INTO uniq_don SELECT i, i, i * 2 FROM generate_series(1, 1000) i;
             CREATE INDEX idx_uniq_don_ab ON uniq_don (a, b);",
        )
        .unwrap();
        assert_matches_old(
            &mut s,
            "SELECT DISTINCT ON (a) id, a, b FROM uniq_don ORDER BY a, b DESC LIMIT NULL",
            false,
        );
        let prep_uniq_null =
            parse_one("SELECT DISTINCT ON (a) id, a, b FROM uniq_don ORDER BY a, b DESC LIMIT $1")
                .unwrap();
        DISTINCT_ON_HITS.set(0);
        let got = s.execute_stmt(&prep_uniq_null, &[Value::Null]).unwrap();
        assert_eq!(DISTINCT_ON_HITS.get(), 0);
        DISABLE_DISTINCT_ON.set(true);
        let want = s.execute_stmt(&prep_uniq_null, &[Value::Null]).unwrap();
        DISABLE_DISTINCT_ON.set(false);
        assert_eq!(got.rows.len(), 1000);
        assert_eq!(got.rows, want.rows);
    }

    #[test]
    fn random_distinct_on_queries_match_old_path() {
        let store = new_store();
        let mut s = Session::new(store, "main");
        s.execute_sql(
            "CREATE TYPE rnd_don_tier AS ENUM ('low', 'mid', 'high');
            CREATE TABLE t (
                id INT8 PRIMARY KEY,
                a INT8,
                b INT8,
                x INT8,
                tag TEXT,
                grp TEXT,
                ts TIMESTAMPTZ,
                tier rnd_don_tier,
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
                CASE i % 3 WHEN 0 THEN 'low'::rnd_don_tier WHEN 1 THEN 'mid'::rnd_don_tier ELSE 'high'::rnd_don_tier END,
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
                CASE i % 3 WHEN 0 THEN 'low'::rnd_don_tier WHEN 1 THEN 'mid'::rnd_don_tier ELSE 'high'::rnd_don_tier END,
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

        let mut seed: u64 = 0xcafe_babe_1234_5678;
        let mut next = || -> usize {
            seed = seed.wrapping_mul(6364136223846793005).wrapping_add(1);
            (seed >> 33) as usize
        };

        let mut hits = 0usize;
        const QUERIES: usize = 120;
        for q in 0..QUERIES {
            let mode = next() % 5;
            let sql = match mode {
                0 | 1 => {
                    let a_ord = match next() % 4 {
                        0 => "a ASC",
                        1 => "a DESC",
                        2 => "a ASC NULLS FIRST",
                        _ => "a DESC NULLS LAST",
                    };
                    let b_ord = match next() % 6 {
                        0 => ", b DESC",
                        1 => ", b ASC",
                        2 => ", b DESC NULLS LAST",
                        3 => ", b ASC NULLS FIRST",
                        4 => ", b DESC, id DESC",
                        _ => ", b DESC, x ASC",
                    };
                    let wh = match next() % 5 {
                        0 => "",
                        1 => "WHERE tag = 'b'",
                        2 => "WHERE deleted_at IS NULL",
                        3 => "WHERE added = 42",
                        _ => "WHERE a >= 2 AND a <= 10",
                    };
                    let proj = match next() % 4 {
                        0 => "*",
                        1 => "id, a, b, added",
                        2 => "id, b",
                        _ => "id, a, b + 1 AS b1",
                    };
                    let tail = match next() % 4 {
                        0 => "",
                        1 => "LIMIT 5",
                        2 => "LIMIT 7 OFFSET 2",
                        _ => "LIMIT 0",
                    };
                    format!(
                        "SELECT DISTINCT ON (a) {proj} FROM t {wh} ORDER BY {a_ord}{b_ord} {tail}"
                    )
                }
                2 => {
                    let grp_ord = if next().is_multiple_of(2) {
                        "grp ASC NULLS FIRST"
                    } else {
                        "grp DESC"
                    };
                    let ts_ord = match next() % 4 {
                        0 => "ts DESC",
                        1 => "ts ASC",
                        2 => "ts DESC NULLS LAST",
                        _ => "ts ASC NULLS FIRST",
                    };
                    let tail = if next().is_multiple_of(2) {
                        "LIMIT 6 OFFSET 1"
                    } else {
                        ""
                    };
                    format!(
                        "SELECT DISTINCT ON (grp) id, grp, ts FROM t ORDER BY {grp_ord}, {ts_ord} {tail}"
                    )
                }
                3 => {
                    let tail = if next().is_multiple_of(2) {
                        "LIMIT 2"
                    } else {
                        ""
                    };
                    format!(
                        "SELECT DISTINCT ON (tier) id, tier, b FROM t ORDER BY tier, b DESC {tail}"
                    )
                }
                _ => {
                    let ord = match next() % 3 {
                        0 => "a ASC, b DESC",
                        1 => "a DESC, b ASC",
                        _ => "a ASC",
                    };
                    let tail = match next() % 3 {
                        0 => "",
                        1 => "LIMIT 5",
                        _ => "LIMIT 6 OFFSET 1",
                    };
                    format!("SELECT DISTINCT ON (a) a, b, x FROM cpk ORDER BY {ord} {tail}")
                }
            };
            DISTINCT_ON_HITS.set(0);
            let got = exec(&mut s, &sql);
            hits += DISTINCT_ON_HITS.get();
            DISABLE_DISTINCT_ON.set(true);
            let want = exec(&mut s, &sql);
            DISABLE_DISTINCT_ON.set(false);
            assert_eq!(got.columns, want.columns, "columns mismatch #{q}: {sql}");
            assert_eq!(got.rows, want.rows, "rows mismatch #{q}: {sql}");
        }
        assert!(
            hits >= QUERIES / 2,
            "expected DISTINCT ON fast path on at least half of random queries, got {hits}/{QUERIES}"
        );
    }

    #[test]
    fn competing_index_selectivity_both_shapes() {
        let store = new_store();
        let mut s = Session::new(store, "main");
        // 10,000 rows, 10 groups (1,000 rows/group):
        // - status: 90% 'active' (9,000 rows), 10% 'pending' (1,000 rows)
        // - tier: 1% 'rare' (100 rows), 99% 'normal'
        // - uid: 200 distinct values -> ~50 rows per uid
        s.execute_sql(
            "CREATE TABLE t_sel (
                id INT8 PRIMARY KEY,
                a INT8,
                b INT8,
                status TEXT,
                tier TEXT,
                uid INT8
            );
            INSERT INTO t_sel SELECT
                i,
                (i - 1) % 10,
                i,
                CASE WHEN ((i - 1) / 10) % 10 = 0 THEN 'pending' ELSE 'active' END,
                CASE WHEN ((i - 1) / 10) % 100 = 0 THEN 'rare' ELSE 'normal' END,
                ((i - 1) / 10) % 200
            FROM generate_series(1, 10000) i;
            CREATE INDEX idx_sel_ab ON t_sel (a, b);
            CREATE INDEX idx_sel_status ON t_sel (status);
            CREATE INDEX idx_sel_tier ON t_sel (tier);
            CREATE INDEX idx_sel_uid ON t_sel (uid);",
        )
        .unwrap();

        let explain = |s: &mut Session, sql: &str| -> String {
            exec(s, &format!("EXPLAIN {sql}"))
                .rows
                .into_iter()
                .map(|r| r[0].to_pg_text())
                .collect::<Vec<_>>()
                .join("\n")
        };

        // Verify what plan_table_scan chooses at 90%, 10%, 1%, and ~50 rows.
        let p90 = explain(&mut s, "SELECT * FROM t_sel WHERE status = 'active'");
        let p10 = explain(&mut s, "SELECT * FROM t_sel WHERE status = 'pending'");
        let p1 = explain(&mut s, "SELECT * FROM t_sel WHERE tier = 'rare'");
        let p50 = explain(&mut s, "SELECT * FROM t_sel WHERE uid = 1");
        assert!(p90.contains("SeqScan"), "expected SeqScan at 90%: {p90}");
        assert!(
            p10.contains("idx_sel_status"),
            "expected idx_sel_status at 10%: {p10}"
        );
        assert!(
            p1.contains("idx_sel_tier"),
            "expected idx_sel_tier at 1%: {p1}"
        );
        assert!(
            p50.contains("idx_sel_uid"),
            "expected idx_sel_uid at ~50 rows: {p50}"
        );

        let check_rn1 = |s: &mut Session, sql: &str, expect_hit: bool| {
            WINDOW_TOPN_HITS.set(0);
            let got = exec(s, sql);
            let hits = WINDOW_TOPN_HITS.get();
            assert_eq!(
                hits,
                usize::from(expect_hit),
                "row_number() hit mismatch for: {sql}"
            );
            DISABLE_WINDOW_TOPN.set(true);
            let want = exec(s, sql);
            DISABLE_WINDOW_TOPN.set(false);
            assert_eq!(got.columns, want.columns, "columns mismatch: {sql}");
            assert_eq!(got.rows, want.rows, "rows mismatch: {sql}");
        };

        // Common values (90% SeqScan AND 10% IndexScan) must use group skip on BOTH shapes;
        // rare values (~50 rows on idx_sel_uid, 1% = 100 rows on idx_sel_tier) must yield to lookup.
        for (pred, expect_hit) in [
            ("status = 'active'", true),
            ("status = 'pending'", true),
            ("uid = 1", false),
            ("a = 1 AND uid = 1", false),
            ("tier = 'rare'", false),
        ] {
            let don_sql = format!(
                "SELECT DISTINCT ON (a) id, a, b FROM t_sel WHERE {pred} ORDER BY a, b DESC"
            );
            let rn_sql = format!(
                "SELECT id, a, b FROM (SELECT id, a, b, row_number() OVER (PARTITION BY a ORDER BY b DESC) rn FROM t_sel WHERE {pred}) s WHERE rn = 1"
            );
            assert_matches_old(&mut s, &don_sql, expect_hit);
            check_rn1(&mut s, &rn_sql, expect_hit);
        }

        // Under SERIALIZABLE, a competing index (even 10%) still yields unconditionally.
        s.execute_sql("BEGIN ISOLATION LEVEL SERIALIZABLE").unwrap();
        assert_matches_old(
            &mut s,
            "SELECT DISTINCT ON (a) id, a, b FROM t_sel WHERE status = 'pending' ORDER BY a, b DESC",
            false,
        );
        check_rn1(
            &mut s,
            "SELECT id, a, b FROM (SELECT id, a, b, row_number() OVER (PARTITION BY a ORDER BY b DESC) rn FROM t_sel WHERE status = 'pending') s WHERE rn = 1",
            false,
        );
        s.execute_sql("ROLLBACK").unwrap();
    }
}
