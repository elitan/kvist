//! Bounded execution of `UNION [ALL]` queries with `LIMIT` and `ORDER BY ... LIMIT`.
//!
//! Without `ORDER BY`, `UNION ALL ... LIMIT k [OFFSET o]` runs its parts sequentially and stops
//! once `k + o` rows have been collected, skipping later parts. With `ORDER BY ... LIMIT k`, each
//! eligible part is asked for its first `k + o` rows in the unified sort order, and the bounded
//! outputs are merged through a [`TopK`] heap.
//!
//! Plain `UNION` (duplicate removal) applies only the exact cases: stopping once `k + o` distinct
//! rows are found (bounding each part to at most `k + o` distinct rows when casts preserve
//! equality), and pushing `ORDER BY ... LIMIT k` only when every part is guaranteed duplicate-free
//! in the unified column types.

use super::derived::Purity;
use super::describe::{Describer, columns_of};
use super::select::{bad_position, column_of, star_columns};
use super::topk::{MAX_TOPK_CAP, TopK};
use super::*;

#[cfg(test)]
thread_local! {
    /// Test-only switch to run `UNION [ALL]` through the legacy full-materialization path.
    pub(crate) static DISABLE_UNION_LIMIT: Cell<bool> = const { Cell::new(false) };
    /// Test-only counter of queries served by the bounded `UNION` fast path.
    pub(crate) static UNION_LIMIT_HITS: Cell<usize> = const { Cell::new(0) };
}

#[inline]
fn is_disabled() -> bool {
    #[cfg(test)]
    {
        DISABLE_UNION_LIMIT.get()
    }
    #[cfg(not(test))]
    {
        false
    }
}

#[inline]
fn record_hit() {
    #[cfg(test)]
    UNION_LIMIT_HITS.with(|c| c.set(c.get() + 1));
}

struct UnionSchema {
    columns: Vec<ColumnInfo>,
    /// Static per-leaf column types; `None` means unknown literal (e.g. string literal or `NULL`).
    leaf_types: Vec<Vec<Option<DataType>>>,
}

/// Flatten contiguous `UNION ALL` nodes left-to-right.
fn flatten_union_all<'a>(body: &'a SetExpr, out: &mut Vec<&'a SetExpr>) {
    match body {
        SetExpr::Union {
            left,
            right,
            all: true,
        } => {
            flatten_union_all(left, out);
            flatten_union_all(right, out);
        }
        other => out.push(other),
    }
}

/// Flatten contiguous `UNION` / `UNION ALL` nodes beneath a top-level distinct `UNION`.
fn flatten_union_distinct<'a>(body: &'a SetExpr, out: &mut Vec<&'a SetExpr>) {
    match body {
        SetExpr::Union { left, right, .. } => {
            flatten_union_distinct(left, out);
            flatten_union_distinct(right, out);
        }
        other => out.push(other),
    }
}

/// True when casting from `from` to `to` is injective and strictly order-preserving
/// (`a < b <=> cast(a) < cast(b)` and `a = b <=> cast(a) = cast(b)`), so sorting or indexing in
/// `from`'s native order produces the exact same ordering and ties as sorting in `to`.
fn cast_preserves_order(from: Option<&DataType>, to: &DataType) -> bool {
    let Some(from) = from else {
        return false;
    };
    if from == to {
        return true;
    }
    use DataType::*;
    matches!(
        (from, to),
        (Int2, Int4 | Int8 | Numeric | Float4 | Float8)
            | (Int4, Int8 | Numeric | Float8)
            | (Int8, Numeric)
            | (Float4, Float8)
            | (Date, Timestamp)
    )
}

/// True when casting from `from` to `to` never maps two distinct values to equal values.
fn cast_preserves_equality(from: Option<&DataType>, to: &DataType) -> bool {
    cast_preserves_order(from, to)
}

/// True when wrapping an order expression in `CAST(expr AS to)` is safe and supported by `scan_top_k`.
fn can_cast_order_key(to: &DataType) -> bool {
    use DataType::*;
    matches!(
        to,
        Bool | Int2
            | Int4
            | Int8
            | Float4
            | Float8
            | Numeric
            | Text
            | Bytea
            | Uuid
            | Date
            | Time
            | Timetz
            | Timestamp
            | Timestamptz
            | Interval
    )
}

fn select_has_set_ops_or_aggs(sel: &SelectStmt) -> bool {
    let needs_all = |e: &Expr| {
        contains_aggregate(e) || contains_grouping(e) || contains_window(e) || contains_srf(e)
    };
    sel.distinct
        || !sel.distinct_on.is_empty()
        || !sel.group_by.is_empty()
        || sel.having.is_some()
        || sel
            .projection
            .iter()
            .any(|i| matches!(i, SelectItem::Expr { expr, .. } if needs_all(expr)))
}

/// Cast rows of one leaf into the unified `UNION` column types.
fn cast_rows_to_schema(
    rows: &mut [Vec<Value>],
    actual_cols: &[ColumnInfo],
    static_types: &[Option<DataType>],
    target_cols: &[ColumnInfo],
) -> SqlResult<()> {
    let mut cast_cols: Vec<(usize, &DataType)> = Vec::new();
    for (i, target) in target_cols.iter().enumerate() {
        let actual = actual_cols.get(i).map(|c| &c.data_type);
        let static_ty = static_types.get(i).and_then(Option::as_ref);
        let same_known = actual == Some(&target.data_type)
            && (static_ty == Some(&target.data_type) || target.data_type == DataType::Text);
        if !same_known {
            cast_cols.push((i, &target.data_type));
        }
    }
    if cast_cols.is_empty() {
        return Ok(());
    }
    for row in rows.iter_mut() {
        for &(i, target) in &cast_cols {
            row[i] = row[i].cast_to(target)?;
        }
    }
    Ok(())
}

/// Expand `sel.projection` into one expression per output column (handling `*` and `t.*`).
fn projection_exprs(
    describer: &Describer<'_>,
    sel: &SelectStmt,
    expected_width: usize,
) -> Option<Vec<Expr>> {
    let has_star = sel.projection.iter().any(SelectItem::is_star);
    if !has_star {
        let mut exprs = Vec::with_capacity(sel.projection.len());
        for item in &sel.projection {
            let SelectItem::Expr { expr, .. } = item else {
                return None;
            };
            exprs.push(expr.clone());
        }
        return (exprs.len() == expected_width).then_some(exprs);
    }
    let from = describer.from(&sel.from, &sel.joins, None);
    if describer.is_unsure() {
        return None;
    }
    let star_expr = |i: usize| {
        let (qualifier, name) = &from.0[i];
        let expr = match qualifier {
            Some(q) if !q.starts_with('\0') => Expr::CompoundIdent(vec![q.clone(), name.clone()]),
            _ => Expr::Identifier(name.clone()),
        };
        (column_of(&expr, &from.0) == Some(i)).then_some(expr)
    };
    let mut exprs = Vec::with_capacity(expected_width);
    for item in &sel.projection {
        match item {
            SelectItem::Wildcard => {
                for i in star_columns(&from.0) {
                    exprs.push(star_expr(i)?);
                }
            }
            SelectItem::QualifiedWildcard(q) => {
                for i in columns_of(&from.0, q) {
                    exprs.push(star_expr(i)?);
                }
            }
            SelectItem::Expr { expr, .. } => exprs.push(expr.clone()),
        }
    }
    (exprs.len() == expected_width).then_some(exprs)
}

/// Resolve each outer `ORDER BY` item on a `UNION` to a 0-based output column index.
/// Returns `Ok(None)` if any item is an arbitrary expression or an ambiguous/unknown name
/// (caller falls back to normal execution). Returns `Err` for out-of-range numeric positions.
fn resolve_union_order(
    order_by: &[OrderByExpr],
    columns: &[ColumnInfo],
) -> SqlResult<Option<Vec<(usize, OrderByExpr)>>> {
    let mut resolved = Vec::with_capacity(order_by.len());
    for ob in order_by {
        let col_idx = match &ob.expr {
            Expr::Literal(Value::Int64(n)) => {
                let idx = usize::try_from(*n).ok().and_then(|n| n.checked_sub(1));
                let Some(idx) = idx.filter(|&i| i < columns.len()) else {
                    return Err(bad_position("ORDER BY", *n));
                };
                idx
            }
            Expr::Identifier(name) => {
                let mut matches = columns
                    .iter()
                    .enumerate()
                    .filter(|(_, c)| c.name.eq_ignore_ascii_case(name))
                    .map(|(i, _)| i);
                let Some(first) = matches.next() else {
                    return Ok(None);
                };
                if matches.next().is_some() {
                    // Ambiguous output column name: let the standard path decide.
                    return Ok(None);
                }
                first
            }
            _ => return Ok(None),
        };
        resolved.push((col_idx, ob.clone()));
    }
    Ok(Some(resolved))
}

impl Session {
    /// Statically validate column counts and unify column types across all `UNION` leaves.
    /// Returns `Ok(None)` if any leaf's columns cannot be determined statically.
    fn build_union_schema(
        &self,
        leaves: &[&SetExpr],
        ctes: &CteMap,
    ) -> SqlResult<Option<UnionSchema>> {
        if leaves.is_empty() {
            return Ok(None);
        }
        let mut names: Option<Vec<String>> = None;
        let mut leaf_types: Vec<Vec<Option<DataType>>> = Vec::with_capacity(leaves.len());
        for leaf in leaves {
            if let SetExpr::Values(rows) = leaf {
                let Some(first_len) = rows.first().map(Vec::len) else {
                    return Ok(None);
                };
                if rows.iter().any(|r| r.len() != first_len) {
                    return Ok(None);
                }
            }
            let describer = Describer::new(self, Some(ctes));
            let cols = describer.body(leaf, None);
            if kvist_store::offload_triggered() {
                return Err(SqlError::needs_offload());
            }
            if describer.is_unsure() || describer.has_problem() {
                return Ok(None);
            }
            match &names {
                None => {
                    names = Some(cols.iter().map(|(n, _)| n.clone()).collect());
                }
                Some(expected) if cols.len() != expected.len() => {
                    return Err(unequal_width("UNION"));
                }
                Some(_) => {}
            }
            leaf_types.push(cols.into_iter().map(|(_, t)| t).collect());
        }
        let names = names.unwrap_or_default();
        let width = names.len();
        let mut columns = Vec::with_capacity(width);
        for (i, name) in names.into_iter().enumerate() {
            let common = unify_or_fail("UNION", leaf_types.iter().map(|lt| &lt[i]))?;
            columns.push(ColumnInfo {
                name,
                data_type: common.unwrap_or(DataType::Text),
                own_oid: None,
            });
        }
        Ok(Some(UnionSchema {
            columns,
            leaf_types,
        }))
    }

    /// True when a `SelectStmt` leaf is guaranteed to produce distinct rows in the unified types
    /// (single non-`AS OF` table with a non-deferrable primary key whose columns all appear bare
    /// in the projection, with equality-preserving casts to `schema.columns`).
    fn select_is_pk_distinct(
        &self,
        sel: &SelectStmt,
        leaf_types: &[Option<DataType>],
        schema: &UnionSchema,
        ctes: &CteMap,
    ) -> SqlResult<bool> {
        if !sel.joins.is_empty()
            || sel.from.len() != 1
            || select_has_set_ops_or_aggs(sel)
            || sel
                .from
                .iter()
                .any(|tf| !matches!(tf, TableFactor::Table { as_of: None, .. }))
        {
            return Ok(false);
        }
        let TableFactor::Table {
            schema: tbl_schema,
            name,
            alias,
            ..
        } = &sel.from[0]
        else {
            return Ok(false);
        };
        if tbl_schema.is_none() && ctes.contains_key(&name.to_ascii_lowercase()) {
            return Ok(false);
        }
        if is_system_name(tbl_schema.as_deref(), name) {
            return Ok(false);
        }
        let Some(table) = self.resolve_table_cached(tbl_schema.as_deref(), name)? else {
            return Ok(false);
        };
        if table.primary_key.is_empty() || !table.has_pk_row_key() {
            return Ok(false);
        }
        let describer = Describer::new(self, Some(ctes));
        let exprs = projection_exprs(&describer, sel, schema.columns.len());
        if kvist_store::offload_triggered() {
            return Err(SqlError::needs_offload());
        }
        let Some(exprs) = exprs else {
            return Ok(false);
        };
        let alias = alias.as_deref();
        for &pk_idx in &table.primary_key {
            let pk_name = &table.columns[pk_idx].name;
            let found = exprs.iter().enumerate().any(|(out_i, expr)| {
                extract_col_for_scan(expr, &table, alias)
                    .is_some_and(|c| c.eq_ignore_ascii_case(pk_name))
                    && cast_preserves_equality(
                        leaf_types.get(out_i).and_then(Option::as_ref),
                        &schema.columns[out_i].data_type,
                    )
            });
            if !found {
                return Ok(false);
            }
        }
        Ok(true)
    }

    /// Build a per-leaf `ORDER BY` for pushing `(sort_cols, cap)` into a `SelectStmt` leaf.
    /// Returns `Ok(None)` when this leaf cannot safely accept pushed order/limit (it will then run
    /// unbounded and be merged into the outer `TopK` heap).
    fn branch_order_for_select(
        &self,
        sel: &SelectStmt,
        sort_cols: &[(usize, OrderByExpr)],
        leaf_types: &[Option<DataType>],
        schema: &UnionSchema,
        ctes: &CteMap,
    ) -> SqlResult<Option<Vec<OrderByExpr>>> {
        if sel.from.is_empty() || select_has_set_ops_or_aggs(sel) {
            return Ok(None);
        }
        let describer = Describer::new(self, Some(ctes));
        let exprs = projection_exprs(&describer, sel, schema.columns.len());
        if kvist_store::offload_triggered() {
            return Err(SqlError::needs_offload());
        }
        let Some(exprs) = exprs else {
            return Ok(None);
        };
        let mut purity = Purity::new(self);
        let mut branch_order = Vec::with_capacity(sort_cols.len());
        for &(col_idx, ref ob) in sort_cols {
            let Some(expr) = exprs.get(col_idx) else {
                return Ok(None);
            };
            // A plain literal has the exact same value on every row of this branch, so it does
            // not change relative ordering within the branch (dropping it lets trailing columns
            // match an index, e.g. `SELECT 'order' AS kind, ts ... ORDER BY kind, ts DESC`).
            if matches!(expr, Expr::Literal(_)) {
                continue;
            }
            if has_real_subquery(expr) || !purity.expr(expr)? {
                return Ok(None);
            }
            let leaf_ty = leaf_types.get(col_idx).and_then(Option::as_ref);
            let target_ty = &schema.columns[col_idx].data_type;
            let sort_expr = if cast_preserves_order(leaf_ty, target_ty) {
                expr.clone()
            } else if can_cast_order_key(target_ty) {
                Expr::Cast {
                    expr: Box::new(expr.clone()),
                    data_type: target_ty.clone(),
                    numeric_precision: None,
                    numeric_scale: None,
                    type_name: None,
                    implicit: false,
                    is_domain: false,
                }
            } else {
                return Ok(None);
            };
            branch_order.push(OrderByExpr {
                expr: sort_expr,
                asc: ob.asc,
                nulls_first: ob.nulls_first,
            });
        }
        Ok(Some(branch_order))
    }

    /// Execute one leaf of a `UNION ALL` without outer `ORDER BY`, capping it at `remaining` rows.
    #[allow(clippy::type_complexity)]
    fn exec_union_leaf_unordered(
        &self,
        leaf: &SetExpr,
        remaining: usize,
        params: &[Value],
        ctes: &CteMap,
    ) -> SqlResult<(Vec<ColumnInfo>, Vec<Vec<Value>>)> {
        if let SetExpr::Query(q) = leaf
            && q.locking.is_none()
        {
            // Evaluate the leaf's own LIMIT/OFFSET first so negative values still error, then cap
            // its effective LIMIT to `remaining` so we never scan past what the outer UNION needs.
            let mut inner_ctes = ctes.clone();
            for cte in &q.with {
                let CteBody::Query(cq) = &cte.body else {
                    return Err(SqlError::feature_not_supported(
                        "WITH clause containing a data-modifying statement must be at the top level",
                    ));
                };
                let qr = self.exec_cte(cte, cq, q.recursive, params, &inner_ctes)?;
                self.add_cte(&mut inner_ctes, cte, q.recursive, qr)?;
                self.forget_subqueries_of_cte(&cte.name);
            }
            let (q_lim, q_off) = self.limit_and_offset(q, params, &inner_ctes)?;
            let eff_lim = q_lim.map_or(remaining, |l| l.min(remaining));
            let mut capped = (**q).clone();
            capped.with.clear();
            capped.limit = Some(Expr::Literal(Value::Int64(
                i64::try_from(eff_lim).unwrap_or(i64::MAX),
            )));
            capped.offset = (q_off > 0)
                .then(|| Expr::Literal(Value::Int64(i64::try_from(q_off).unwrap_or(i64::MAX))));
            let qr = self.exec_query_body(&capped, params, &inner_ctes, None)?;
            return Ok((qr.columns, qr.rows));
        }
        self.exec_set_expr(leaf, params, ctes, &[], Some(remaining), None)
    }

    /// Execute one leaf of a `UNION [ALL]` WITH outer `ORDER BY ... LIMIT cap`.
    #[allow(clippy::type_complexity)]
    fn exec_union_leaf_ordered(
        &self,
        leaf: &SetExpr,
        sort_cols: &[(usize, OrderByExpr)],
        cap: usize,
        leaf_types: &[Option<DataType>],
        schema: &UnionSchema,
        params: &[Value],
        ctes: &CteMap,
    ) -> SqlResult<(Vec<ColumnInfo>, Vec<Vec<Value>>)> {
        match leaf {
            SetExpr::Select(sel) => {
                if let Some(branch_order) =
                    self.branch_order_for_select(sel, sort_cols, leaf_types, schema, ctes)?
                {
                    return self.exec_set_expr(leaf, params, ctes, &branch_order, Some(cap), None);
                }
                self.exec_set_expr(leaf, params, ctes, &[], None, None)
            }
            SetExpr::Query(q)
                if q.limit.is_none()
                    && q.offset.is_none()
                    && q.order_by.is_empty()
                    && q.locking.is_none()
                    && sort_cols.iter().all(|(col_idx, _)| {
                        cast_preserves_order(
                            leaf_types.get(*col_idx).and_then(Option::as_ref),
                            &schema.columns[*col_idx].data_type,
                        )
                    }) =>
            {
                let mut pushed = (**q).clone();
                pushed.order_by = sort_cols
                    .iter()
                    .map(|(col_idx, ob)| OrderByExpr {
                        expr: Expr::Literal(Value::Int64((*col_idx + 1) as i64)),
                        asc: ob.asc,
                        nulls_first: ob.nulls_first,
                    })
                    .collect();
                pushed.limit = Some(Expr::Literal(Value::Int64(
                    i64::try_from(cap).unwrap_or(i64::MAX),
                )));
                let qr = self.exec_query_with_ctes(&pushed, params, ctes)?;
                Ok((qr.columns, qr.rows))
            }
            _ => self.exec_set_expr(leaf, params, ctes, &[], None, None),
        }
    }

    /// Bounded `SetExpr::Union` without outer `ORDER BY` (callable from both `exec_query_body`
    /// and nested `exec_set_expr`). Returns `Ok(None)` to fall back to full execution.
    #[allow(clippy::type_complexity)]
    pub(super) fn try_exec_union_unordered(
        &self,
        body: &SetExpr,
        cap: usize,
        params: &[Value],
        ctes: &CteMap,
    ) -> SqlResult<Option<(Vec<ColumnInfo>, Vec<Vec<Value>>)>> {
        if is_disabled() {
            return Ok(None);
        }
        let SetExpr::Union { all, .. } = body else {
            return Ok(None);
        };
        let mut leaves = Vec::new();
        if *all {
            flatten_union_all(body, &mut leaves);
        } else {
            flatten_union_distinct(body, &mut leaves);
        }
        let Some(schema) = self.build_union_schema(&leaves, ctes)? else {
            return Ok(None);
        };
        record_hit();
        if cap == 0 {
            return Ok(Some((schema.columns, Vec::new())));
        }

        if *all {
            let mut out_rows = Vec::with_capacity(cap.min(1024));
            let mut mem = MemoryReservation::new();
            let tracking = memory::is_tracking_active();
            for (leaf_idx, leaf) in leaves.iter().enumerate() {
                self.interrupt.check()?;
                let remaining = cap.saturating_sub(out_rows.len());
                if remaining == 0 {
                    break;
                }
                let (cols, mut rows) =
                    self.exec_union_leaf_unordered(leaf, remaining, params, ctes)?;
                if cols.len() != schema.columns.len() {
                    return Err(unequal_width("UNION"));
                }
                rows.truncate(remaining);
                cast_rows_to_schema(
                    &mut rows,
                    &cols,
                    &schema.leaf_types[leaf_idx],
                    &schema.columns,
                )?;
                if tracking {
                    memory::track_rows(&rows, &mut mem)?;
                }
                out_rows.extend(rows);
                if out_rows.len() >= cap {
                    break;
                }
            }
            return Ok(Some((schema.columns, out_rows)));
        }

        // Plain `UNION` (distinct) without `ORDER BY`: collect up to `cap` distinct rows.
        // By pigeonhole, asking any leaf for at most `cap` distinct rows (when casts preserve
        // equality) either yields all distinct rows of that leaf or enough new ones to hit `cap`.
        let mut seen: HashSet<GroupKey> = HashSet::new();
        let mut kept: Vec<Vec<Value>> = Vec::with_capacity(cap.min(1024));
        let mut mem = MemoryReservation::new();
        let tracking = memory::is_tracking_active();
        for (leaf_idx, leaf) in leaves.iter().enumerate() {
            self.interrupt.check()?;
            if kept.len() >= cap {
                break;
            }
            let (cols, mut rows) = self.exec_distinct_union_leaf(
                leaf,
                cap,
                &schema.leaf_types[leaf_idx],
                &schema,
                params,
                ctes,
            )?;
            if cols.len() != schema.columns.len() {
                return Err(unequal_width("UNION"));
            }
            cast_rows_to_schema(
                &mut rows,
                &cols,
                &schema.leaf_types[leaf_idx],
                &schema.columns,
            )?;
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
                        mem.try_grow(kbytes)?;
                        mem.try_grow_row(&r)?;
                    }
                    kept.push(r);
                    if kept.len() >= cap {
                        break;
                    }
                }
            }
        }
        Ok(Some((schema.columns, kept)))
    }

    /// Execute one leaf of a plain `UNION` (distinct, unordered), bounding it to at most `cap`
    /// distinct rows whenever that is exact.
    #[allow(clippy::type_complexity)]
    fn exec_distinct_union_leaf(
        &self,
        leaf: &SetExpr,
        cap: usize,
        leaf_types: &[Option<DataType>],
        schema: &UnionSchema,
        params: &[Value],
        ctes: &CteMap,
    ) -> SqlResult<(Vec<ColumnInfo>, Vec<Vec<Value>>)> {
        if let SetExpr::Select(sel) = leaf {
            let all_eq_preserved = (0..schema.columns.len()).all(|i| {
                cast_preserves_equality(
                    leaf_types.get(i).and_then(Option::as_ref),
                    &schema.columns[i].data_type,
                )
            });
            if all_eq_preserved {
                if self.select_is_pk_distinct(sel, leaf_types, schema, ctes)? {
                    return self.exec_set_expr(leaf, params, ctes, &[], Some(cap), None);
                }
                if sel.distinct && sel.distinct_on.is_empty() && !has_aggregates(sel) {
                    return self.exec_set_expr(leaf, params, ctes, &[], Some(cap), None);
                }
                if sel.joins.is_empty()
                    && sel.from.len() == 1
                    && !select_has_set_ops_or_aggs(sel)
                    && Purity::new(self).select(sel)?
                {
                    let mut distinct_sel = (**sel).clone();
                    distinct_sel.distinct = true;
                    let wrapped = SetExpr::Select(Box::new(distinct_sel));
                    return self.exec_set_expr(&wrapped, params, ctes, &[], Some(cap), None);
                }
            }
        }
        self.exec_set_expr(leaf, params, ctes, &[], None, None)
    }

    /// Top-level bounded `UNION [ALL]` entry point from `exec_query_body`.
    /// Handles both unordered (`LIMIT k [OFFSET o]`) and ordered (`ORDER BY ... LIMIT k [OFFSET o]`).
    /// Returns `Ok(None)` when the standard execution path should run instead.
    #[inline(never)]
    pub(super) fn try_exec_union_limit(
        &self,
        body: &SetExpr,
        order_by: &[OrderByExpr],
        (lim_val, off_val): (usize, usize),
        params: &[Value],
        ctes: &CteMap,
    ) -> SqlResult<Option<QueryResult>> {
        if is_disabled() {
            return Ok(None);
        }
        let SetExpr::Union { all, .. } = body else {
            return Ok(None);
        };
        let cap = if lim_val == 0 {
            0
        } else {
            lim_val.saturating_add(off_val)
        };

        if order_by.is_empty() {
            let Some((cols, mut rows)) = self.try_exec_union_unordered(body, cap, params, ctes)?
            else {
                return Ok(None);
            };
            slice_offset_limit(&mut rows, lim_val, off_val);
            return Ok(Some(QueryResult::rows(cols, rows)));
        }

        if cap > MAX_TOPK_CAP {
            return Ok(None);
        }

        let mut leaves = Vec::new();
        if *all {
            flatten_union_all(body, &mut leaves);
        } else {
            flatten_union_distinct(body, &mut leaves);
        }
        let Some(schema) = self.build_union_schema(&leaves, ctes)? else {
            return Ok(None);
        };
        let Some(sort_cols) = resolve_union_order(order_by, &schema.columns)? else {
            return Ok(None);
        };

        if cap == 0 {
            record_hit();
            return Ok(Some(QueryResult::rows(schema.columns, Vec::new())));
        }

        if !*all {
            // Plain `UNION` with `ORDER BY ... LIMIT k`: only exact when every leaf is guaranteed
            // duplicate-free in the unified types (e.g. projects its primary key).
            for (leaf_idx, leaf) in leaves.iter().enumerate() {
                let SetExpr::Select(sel) = leaf else {
                    return Ok(None);
                };
                if !self.select_is_pk_distinct(sel, &schema.leaf_types[leaf_idx], &schema, ctes)? {
                    return Ok(None);
                }
            }
            record_hit();
            let mut combined: Vec<Vec<Value>> =
                Vec::with_capacity(cap.saturating_mul(leaves.len()).min(1024));
            let mut mem = MemoryReservation::new();
            let tracking = memory::is_tracking_active();
            for (leaf_idx, leaf) in leaves.iter().enumerate() {
                self.interrupt.check()?;
                let (cols, mut rows) = self.exec_union_leaf_ordered(
                    leaf,
                    &sort_cols,
                    cap,
                    &schema.leaf_types[leaf_idx],
                    &schema,
                    params,
                    ctes,
                )?;
                if cols.len() != schema.columns.len() {
                    return Err(unequal_width("UNION"));
                }
                cast_rows_to_schema(
                    &mut rows,
                    &cols,
                    &schema.leaf_types[leaf_idx],
                    &schema.columns,
                )?;
                if tracking {
                    memory::track_rows(&rows, &mut mem)?;
                }
                combined.extend(rows);
            }
            let key_cols: Vec<usize> = sort_cols.iter().map(|(c, _)| *c).collect();
            let sort_order: Vec<OrderByExpr> = sort_cols.iter().map(|(_, ob)| ob.clone()).collect();
            combined.sort_by(|a, b| compare_row_cols(a, b, &key_cols, &sort_order));
            let mut seen: HashSet<GroupKey> = HashSet::new();
            let mut kept: Vec<Vec<Value>> = Vec::with_capacity(cap.min(combined.len()));
            for r in combined {
                self.interrupt.tick()?;
                let gk = row_key(&r);
                let kbytes = if tracking {
                    estimate_group_key_bytes(&gk.0) + 16
                } else {
                    0
                };
                if seen.insert(gk) {
                    if tracking {
                        mem.try_grow(kbytes)?;
                    }
                    kept.push(r);
                    if kept.len() >= cap {
                        break;
                    }
                }
            }
            slice_offset_limit(&mut kept, lim_val, off_val);
            return Ok(Some(QueryResult::rows(schema.columns, kept)));
        }

        // `UNION ALL` with `ORDER BY ... LIMIT k`: ask each eligible leaf for its top `cap` rows
        // in the unified sort order, and merge into a bounded `TopK(cap)` heap.
        record_hit();
        let key_cols: Vec<usize> = sort_cols.iter().map(|(c, _)| *c).collect();
        let sort_order: Vec<OrderByExpr> = sort_cols.iter().map(|(_, ob)| ob.clone()).collect();
        let mut topk: TopK<'_, (usize, Vec<Value>)> = TopK::new(cap, &sort_order);
        let mut mem = MemoryReservation::new();
        let tracking = memory::is_tracking_active();

        for (leaf_idx, leaf) in leaves.iter().enumerate() {
            self.interrupt.check()?;
            let (cols, mut rows) = self.exec_union_leaf_ordered(
                leaf,
                &sort_cols,
                cap,
                &schema.leaf_types[leaf_idx],
                &schema,
                params,
                ctes,
            )?;
            if cols.len() != schema.columns.len() {
                return Err(unequal_width("UNION"));
            }
            cast_rows_to_schema(
                &mut rows,
                &cols,
                &schema.leaf_types[leaf_idx],
                &schema.columns,
            )?;
            for row in rows {
                self.interrupt.tick()?;
                if topk.would_accept_cols(&row, &key_cols) {
                    let keys: Vec<Value> = key_cols
                        .iter()
                        .map(|&i| row.get(i).cloned().unwrap_or(Value::Null))
                        .collect();
                    let bytes = if tracking {
                        estimate_row_bytes(&keys) + estimate_row_bytes(&row)
                    } else {
                        0
                    };
                    if tracking {
                        mem.try_grow(bytes)?;
                    }
                    if let Some((evicted_bytes, _)) = topk.push_evicting(keys, (bytes, row))
                        && tracking
                    {
                        mem.shrink(evicted_bytes);
                    }
                }
            }
        }
        let mut rows: Vec<Vec<Value>> = topk.into_sorted().into_iter().map(|(_, r)| r).collect();
        slice_offset_limit(&mut rows, lim_val, off_val);
        Ok(Some(QueryResult::rows(schema.columns, rows)))
    }
}

fn compare_row_cols(
    a: &[Value],
    b: &[Value],
    key_cols: &[usize],
    order_by: &[OrderByExpr],
) -> Ordering {
    for (&col, ob) in key_cols.iter().zip(order_by) {
        let va = a.get(col).unwrap_or(&Value::Null);
        let vb = b.get(col).unwrap_or(&Value::Null);
        let ord = compare_order_values(va, vb, ob.asc, ob.nulls_first);
        if ord.is_ne() {
            return ord;
        }
    }
    Ordering::Equal
}

fn slice_offset_limit(rows: &mut Vec<Vec<Value>>, lim_val: usize, off_val: usize) {
    if off_val > 0 {
        if off_val >= rows.len() {
            rows.clear();
        } else {
            rows.drain(0..off_val);
        }
    }
    rows.truncate(lim_val);
}
