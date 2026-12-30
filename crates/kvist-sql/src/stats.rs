//! Lightweight CoW-native table and column statistics (`\x01cat/stat/<table_id>`).
//!
//! Statistics live inside Kvist's CoW B+Tree under a dedicated prefix separate from
//! `TableSchema`, so branches inherit parent stats in O(1) zero-copy, `ANALYZE` on a branch
//! updates only that branch without touching `main`, and OLTP DML never mutates stats.

use std::cmp::Ordering;
use std::ops::Bound;

use kvist_store::WriteBatch;
use serde::{Deserialize, Deserializer, Serialize, Serializer};

use crate::ast::{BinaryOp, Expr, UnaryOp};
use crate::catalog::{KvView, TableSchema, from_json, table_stats_key, to_json};
use crate::compiled::split_and_conjuncts;
use crate::error::SqlResult;
use crate::eval::{RowEnv, any_all_items, eval_expr};
use crate::planner::{BoundExpr, KeyValue, extract_col_for_scan, is_const_or_param};
use crate::types::{
    DataType, Value, decode_row_without_schema, encode_row, encode_sort_key, encode_value,
};

/// Selectivity threshold above which a full sequential scan is preferred over random
/// secondary-index row fetches for non-LIMIT queries (matches `1 / SCANNED_ROWS_PER_LOOKUP`).
pub const SEQSCAN_SELECTIVITY_CUTOFF: f64 = 0.25;

/// Minimum analyzed table row count before the CBO applies the secondary-index-vs-SeqScan cutoff.
pub const STATS_SEQSCAN_MIN_ROWS: u64 = 64;

/// Current on-disk format version for [`TableStats`].
pub const STATS_VERSION: u32 = 1;

/// Default bounded-memory reservoir sample target for `ANALYZE`.
pub const DEFAULT_SAMPLE_SIZE: usize = 10_000;

/// Maximum number of most-common values (MCVs) stored per column.
pub const MAX_MCV_COUNT: usize = 32;

/// Maximum number of equi-depth histogram bounds stored per column (up to 63 buckets).
pub const MAX_HISTOGRAM_BOUNDS: usize = 64;

/// Maximum serialized byte width for an individual value stored in `most_common_vals` or
/// `histogram_bounds` (matches PostgreSQL's `WIDTH_THRESHOLD = 1024`), keeping `\x01cat/stat/`
/// entries compact even for large `TEXT`/`BYTEA`/`JSONB`/`VECTOR` columns.
pub const STATS_WIDTH_THRESHOLD: u64 = 1024;

/// Compact per-table statistics persisted at `\x01cat/stat/<table_id>`.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
#[serde(default)]
pub struct TableStats {
    pub version: u32,
    pub row_count: u64,
    pub sample_size: u64,
    pub analyzed_at_ms: i64,
    pub columns: Vec<ColumnStats>,
}

impl Default for TableStats {
    fn default() -> Self {
        Self {
            version: STATS_VERSION,
            row_count: 0,
            sample_size: 0,
            analyzed_at_ms: 0,
            columns: Vec::new(),
        }
    }
}

impl TableStats {
    /// Empty 0-row statistics (used for empty tables and `TRUNCATE`).
    pub fn empty(analyzed_at_ms: i64) -> Self {
        Self {
            version: STATS_VERSION,
            row_count: 0,
            sample_size: 0,
            analyzed_at_ms,
            columns: Vec::new(),
        }
    }

    /// Look up statistics for a column by case-insensitive name.
    pub fn column(&self, name: &str) -> Option<&ColumnStats> {
        self.columns
            .iter()
            .find(|c| c.column_name.eq_ignore_ascii_case(name))
    }

    /// Merge newly analyzed column stats into existing stats while updating table-level metadata.
    ///
    /// Preserves existing [`ColumnStats`] for columns not present in `updated`, keeping only
    /// columns that still exist in `live_columns` (in schema order).
    pub fn merge_columns(
        existing: Option<Self>,
        row_count: u64,
        sample_size: u64,
        analyzed_at_ms: i64,
        updated: Vec<ColumnStats>,
        live_columns: &[String],
    ) -> Self {
        if row_count == 0 {
            return Self::empty(analyzed_at_ms);
        }
        let mut by_name: Vec<ColumnStats> = existing.map(|s| s.columns).unwrap_or_default();
        for col in updated {
            if let Some(slot) = by_name
                .iter_mut()
                .find(|c| c.column_name.eq_ignore_ascii_case(&col.column_name))
            {
                *slot = col;
            } else {
                by_name.push(col);
            }
        }
        // Keep only live columns in schema order.
        let mut ordered = Vec::with_capacity(live_columns.len());
        for live in live_columns {
            if let Some(pos) = by_name
                .iter()
                .position(|c| c.column_name.eq_ignore_ascii_case(live))
            {
                ordered.push(by_name.swap_remove(pos));
            }
        }
        Self {
            version: STATS_VERSION,
            row_count,
            sample_size,
            analyzed_at_ms,
            columns: ordered,
        }
    }

    /// Estimate selectivity of `col = value` using this table's row count and column stats.
    pub fn estimate_eq_selectivity(&self, col_name: &str, value: &Value) -> Option<f64> {
        let col = self.column(col_name)?;
        Some(estimate_eq_selectivity_with_rows(
            col,
            value,
            self.row_count,
        ))
    }

    /// Estimate selectivity of a range predicate on `col_name`.
    pub fn estimate_range_selectivity(
        &self,
        col_name: &str,
        lower: Bound<&Value>,
        upper: Bound<&Value>,
    ) -> Option<f64> {
        let col = self.column(col_name)?;
        Some(estimate_range_selectivity_with_rows(
            col,
            lower,
            upper,
            self.row_count,
        ))
    }

    /// Estimate selectivity of `col IS [NOT] NULL`.
    pub fn estimate_is_null_selectivity(&self, col_name: &str, negated: bool) -> Option<f64> {
        let col = self.column(col_name)?;
        Some(estimate_is_null_selectivity(col, negated))
    }

    /// Estimate selectivity of `col [NOT] IN (values...)`.
    pub fn estimate_in_selectivity(
        &self,
        col_name: &str,
        values: &[Value],
        negated: bool,
    ) -> Option<f64> {
        let col = self.column(col_name)?;
        let nonnull = (1.0 - f64::from(col.null_frac)).clamp(0.0, 1.0);
        if values.is_empty() {
            return Some(if negated { nonnull } else { 0.0 });
        }
        let mut distinct: Vec<&Value> = Vec::with_capacity(values.len());
        for v in values {
            if v.is_null() {
                if negated {
                    // SQL: `x NOT IN (..., NULL)` is never true.
                    return Some(0.0);
                }
                continue;
            }
            if !distinct.iter().any(|d| d.cmp(&v) == Ordering::Equal) {
                distinct.push(v);
            }
        }
        let mut sum = 0.0f64;
        for v in distinct {
            sum += estimate_eq_selectivity_with_rows(col, v, self.row_count);
            if sum >= nonnull {
                sum = nonnull;
                break;
            }
        }
        if negated {
            Some((nonnull - sum).clamp(0.0, nonnull))
        } else {
            Some(sum.clamp(0.0, nonnull))
        }
    }

    /// Estimated post-filter row count (at least `1.0` when `row_count > 0`).
    pub fn estimate_rows(&self, selectivity: f64) -> f64 {
        if self.row_count == 0 {
            return 0.0;
        }
        ((self.row_count as f64) * selectivity.clamp(0.0, 1.0)).max(1.0)
    }

    /// Estimate selectivity of a `BoundExpr` range `(low, high)` on column `col_idx` of `schema`.
    pub fn estimate_bound_selectivity(
        &self,
        schema: &TableSchema,
        col_idx: usize,
        low: &BoundExpr,
        high: &BoundExpr,
        env: &RowEnv<'_>,
    ) -> Option<f64> {
        let col_def = schema.columns.get(col_idx)?;
        let col_name = &col_def.name;
        if low.has_empty() || high.has_empty() {
            return Some(0.0);
        }
        if matches!(low, BoundExpr::Unbounded) && matches!(high, BoundExpr::NotNull) {
            return self.estimate_is_null_selectivity(col_name, true);
        }
        if matches!(low, BoundExpr::Unbounded) && matches!(high, BoundExpr::Unbounded) {
            return Some(1.0);
        }
        let lower = tighten_lower_bound(low, &col_def.data_type, env)?;
        let upper = tighten_upper_bound(high, &col_def.data_type, env)?;
        self.estimate_range_selectivity(col_name, lower.as_ref(), upper.as_ref())
    }

    /// Schema- and alias-aware selectivity estimator for a single-table predicate expression.
    ///
    /// Supports `=`, `<>`, `<`, `<=`, `>`, `>=`, `BETWEEN`, `NOT BETWEEN`, `IS [NOT] NULL`,
    /// `[NOT] IN (...)`, `= ANY(ARRAY[...])`, `AND`, `OR`, and `NOT`.
    /// Combines multiple range bounds on the same column across an `AND` tree and coerces
    /// constants to the column's `DataType` before comparing with MCVs/histograms.
    pub fn estimate_schema_expr_selectivity(
        &self,
        schema: &TableSchema,
        alias: Option<&str>,
        expr: &Expr,
        env: &RowEnv<'_>,
    ) -> Option<f64> {
        if self.row_count == 0 {
            return Some(0.0);
        }
        if matches!(
            expr,
            Expr::Binary {
                op: BinaryOp::And,
                ..
            }
        ) {
            let mut conjuncts = Vec::new();
            split_and_conjuncts(expr, &mut conjuncts);
            return self.estimate_conjuncts_exact(schema, alias, &conjuncts, env);
        }
        self.estimate_single_atom(schema, alias, expr, env)
    }

    /// Estimate combined selectivity of a list of single-table conjuncts on `(schema, alias)`.
    ///
    /// Ignores conjuncts that cannot be estimated (e.g. join predicates, other tables' columns, or
    /// complex functions), returning `1.0` if no conjunct is estimable.
    pub fn estimate_conjuncts_selectivity(
        &self,
        schema: &TableSchema,
        alias: Option<&str>,
        conjuncts: &[&Expr],
        env: &RowEnv<'_>,
    ) -> f64 {
        if self.row_count == 0 || conjuncts.is_empty() {
            return if self.row_count == 0 { 0.0 } else { 1.0 };
        }
        let mut flattened = Vec::with_capacity(conjuncts.len());
        for c in conjuncts {
            split_and_conjuncts(c, &mut flattened);
        }
        self.combine_conjuncts(schema, alias, &flattened, env, false)
            .unwrap_or(1.0)
    }

    /// Estimate combined selectivity for a set of key columns constrained by `conditions`
    /// (used by `find_key_lookup` to evaluate `=`, `IS NULL`, `IN (...)`, `= ANY(...)`).
    pub(crate) fn estimate_key_columns_selectivity(
        &self,
        schema: &TableSchema,
        alias: Option<&str>,
        columns: &[usize],
        by_slot: &std::collections::HashMap<crate::planner::KeySlot, Vec<&Expr>>,
        env: &RowEnv<'_>,
    ) -> Option<f64> {
        if self.row_count == 0 || columns.is_empty() {
            return None;
        }
        let mut combined = 1.0f64;
        let mut any = false;
        let mut any_zero = false;
        for &col_idx in columns {
            let conds = by_slot.get(&crate::planner::KeySlot::Column(col_idx))?;
            let mut best_col_sel: Option<f64> = None;
            for &cond in conds {
                if let Some(s) = self.estimate_single_atom(schema, alias, cond, env) {
                    best_col_sel = Some(best_col_sel.map_or(s, |prev| prev.min(s)));
                }
            }
            let sel = best_col_sel?;
            any = true;
            if sel <= 0.0 {
                any_zero = true;
            }
            combined *= sel;
        }
        if !any {
            return None;
        }
        Some(self.floor_combined(combined, any_zero))
    }

    /// Estimate selectivity for `col_idx = expr` without cloning `expr` or already-typed constants.
    pub fn estimate_eq_expr_selectivity(
        &self,
        schema: &TableSchema,
        col_idx: usize,
        expr: &Expr,
        env: &RowEnv<'_>,
    ) -> Option<f64> {
        let col_def = schema.columns.get(col_idx)?;
        let col = self.column_at(col_idx, &col_def.name)?;
        let direct = |v: &Value| {
            !v.is_null()
                && (matches!(
                    (v, &col_def.data_type),
                    (
                        Value::Int64(_),
                        DataType::Int2 | DataType::Int4 | DataType::Int8 | DataType::Oid
                    ) | (Value::Text(_), DataType::Text)
                        | (Value::Bool(_), DataType::Bool)
                        | (Value::Float64(_), DataType::Float4 | DataType::Float8)
                ) || v.data_type() == col_def.data_type)
        };
        match expr {
            Expr::Literal(v) if direct(v) => {
                return Some(estimate_eq_selectivity_with_rows(col, v, self.row_count));
            }
            Expr::Param(idx) => {
                let v = idx.checked_sub(1).and_then(|i| env.params.get(i))?;
                if direct(v) {
                    return Some(estimate_eq_selectivity_with_rows(col, v, self.row_count));
                }
            }
            _ => {}
        }
        let val = eval_const_for_col(expr, &col_def.data_type, env)?;
        Some(estimate_eq_selectivity_with_rows(col, &val, self.row_count))
    }

    /// O(1) column stats lookup using schema column order first, falling back to linear scan.
    #[inline]
    fn column_at(&self, col_idx: usize, name: &str) -> Option<&ColumnStats> {
        if let Some(c) = self.columns.get(col_idx)
            && c.column_name.eq_ignore_ascii_case(name)
        {
            return Some(c);
        }
        self.column(name)
    }

    /// Estimate selectivity for a single-column `KeyValue` (`col = expr` or `col IS NULL`).
    pub fn estimate_key_value_selectivity(
        &self,
        schema: &TableSchema,
        col_name: &str,
        kv: &KeyValue,
        env: &RowEnv<'_>,
    ) -> Option<f64> {
        match kv {
            KeyValue::Null => self.estimate_is_null_selectivity(col_name, false),
            KeyValue::Equal(expr) => {
                let col_idx = schema.col_index(col_name)?;
                let val = eval_const_for_col(expr, &schema.columns[col_idx].data_type, env)?;
                self.estimate_eq_selectivity(col_name, &val)
            }
        }
    }

    fn floor_combined(&self, combined: f64, any_zero: bool) -> f64 {
        if any_zero {
            return 0.0;
        }
        let floor = (1.0 / (self.row_count.max(1) as f64)).min(1e-6);
        combined.clamp(floor, 1.0)
    }

    fn estimate_conjuncts_exact(
        &self,
        schema: &TableSchema,
        alias: Option<&str>,
        conjuncts: &[&Expr],
        env: &RowEnv<'_>,
    ) -> Option<f64> {
        self.combine_conjuncts(schema, alias, conjuncts, env, true)
    }

    fn combine_conjuncts(
        &self,
        schema: &TableSchema,
        alias: Option<&str>,
        conjuncts: &[&Expr],
        env: &RowEnv<'_>,
        require_all: bool,
    ) -> Option<f64> {
        // Group simple range bounds per column so `x >= 10 AND y = 5 AND x <= 20` combines into
        // one range estimate on `x`.
        let mut ranges: Vec<(usize, Bound<Value>, Bound<Value>)> = Vec::new();
        let mut combined = 1.0f64;
        let mut any = false;
        let mut any_zero = false;

        for &expr in conjuncts {
            if let Some((col_idx, op, val)) = extract_schema_col_const_cmp(expr, schema, alias, env)
                && matches!(
                    op,
                    BinaryOp::Lt | BinaryOp::Lte | BinaryOp::Gt | BinaryOp::Gte
                )
            {
                let slot = if let Some(entry) = ranges.iter_mut().find(|(c, _, _)| *c == col_idx) {
                    entry
                } else {
                    ranges.push((col_idx, Bound::Unbounded, Bound::Unbounded));
                    ranges.last_mut().unwrap()
                };
                match op {
                    BinaryOp::Gt => tighten_lower(&mut slot.1, Bound::Excluded(val)),
                    BinaryOp::Gte => tighten_lower(&mut slot.1, Bound::Included(val)),
                    BinaryOp::Lt => tighten_upper(&mut slot.2, Bound::Excluded(val)),
                    BinaryOp::Lte => tighten_upper(&mut slot.2, Bound::Included(val)),
                    _ => {}
                }
                continue;
            }
            match self.estimate_single_atom(schema, alias, expr, env) {
                Some(sel) => {
                    any = true;
                    if sel <= 0.0 {
                        any_zero = true;
                    }
                    combined *= sel;
                }
                None if require_all => return None,
                None => {}
            }
        }

        for (col_idx, lo, hi) in ranges {
            let col_name = &schema.columns[col_idx].name;
            match self.estimate_range_selectivity(col_name, lo.as_ref(), hi.as_ref()) {
                Some(sel) => {
                    any = true;
                    if sel <= 0.0 {
                        any_zero = true;
                    }
                    combined *= sel;
                }
                None if require_all => return None,
                None => {}
            }
        }

        if !any {
            return if require_all { None } else { Some(1.0) };
        }
        Some(self.floor_combined(combined, any_zero))
    }

    fn estimate_single_atom(
        &self,
        schema: &TableSchema,
        alias: Option<&str>,
        expr: &Expr,
        env: &RowEnv<'_>,
    ) -> Option<f64> {
        match expr {
            Expr::Binary {
                left,
                op: BinaryOp::And,
                right,
            } => {
                let mut parts = Vec::new();
                split_and_conjuncts(left, &mut parts);
                split_and_conjuncts(right, &mut parts);
                self.estimate_conjuncts_exact(schema, alias, &parts, env)
            }
            Expr::Binary {
                left,
                op: BinaryOp::Or,
                right,
            } => {
                let a = self.estimate_schema_expr_selectivity(schema, alias, left, env)?;
                let b = self.estimate_schema_expr_selectivity(schema, alias, right, env)?;
                Some((a + b - a * b).clamp(0.0, 1.0))
            }
            Expr::Binary { left, op, right } => {
                // Fast zero-clone path for `col = literal/$param` (dominant OLTP predicate).
                if *op == BinaryOp::Eq {
                    if let Some(col_name) = extract_col_for_scan(left, schema, alias)
                        && let Some(col_idx) = schema.col_index(col_name)
                        && is_const_or_param(right)
                    {
                        return self.estimate_eq_expr_selectivity(schema, col_idx, right, env);
                    }
                    if let Some(col_name) = extract_col_for_scan(right, schema, alias)
                        && let Some(col_idx) = schema.col_index(col_name)
                        && is_const_or_param(left)
                    {
                        return self.estimate_eq_expr_selectivity(schema, col_idx, left, env);
                    }
                }
                let (col_idx, cmp_op, val) =
                    extract_schema_col_const_cmp(expr, schema, alias, env)?;
                let col_name = &schema.columns[col_idx].name;
                match cmp_op {
                    BinaryOp::Eq => self.estimate_eq_selectivity(col_name, &val),
                    BinaryOp::Neq => {
                        if val.is_null() {
                            return Some(0.0);
                        }
                        let col = self.column(col_name)?;
                        let nonnull = (1.0 - f64::from(col.null_frac)).clamp(0.0, 1.0);
                        let eq = estimate_eq_selectivity_with_rows(col, &val, self.row_count);
                        Some((nonnull - eq).clamp(0.0, nonnull))
                    }
                    BinaryOp::Lt => self.estimate_range_selectivity(
                        col_name,
                        Bound::Unbounded,
                        Bound::Excluded(&val),
                    ),
                    BinaryOp::Lte => self.estimate_range_selectivity(
                        col_name,
                        Bound::Unbounded,
                        Bound::Included(&val),
                    ),
                    BinaryOp::Gt => self.estimate_range_selectivity(
                        col_name,
                        Bound::Excluded(&val),
                        Bound::Unbounded,
                    ),
                    BinaryOp::Gte => self.estimate_range_selectivity(
                        col_name,
                        Bound::Included(&val),
                        Bound::Unbounded,
                    ),
                    _ => None,
                }
            }
            Expr::IsNull {
                expr: inner,
                negated,
            } => {
                let col_name = extract_col_for_scan(inner, schema, alias)?;
                self.estimate_is_null_selectivity(col_name, *negated)
            }
            Expr::Between {
                expr: inner,
                low,
                high,
                negated,
            } => {
                let col_name = extract_col_for_scan(inner, schema, alias)?;
                let col_idx = schema.col_index(col_name)?;
                let dt = &schema.columns[col_idx].data_type;
                let lo = eval_const_for_col(low, dt, env)?;
                let hi = eval_const_for_col(high, dt, env)?;
                if *negated {
                    match (lo.is_null(), hi.is_null()) {
                        (true, true) => Some(0.0),
                        (true, false) => self.estimate_range_selectivity(
                            col_name,
                            Bound::Excluded(&hi),
                            Bound::Unbounded,
                        ),
                        (false, true) => self.estimate_range_selectivity(
                            col_name,
                            Bound::Unbounded,
                            Bound::Excluded(&lo),
                        ),
                        (false, false) => {
                            let sel = self.estimate_range_selectivity(
                                col_name,
                                Bound::Included(&lo),
                                Bound::Included(&hi),
                            )?;
                            let col = self.column(col_name)?;
                            let nonnull = (1.0 - f64::from(col.null_frac)).clamp(0.0, 1.0);
                            Some((nonnull - sel).clamp(0.0, nonnull))
                        }
                    }
                } else {
                    self.estimate_range_selectivity(
                        col_name,
                        Bound::Included(&lo),
                        Bound::Included(&hi),
                    )
                }
            }
            Expr::InList {
                expr: inner,
                list,
                negated,
            } => {
                let col_name = extract_col_for_scan(inner, schema, alias)?;
                let col_idx = schema.col_index(col_name)?;
                let dt = &schema.columns[col_idx].data_type;
                let mut vals = Vec::with_capacity(list.len());
                for item in list {
                    vals.push(eval_const_for_col(item, dt, env)?);
                }
                self.estimate_in_selectivity(col_name, &vals, *negated)
            }
            Expr::AnyAll {
                expr: inner,
                op: BinaryOp::Eq,
                all: false,
                right,
            } => {
                if !is_const_array_expr(right) {
                    return None;
                }
                let col_name = extract_col_for_scan(inner, schema, alias)?;
                let col_idx = schema.col_index(col_name)?;
                let dt = &schema.columns[col_idx].data_type;
                let rhs = eval_expr(right, env).ok()?;
                let items = any_all_items(rhs, dt.clone()).ok()??;
                let mut vals = Vec::with_capacity(items.len());
                for item in items {
                    vals.push(coerce_value_for_col(item, dt)?);
                }
                self.estimate_in_selectivity(col_name, &vals, false)
            }
            Expr::Unary {
                op: UnaryOp::Not,
                expr: inner,
            } => {
                if let Expr::IsNull {
                    expr: target,
                    negated,
                } = inner.as_ref()
                {
                    let col_name = extract_col_for_scan(target, schema, alias)?;
                    return self.estimate_is_null_selectivity(col_name, !*negated);
                }
                None
            }
            _ => None,
        }
    }

    /// Estimate selectivity of a simple single-table predicate expression (`=`, `<>`, `<`, `<=`,
    /// `>`, `>=`, `BETWEEN`, `IS [NOT] NULL`, `AND`, `OR`).
    ///
    /// Returns `None` if any sub-expression cannot be estimated from available column stats
    /// (for example, expressions with functions, multi-column predicates, or unanalyzed columns).
    pub fn estimate_expr_selectivity(&self, expr: &Expr, params: &[Value]) -> Option<f64> {
        if self.row_count == 0 {
            return Some(0.0);
        }
        match expr {
            Expr::Binary {
                left,
                op: BinaryOp::And,
                right,
            } => {
                // Combine two range bounds on the same column into a single range query when
                // possible (e.g. `x >= 10 AND x <= 20`).
                if let Some((col_name, lo, hi)) = combine_column_range(left, right, params) {
                    return self.estimate_range_selectivity(
                        col_name,
                        lo.as_ref().map(|v| v),
                        hi.as_ref().map(|v| v),
                    );
                }
                let a = self.estimate_expr_selectivity(left, params)?;
                let b = self.estimate_expr_selectivity(right, params)?;
                Some((a * b).clamp(0.0, 1.0))
            }
            Expr::Binary {
                left,
                op: BinaryOp::Or,
                right,
            } => {
                let a = self.estimate_expr_selectivity(left, params)?;
                let b = self.estimate_expr_selectivity(right, params)?;
                Some((a + b - a * b).clamp(0.0, 1.0))
            }
            Expr::Binary { left, op, right } => {
                let (col_name, cmp_op, val) = extract_col_const_cmp(left, *op, right, params)?;
                match cmp_op {
                    BinaryOp::Eq => self.estimate_eq_selectivity(col_name, &val),
                    BinaryOp::Neq => {
                        if val.is_null() {
                            return Some(0.0);
                        }
                        let col = self.column(col_name)?;
                        let nonnull = (1.0 - f64::from(col.null_frac)).clamp(0.0, 1.0);
                        let eq = estimate_eq_selectivity_with_rows(col, &val, self.row_count);
                        Some((nonnull - eq).clamp(0.0, nonnull))
                    }
                    BinaryOp::Lt => self.estimate_range_selectivity(
                        col_name,
                        Bound::Unbounded,
                        Bound::Excluded(&val),
                    ),
                    BinaryOp::Lte => self.estimate_range_selectivity(
                        col_name,
                        Bound::Unbounded,
                        Bound::Included(&val),
                    ),
                    BinaryOp::Gt => self.estimate_range_selectivity(
                        col_name,
                        Bound::Excluded(&val),
                        Bound::Unbounded,
                    ),
                    BinaryOp::Gte => self.estimate_range_selectivity(
                        col_name,
                        Bound::Included(&val),
                        Bound::Unbounded,
                    ),
                    _ => None,
                }
            }
            Expr::IsNull {
                expr: inner,
                negated,
            } => {
                let col_name = extract_column_name(inner)?;
                self.estimate_is_null_selectivity(col_name, *negated)
            }
            Expr::Between {
                expr: inner,
                low,
                high,
                negated,
            } => {
                let col_name = extract_column_name(inner)?;
                let lo = extract_const_value(low, params)?;
                let hi = extract_const_value(high, params)?;
                if *negated {
                    // SQL: `x NOT BETWEEN lo AND hi` is `x < lo OR x > hi`.
                    match (lo.is_null(), hi.is_null()) {
                        (true, true) => Some(0.0),
                        (true, false) => self.estimate_range_selectivity(
                            col_name,
                            Bound::Excluded(&hi),
                            Bound::Unbounded,
                        ),
                        (false, true) => self.estimate_range_selectivity(
                            col_name,
                            Bound::Unbounded,
                            Bound::Excluded(&lo),
                        ),
                        (false, false) => {
                            let sel = self.estimate_range_selectivity(
                                col_name,
                                Bound::Included(&lo),
                                Bound::Included(&hi),
                            )?;
                            let col = self.column(col_name)?;
                            let nonnull = (1.0 - f64::from(col.null_frac)).clamp(0.0, 1.0);
                            Some((nonnull - sel).clamp(0.0, nonnull))
                        }
                    }
                } else {
                    self.estimate_range_selectivity(
                        col_name,
                        Bound::Included(&lo),
                        Bound::Included(&hi),
                    )
                }
            }
            Expr::InList {
                expr: inner,
                list,
                negated,
            } => {
                let col_name = extract_column_name(inner)?;
                let mut vals = Vec::with_capacity(list.len());
                for item in list {
                    vals.push(extract_const_value(item, params)?);
                }
                self.estimate_in_selectivity(col_name, &vals, *negated)
            }
            Expr::Unary {
                op: UnaryOp::Not,
                expr: inner,
            } => {
                if let Expr::IsNull {
                    expr: target,
                    negated,
                } = inner.as_ref()
                {
                    let col_name = extract_column_name(target)?;
                    return self.estimate_is_null_selectivity(col_name, !*negated);
                }
                None
            }
            _ => None,
        }
    }
}

/// Compact per-column statistics following PostgreSQL's `pg_stats` conventions.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
#[serde(default)]
pub struct ColumnStats {
    pub column_name: String,
    /// Fraction of `NULL` rows in `[0.0, 1.0]`.
    pub null_frac: f32,
    /// Average serialized byte width of non-null values (`0` when all values are `NULL`).
    pub avg_width: i32,
    /// PostgreSQL convention:
    /// - `> 0.0`: estimated number of distinct non-null values
    /// - `< 0.0` in `[-1.0, 0.0)`: `-fraction_of_rows` (e.g. `-1.0` for unique non-null columns)
    /// - `0.0`: all-NULL column
    pub n_distinct: f32,
    /// Up to 32 most-common values sorted by descending frequency.
    #[serde(with = "encoded_values", skip_serializing_if = "Vec::is_empty")]
    pub most_common_vals: Vec<Value>,
    /// Frequencies corresponding to [`Self::most_common_vals`] in `(0.0, 1.0]`.
    #[serde(skip_serializing_if = "Vec::is_empty")]
    pub most_common_freqs: Vec<f32>,
    /// Up to 64 equi-depth quantile bounds over non-null, non-MCV values.
    #[serde(with = "encoded_values", skip_serializing_if = "Vec::is_empty")]
    pub histogram_bounds: Vec<Value>,
    /// Spearman rank correlation between physical scan order and logical value order in `[-1.0, 1.0]`.
    pub correlation: f32,
}

impl Default for ColumnStats {
    fn default() -> Self {
        Self {
            column_name: String::new(),
            null_frac: 0.0,
            avg_width: 0,
            n_distinct: 0.0,
            most_common_vals: Vec::new(),
            most_common_freqs: Vec::new(),
            histogram_bounds: Vec::new(),
            correlation: 0.0,
        }
    }
}

impl ColumnStats {
    /// Effective number of distinct non-null values given `row_count`.
    pub fn effective_n_distinct(&self, row_count: u64) -> f64 {
        if self.n_distinct < 0.0 {
            (-f64::from(self.n_distinct) * (row_count as f64)).max(1.0)
        } else if self.n_distinct > 0.0 {
            f64::from(self.n_distinct)
        } else {
            0.0
        }
    }
}

/// Lossless hex-encoded binary [`encode_row`] serializer for `Vec<Value>` so every `Value`
/// variant (including `Float64(NaN)`, `Float64(±Inf)`, `Bytea`, `Spatial`, etc.) round-trips
/// cleanly inside compact JSON `TableStats`.
mod encoded_values {
    use super::*;

    pub fn serialize<S: Serializer>(values: &[Value], s: S) -> Result<S::Ok, S::Error> {
        let raw = encode_row(values);
        let mut hex = String::with_capacity(raw.len() * 2);
        for b in raw {
            use std::fmt::Write;
            let _ = write!(&mut hex, "{b:02x}");
        }
        s.serialize_str(&hex)
    }

    pub fn deserialize<'de, D: Deserializer<'de>>(d: D) -> Result<Vec<Value>, D::Error> {
        let hex = String::deserialize(d)?;
        if hex.is_empty() {
            return Ok(Vec::new());
        }
        let (pairs, rem) = hex.as_bytes().as_chunks::<2>();
        if !rem.is_empty() {
            return Err(serde::de::Error::custom("corrupt stats value hex length"));
        }
        let mut raw = Vec::with_capacity(pairs.len());
        for pair in pairs {
            let s = std::str::from_utf8(pair)
                .map_err(|_| serde::de::Error::custom("invalid utf-8 in stats hex"))?;
            let b = u8::from_str_radix(s, 16)
                .map_err(|_| serde::de::Error::custom("invalid hex digit in stats"))?;
            raw.push(b);
        }
        decode_row_without_schema(&raw).map_err(serde::de::Error::custom)
    }
}

// ---- Storage helpers ----

/// Load persisted [`TableStats`] for `table_id` from `\x01cat/stat/<table_id>`.
pub fn load_table_stats<V: KvView + ?Sized>(
    view: &V,
    table_id: u32,
) -> SqlResult<Option<TableStats>> {
    let key = table_stats_key(table_id);
    let Some(raw) = view.kv_get(&key)? else {
        return Ok(None);
    };
    let stats: TableStats = from_json(&raw)?;
    Ok(Some(stats))
}

/// Stage [`TableStats`] into `wb` under `\x01cat/stat/<table_id>`.
pub fn save_table_stats_to_batch(
    wb: &mut WriteBatch,
    table_id: u32,
    stats: &TableStats,
) -> SqlResult<()> {
    wb.put(table_stats_key(table_id), to_json(stats)?);
    Ok(())
}

/// Delete `\x01cat/stat/<table_id>` from `wb` if stats currently exist in `view`.
pub fn delete_table_stats_if_present<V: KvView + ?Sized>(
    view: &V,
    wb: &mut WriteBatch,
    table_id: u32,
) -> SqlResult<()> {
    let key = table_stats_key(table_id);
    if view.kv_get(&key)?.is_some() {
        wb.delete(key);
    }
    Ok(())
}

// ---- Deterministic PRNG & Reservoir Sampler (Vitter's Algorithm R) ----

/// Fast deterministic SplitMix64 PRNG for reproducible reservoir sampling.
#[derive(Debug, Clone)]
pub struct DeterministicRng {
    state: u64,
}

impl DeterministicRng {
    pub fn seeded(seed: u64) -> Self {
        Self { state: seed }
    }

    #[inline]
    pub fn next_u64(&mut self) -> u64 {
        self.state = self.state.wrapping_add(0x9E37_79B9_7F4A_7C15);
        let mut z = self.state;
        z = (z ^ (z >> 30)).wrapping_mul(0xBF58_476D_1CE4_E5B9);
        z = (z ^ (z >> 27)).wrapping_mul(0x94D0_49BB_1331_11EB);
        z ^ (z >> 31)
    }

    /// Unbiased uniform integer in `0..bound` (`bound > 0`).
    #[inline]
    pub fn gen_range(&mut self, bound: u64) -> u64 {
        debug_assert!(bound > 0);
        let threshold = bound.wrapping_neg() % bound;
        loop {
            let r = self.next_u64();
            if r >= threshold {
                return r % bound;
            }
        }
    }
}

/// Bounded-memory reservoir sampler (Vitter's Algorithm R) that tracks physical row order.
pub struct ReservoirSampler<T> {
    capacity: usize,
    seen: u64,
    rng: DeterministicRng,
    items: Vec<(u64, T)>,
}

impl<T> ReservoirSampler<T> {
    pub fn new(capacity: usize, seed: u64) -> Self {
        Self {
            capacity,
            seen: 0,
            rng: DeterministicRng::seeded(seed),
            items: Vec::with_capacity(capacity.min(1024)),
        }
    }

    /// Decide whether the next streamed row should be retained in the reservoir.
    ///
    /// Returns `Some(slot)` if the caller should decode and store the row at `slot`
    /// (`slot == items.len()` appends; otherwise overwrites `items[slot]`), or `None` if the row
    /// should be skipped without decoding.
    #[inline]
    pub fn next_slot(&mut self) -> Option<(u64, usize)> {
        let row_idx = self.seen;
        self.seen += 1;
        if self.capacity == 0 {
            return None;
        }
        if self.items.len() < self.capacity {
            Some((row_idx, self.items.len()))
        } else {
            let j = self.rng.gen_range(self.seen) as usize;
            if j < self.capacity {
                Some((row_idx, j))
            } else {
                None
            }
        }
    }

    /// Insert a decoded item at the slot returned by [`Self::next_slot`].
    #[inline]
    pub fn put(&mut self, row_idx: u64, slot: usize, value: T) {
        if slot == self.items.len() {
            self.items.push((row_idx, value));
        } else {
            self.items[slot] = (row_idx, value);
        }
    }

    /// Total number of rows observed so far.
    pub fn total_rows(&self) -> u64 {
        self.seen
    }

    /// Finalize the sample in **physical scan order** (restoring order after Algorithm R swaps).
    pub fn into_ordered_samples(mut self) -> (u64, Vec<T>) {
        self.items.sort_unstable_by_key(|(idx, _)| *idx);
        let total = self.seen;
        let samples = self.items.into_iter().map(|(_, v)| v).collect();
        (total, samples)
    }
}

// ---- Memory-bounded sampled value & column statistics computation ----

/// Memory-bounded representation of one sampled column value for `ANALYZE`.
///
/// Values wider than [`STATS_WIDTH_THRESHOLD`] (1024 bytes) are never stored in
/// `most_common_vals` or `histogram_bounds`, so collapsing them at projection time into a compact
/// 128-bit content hash + `byte_width` bounds reservoir RAM strictly even on wide `TEXT`/`BYTEA`/
/// `JSONB`/`VECTOR` columns while preserving `avg_width`, `null_frac`, and `n_distinct`.
#[derive(Debug, Clone)]
pub enum SampledValue {
    Null,
    Small(Value, u32),
    Wide {
        hash: u64,
        hash2: u64,
        byte_width: u64,
    },
}

#[inline]
fn hash_bytes_128(tag: u8, bytes: &[u8]) -> (u64, u64) {
    let mut h1 = 0xCBF2_9CE4_8422_2325u64 ^ u64::from(tag);
    let mut h2 = 0x8422_2325_CBF2_9CE4u64 ^ (u64::from(tag) << 32);
    let (chunks, rem) = bytes.as_chunks::<8>();
    for chunk in chunks {
        let word = u64::from_le_bytes(*chunk);
        h1 = (h1 ^ word).wrapping_mul(0x1000_0000_01B3);
        h2 = (h2 ^ word.rotate_left(17)).wrapping_mul(0x9E37_79B9_7F4A_7C15);
    }
    for &b in rem {
        h1 = (h1 ^ u64::from(b)).wrapping_mul(0x1000_0000_01B3);
        h2 = (h2 ^ u64::from(b)).wrapping_mul(0x9E37_79B9_7F4A_7C15);
    }
    let mix = |mut z: u64| {
        z = (z ^ (z >> 30)).wrapping_mul(0xBF58_476D_1CE4_E5B9);
        z = (z ^ (z >> 27)).wrapping_mul(0x94D0_49BB_1331_11EB);
        z ^ (z >> 31)
    };
    (
        mix(h1 ^ (bytes.len() as u64)),
        mix(h2 ^ (bytes.len() as u64)),
    )
}

fn encode_canonical_for_hash(val: &Value, out: &mut Vec<u8>) {
    match val {
        Value::Array(items) => {
            out.push(0xA1);
            out.extend_from_slice(&(items.len() as u32).to_le_bytes());
            for item in items {
                encode_canonical_for_hash(item, out);
            }
        }
        Value::Row(row) => {
            let vals = row.values();
            out.push(0xA2);
            out.extend_from_slice(&(vals.len() as u32).to_le_bytes());
            for item in vals {
                encode_canonical_for_hash(item, out);
            }
        }
        _ => encode_sort_key(std::slice::from_ref(val), out),
    }
}

fn hash_wide_value(val: &Value, scratch: &mut Vec<u8>) -> (u64, u64) {
    match val {
        Value::Text(s) => hash_bytes_128(1, s.as_bytes()),
        Value::Bytea(b) => hash_bytes_128(2, b),
        Value::Vector(v) => {
            let mut h1 = 0xCBF2_9CE4_8422_2325u64 ^ 3;
            let mut h2 = 0x8422_2325_CBF2_9CE4u64 ^ (3u64 << 32);
            for &f in v {
                let bits = if f == 0.0 {
                    0u32
                } else if f.is_nan() {
                    f32::NAN.to_bits()
                } else {
                    f.to_bits()
                };
                h1 = (h1 ^ u64::from(bits)).wrapping_mul(0x1000_0000_01B3);
                h2 = (h2 ^ u64::from(bits).rotate_left(13)).wrapping_mul(0x9E37_79B9_7F4A_7C15);
            }
            let mix = |mut z: u64| {
                z = (z ^ (z >> 30)).wrapping_mul(0xBF58_476D_1CE4_E5B9);
                z = (z ^ (z >> 27)).wrapping_mul(0x94D0_49BB_1331_11EB);
                z ^ (z >> 31)
            };
            (mix(h1 ^ (v.len() as u64)), mix(h2 ^ (v.len() as u64)))
        }
        _ => {
            // Use canonical SQL sort-key encoding (with recursive Array/Row normalization) so
            // logically equal wide values (e.g. Numeric `1.0` vs `1.00`, `-0.0` vs `0.0`, or NaNs)
            // hash identically.
            scratch.clear();
            encode_canonical_for_hash(val, scratch);
            hash_bytes_128(4, scratch)
        }
    }
}

impl SampledValue {
    /// Convert an owned [`Value`] into a memory-bounded [`SampledValue`], immediately dropping
    /// any backing heap allocation wider than [`STATS_WIDTH_THRESHOLD`].
    pub fn from_value(val: Value, scratch: &mut Vec<u8>) -> Self {
        if val.is_null() || matches!(val, Value::NotLoaded { .. }) {
            return Self::Null;
        }
        scratch.clear();
        let width = value_serialized_width(&val, scratch);
        if width <= STATS_WIDTH_THRESHOLD {
            Self::Small(val, width as u32)
        } else {
            let (hash, hash2) = hash_wide_value(&val, scratch);
            Self::Wide {
                hash,
                hash2,
                byte_width: width,
            }
        }
    }

    /// Borrow-based conversion for callers holding `&Value` (e.g. [`compute_column_stats`]).
    pub fn from_value_ref(val: &Value, scratch: &mut Vec<u8>) -> Self {
        if val.is_null() || matches!(val, Value::NotLoaded { .. }) {
            return Self::Null;
        }
        scratch.clear();
        let width = value_serialized_width(val, scratch);
        if width <= STATS_WIDTH_THRESHOLD {
            Self::Small(val.clone(), width as u32)
        } else {
            let (hash, hash2) = hash_wide_value(val, scratch);
            Self::Wide {
                hash,
                hash2,
                byte_width: width,
            }
        }
    }

    #[inline]
    fn byte_width(&self) -> u64 {
        match self {
            Self::Null => 0,
            Self::Small(_, w) => u64::from(*w),
            Self::Wide { byte_width, .. } => *byte_width,
        }
    }

    #[inline]
    fn small_value(&self) -> Option<&Value> {
        match self {
            Self::Small(v, _) => Some(v),
            _ => None,
        }
    }

    #[inline]
    fn cmp_nonnull(&self, other: &Self) -> Ordering {
        match (self, other) {
            (Self::Small(a, _), Self::Small(b, _)) => a.cmp(b),
            (Self::Small(_, _), Self::Wide { .. }) => Ordering::Less,
            (Self::Wide { .. }, Self::Small(_, _)) => Ordering::Greater,
            (
                Self::Wide {
                    hash: h1,
                    hash2: k1,
                    byte_width: w1,
                },
                Self::Wide {
                    hash: h2,
                    hash2: k2,
                    byte_width: w2,
                },
            ) => h1.cmp(h2).then_with(|| k1.cmp(k2)).then_with(|| w1.cmp(w2)),
            (Self::Null, Self::Null) => Ordering::Equal,
            (Self::Null, _) => Ordering::Less,
            (_, Self::Null) => Ordering::Greater,
        }
    }
}

/// Compute [`ColumnStats`] from sampled values in physical scan order.
pub fn compute_column_stats(column_name: String, values: &[Value], total_rows: u64) -> ColumnStats {
    let mut scratch = Vec::new();
    let sampled: Vec<SampledValue> = values
        .iter()
        .map(|v| SampledValue::from_value_ref(v, &mut scratch))
        .collect();
    compute_column_stats_sampled(column_name, &sampled, total_rows)
}

/// Compute [`ColumnStats`] from memory-bounded [`SampledValue`]s in physical scan order.
pub fn compute_column_stats_sampled(
    column_name: String,
    values: &[SampledValue],
    total_rows: u64,
) -> ColumnStats {
    let sample_size = values.len() as u64;
    if sample_size == 0 || total_rows == 0 {
        return ColumnStats {
            column_name,
            ..ColumnStats::default()
        };
    }

    let mut null_count = 0u64;
    let mut total_width = 0u64;
    let mut nonnull: Vec<(&SampledValue, usize)> = Vec::with_capacity(values.len());

    for val in values {
        if matches!(val, SampledValue::Null) {
            null_count += 1;
        } else {
            total_width = total_width.saturating_add(val.byte_width());
            let phys_idx = nonnull.len();
            nonnull.push((val, phys_idx));
        }
    }

    let null_frac = (null_count as f64 / sample_size as f64) as f32;
    let n_nonnull = nonnull.len() as u64;
    if n_nonnull == 0 {
        return ColumnStats {
            column_name,
            null_frac,
            avg_width: 0,
            n_distinct: 0.0,
            most_common_vals: Vec::new(),
            most_common_freqs: Vec::new(),
            histogram_bounds: Vec::new(),
            correlation: 0.0,
        };
    }

    let avg_width = ((total_width + n_nonnull / 2) / n_nonnull).clamp(1, i32::MAX as u64) as i32;

    // Sort non-null values stably by SQL order (`Value::cmp` for small values, 128-bit hash for
    // wide values), preserving physical order on ties.
    nonnull.sort_by(|a, b| a.0.cmp_nonnull(b.0));

    // Group identical values and track sorted rank spans for Spearman correlation.
    let mut groups: Vec<(&SampledValue, u64, usize, usize)> = Vec::new();
    let mut i = 0;
    while i < nonnull.len() {
        let (val, _) = nonnull[i];
        let start = i;
        i += 1;
        while i < nonnull.len() && nonnull[i].0.cmp_nonnull(val) == Ordering::Equal {
            i += 1;
        }
        groups.push((val, (i - start) as u64, start, i));
    }

    let d = groups.len() as f64;
    let f1 = groups.iter().filter(|g| g.1 == 1).count() as f64;

    // Spearman rank correlation between physical scan order and sorted logical order over compact
    // values (excluding wide hash-only values so arbitrary hash order never distorts correlation).
    let correlation = compute_correlation(&nonnull, &groups);

    // Distinct value estimation (exact when full table sampled, Haas-Stokes / Jackknife when sampled).
    let n_nonnull_f = n_nonnull as f64;
    let sample_f = sample_size as f64;
    let total_f = total_rows as f64;
    let est_nonnull_total = total_f * (n_nonnull_f / sample_f);

    let est_distinct = if sample_size >= total_rows || f1 == 0.0 {
        d
    } else if d >= n_nonnull_f {
        est_nonnull_total
    } else {
        // PostgreSQL's Haas-Stokes DUJ1 estimator (`src/backend/commands/analyze.c`).
        let numer = n_nonnull_f * d;
        let denom = (n_nonnull_f - f1) + f1 * (n_nonnull_f / est_nonnull_total.max(1.0));
        (numer / denom.max(1.0)).clamp(d, est_nonnull_total.max(d))
    };

    // PostgreSQL sign convention: > 10% of rows distinct => negative fraction in [-1.0, 0.0).
    let n_distinct = if est_distinct > 0.1 * total_f {
        -((est_distinct / total_f).clamp(0.0, 1.0)) as f32
    } else {
        est_distinct.max(1.0) as f32
    };

    // Top-32 MCVs: require count >= 2 and compact width (`SampledValue::Small`); when there are
    // more than MAX_MCV_COUNT distinct values, require frequency >= 1.25x average count so uniform
    // high-cardinality columns go to the histogram instead of stuffing arbitrary entries into MCVs.
    let mut by_freq: Vec<(usize, u64)> = groups
        .iter()
        .enumerate()
        .filter(|(_, g)| g.1 >= 2 && g.0.small_value().is_some())
        .map(|(idx, g)| (idx, g.1))
        .collect();
    by_freq.sort_by(|a, b| {
        b.1.cmp(&a.1)
            .then_with(|| groups[a.0].0.cmp_nonnull(groups[b.0].0))
    });

    let all_fit = groups.len() <= MAX_MCV_COUNT;
    let avg_count = n_nonnull_f / est_distinct.max(1.0);
    let min_mcv_count = if all_fit {
        2.0
    } else {
        (1.25 * avg_count).max(2.0)
    };

    let mut mcv_group_flags = vec![false; groups.len()];
    let mut most_common_vals = Vec::new();
    let mut most_common_freqs = Vec::new();
    for (g_idx, count) in by_freq.into_iter().take(MAX_MCV_COUNT) {
        if (count as f64) < min_mcv_count {
            break;
        }
        mcv_group_flags[g_idx] = true;
        most_common_vals.push(groups[g_idx].0.small_value().unwrap().clone());
        most_common_freqs.push((count as f64 / sample_f) as f32);
    }

    // Build up to 64 equi-depth histogram bounds over non-null, non-MCV, compact values (already sorted!).
    let mut remaining: Vec<&Value> = Vec::new();
    let mut rem_distinct = 0usize;
    for (g_idx, (val, count, _, _)) in groups.iter().enumerate() {
        if !mcv_group_flags[g_idx]
            && let Some(small) = val.small_value()
        {
            rem_distinct += 1;
            remaining.extend(std::iter::repeat_n(small, *count as usize));
        }
    }

    let histogram_bounds = if rem_distinct < 2 {
        Vec::new()
    } else {
        let m = remaining.len();
        let num_bounds = MAX_HISTOGRAM_BOUNDS.min(m);
        let mut bounds = Vec::with_capacity(num_bounds);
        for b in 0..num_bounds {
            let idx = (b * (m - 1)) / (num_bounds - 1);
            bounds.push(remaining[idx].clone());
        }
        bounds
    };

    ColumnStats {
        column_name,
        null_frac,
        avg_width,
        n_distinct,
        most_common_vals,
        most_common_freqs,
        histogram_bounds,
        correlation,
    }
}

/// Compute Spearman rank correlation between physical scan order and sorted logical rank over
/// compact (`SampledValue::Small`) values (using average ranks for ties).
///
/// Wide values (`SampledValue::Wide`, wider than `STATS_WIDTH_THRESHOLD`) are excluded so their
/// hash ordering never distorts correlation; returns `0.0` when all non-null values are wide and
/// `1.0` when compact values have `<= 1` distinct value.
fn compute_correlation(
    nonnull: &[(&SampledValue, usize)],
    groups: &[(&SampledValue, u64, usize, usize)],
) -> f32 {
    // Because `SampledValue::cmp_nonnull` places all `Small` entries before all `Wide` entries,
    // compact groups form a prefix of `groups` and compact items form `nonnull[..small_n]`.
    let small_group_end = groups
        .iter()
        .position(|g| g.0.small_value().is_none())
        .unwrap_or(groups.len());
    if small_group_end == 0 {
        return 0.0;
    }
    let small_n = groups[small_group_end - 1].3;
    if small_n <= 1 || small_group_end <= 1 {
        return 1.0;
    }

    // When wide values were interspersed in physical order, remap each compact item's physical
    // position to its dense rank `0..small_n` so `mean` and `var_x` remain exact.
    let has_wide = small_n < nonnull.len();
    let phys_ranks: Vec<usize> = if has_wide {
        let mut order: Vec<usize> = (0..small_n).collect();
        order.sort_unstable_by_key(|&idx| nonnull[idx].1);
        let mut ranks = vec![0usize; small_n];
        for (dense_rank, &idx) in order.iter().enumerate() {
            ranks[idx] = dense_rank;
        }
        ranks
    } else {
        Vec::new()
    };

    let nf = small_n as f64;
    let mean = (nf - 1.0) / 2.0;
    let mut cov = 0.0f64;
    let mut var_x = 0.0f64;
    let mut var_y = 0.0f64;

    for &(_, _, start, end) in &groups[..small_group_end] {
        let avg_rank = ((start + end - 1) as f64) / 2.0;
        let dy = avg_rank - mean;
        for (idx, &(_, phys_idx)) in nonnull[start..end].iter().enumerate() {
            let x = if has_wide {
                phys_ranks[start + idx] as f64
            } else {
                phys_idx as f64
            };
            let dx = x - mean;
            cov += dx * dy;
            var_x += dx * dx;
            var_y += dy * dy;
        }
    }

    let denom = (var_x * var_y).sqrt();
    if denom == 0.0 {
        return 1.0;
    }
    (cov / denom).clamp(-1.0, 1.0) as f32
}

/// Fast serialized byte width of a non-null [`Value`], matching [`encode_value`].
fn value_serialized_width(val: &Value, scratch: &mut Vec<u8>) -> u64 {
    match val {
        Value::Null | Value::NotLoaded { .. } => 0,
        Value::Bool(_) => 2,
        Value::Date(_) => 5,
        Value::Int64(_)
        | Value::Float64(_)
        | Value::Timestamp(_)
        | Value::LocalTimestamp(_)
        | Value::Time(_) => 9,
        Value::Uuid(_) => 17,
        Value::Text(s) => 5 + s.len() as u64,
        Value::Bytea(b) => 5 + b.len() as u64,
        Value::Vector(v) => 5 + (v.len() as u64) * 4,
        _ => {
            scratch.clear();
            encode_value(val, scratch);
            scratch.len() as u64
        }
    }
}

// ---- Pure, zero-I/O selectivity estimators ----

/// Estimate selectivity of `col IS NULL` (`negated = false`) or `col IS NOT NULL` (`negated = true`).
pub fn estimate_is_null_selectivity(col: &ColumnStats, negated: bool) -> f64 {
    let nf = f64::from(col.null_frac).clamp(0.0, 1.0);
    if negated { 1.0 - nf } else { nf }
}

/// Estimate selectivity of `col = value` when `row_count` is not supplied separately.
///
/// Uses exact MCV frequency if present; otherwise `(1 - null_frac - sum(mcv_freqs)) / remaining_distinct`.
/// When `col.n_distinct < 0.0` (fractional distinct count) and no `row_count` is known, prefer
/// [`estimate_eq_selectivity_with_rows`] or [`TableStats::estimate_eq_selectivity`].
pub fn estimate_eq_selectivity(col: &ColumnStats, value: &Value) -> f64 {
    // If `n_distinct < 0`, infer a default table scale from histogram/MCVs or 1000 rows so
    // callers that only pass `&ColumnStats` still get a sensible selectivity.
    let inferred_rows = if col.n_distinct < 0.0 {
        let base = col.histogram_bounds.len().max(col.most_common_vals.len()) as u64;
        base.max(1_000)
    } else {
        0
    };
    estimate_eq_selectivity_with_rows(col, value, inferred_rows)
}

/// Estimate selectivity of `col = value` using `col` and the table's `row_count`.
pub fn estimate_eq_selectivity_with_rows(col: &ColumnStats, value: &Value, row_count: u64) -> f64 {
    if value.is_null() {
        return 0.0;
    }
    for (mcv, &freq) in col.most_common_vals.iter().zip(&col.most_common_freqs) {
        if mcv.cmp_sql(value) == Some(Ordering::Equal) {
            return f64::from(freq).clamp(0.0, 1.0);
        }
    }
    let mcv_sum: f64 = col.most_common_freqs.iter().map(|&f| f64::from(f)).sum();
    let other_frac = (1.0 - f64::from(col.null_frac) - mcv_sum).max(0.0);
    if other_frac <= 0.0 {
        return 0.0;
    }
    let total_distinct = col.effective_n_distinct(row_count);
    let remaining_distinct = (total_distinct - col.most_common_vals.len() as f64).max(1.0);
    (other_frac / remaining_distinct).clamp(0.0, other_frac)
}

/// Estimate selectivity of a range predicate (`lower..upper`) over `col` using MCVs and
/// equi-depth histogram interpolation.
pub fn estimate_range_selectivity(
    col: &ColumnStats,
    lower: Bound<&Value>,
    upper: Bound<&Value>,
) -> f64 {
    let inferred_rows = if col.n_distinct < 0.0 {
        (col.histogram_bounds.len().max(col.most_common_vals.len()) as u64).max(1_000)
    } else {
        0
    };
    estimate_range_selectivity_with_rows(col, lower, upper, inferred_rows)
}

/// Estimate selectivity of a range predicate (`lower..upper`) using `col` and `row_count`.
pub fn estimate_range_selectivity_with_rows(
    col: &ColumnStats,
    lower: Bound<&Value>,
    upper: Bound<&Value>,
    row_count: u64,
) -> f64 {
    if matches!(lower, Bound::Included(v) | Bound::Excluded(v) if v.is_null())
        || matches!(upper, Bound::Included(v) | Bound::Excluded(v) if v.is_null())
    {
        return 0.0;
    }

    // Check for empty or degenerate point ranges.
    match (lower, upper) {
        (Bound::Included(lo), Bound::Included(hi)) => match lo.cmp(hi) {
            Ordering::Greater => return 0.0,
            Ordering::Equal => return estimate_eq_selectivity_with_rows(col, lo, row_count),
            Ordering::Less => {}
        },
        (Bound::Included(lo) | Bound::Excluded(lo), Bound::Included(hi) | Bound::Excluded(hi))
            if lo.cmp(hi) != Ordering::Less =>
        {
            return 0.0;
        }
        _ => {}
    }

    let nonnull_frac = (1.0 - f64::from(col.null_frac)).clamp(0.0, 1.0);
    if nonnull_frac <= 0.0 {
        return 0.0;
    }
    if matches!(lower, Bound::Unbounded) && matches!(upper, Bound::Unbounded) {
        return nonnull_frac;
    }

    // 1. Exact MCV contribution.
    let mut mcv_match = 0.0f64;
    let mut mcv_sum = 0.0f64;
    for (val, &freq) in col.most_common_vals.iter().zip(&col.most_common_freqs) {
        let f = f64::from(freq);
        mcv_sum += f;
        if value_in_range(val, lower, upper) {
            mcv_match += f;
        }
    }

    // 2. Histogram contribution over non-null, non-MCV values.
    let hist_weight = (nonnull_frac - mcv_sum).max(0.0);
    let hist_match = if hist_weight <= 0.0 {
        0.0
    } else if col.histogram_bounds.len() >= 2 {
        let cdf_hi = match upper {
            Bound::Unbounded => 1.0,
            Bound::Included(hi) => histogram_cdf(&col.histogram_bounds, hi, true),
            Bound::Excluded(hi) => histogram_cdf(&col.histogram_bounds, hi, false),
        };
        let cdf_lo = match lower {
            Bound::Unbounded => 0.0,
            Bound::Included(lo) => histogram_cdf(&col.histogram_bounds, lo, false),
            Bound::Excluded(lo) => histogram_cdf(&col.histogram_bounds, lo, true),
        };
        hist_weight * (cdf_hi - cdf_lo).clamp(0.0, 1.0)
    } else {
        // Fallback when no histogram was built (e.g. tiny table with 1 remaining distinct value).
        let default_sel = match (lower, upper) {
            (Bound::Unbounded, _) | (_, Bound::Unbounded) => 1.0 / 3.0,
            _ => 0.25,
        };
        hist_weight * default_sel
    };

    (mcv_match + hist_match).clamp(0.0, nonnull_frac)
}

fn value_in_range(val: &Value, lower: Bound<&Value>, upper: Bound<&Value>) -> bool {
    let ok_lo = match lower {
        Bound::Unbounded => true,
        Bound::Included(lo) => val.cmp(lo) != Ordering::Less,
        Bound::Excluded(lo) => val.cmp(lo) == Ordering::Greater,
    };
    let ok_hi = match upper {
        Bound::Unbounded => true,
        Bound::Included(hi) => val.cmp(hi) != Ordering::Greater,
        Bound::Excluded(hi) => val.cmp(hi) == Ordering::Less,
    };
    ok_lo && ok_hi
}

/// Cumulative distribution function `P(X <= target)` (when `inclusive`) or `P(X < target)`
/// (when `!inclusive`) interpolated across equi-depth `bounds` (`bounds.len() >= 2`).
fn histogram_cdf(bounds: &[Value], target: &Value, inclusive: bool) -> f64 {
    let k = bounds.len() - 1;
    let kf = k as f64;

    match target.cmp(&bounds[0]) {
        Ordering::Less => return 0.0,
        Ordering::Equal if !inclusive => return 0.0,
        _ => {}
    }
    match target.cmp(&bounds[k]) {
        Ordering::Greater => return 1.0,
        Ordering::Equal if inclusive => return 1.0,
        _ => {}
    }

    // Binary search for the range of bounds equal to `target` or the enclosing bucket.
    let first_ge = bounds.partition_point(|b| b.cmp(target) == Ordering::Less);
    if first_ge < bounds.len() && bounds[first_ge].cmp(target) == Ordering::Equal {
        if inclusive {
            let mut last_eq = first_ge;
            while last_eq + 1 < bounds.len() && bounds[last_eq + 1].cmp(target) == Ordering::Equal {
                last_eq += 1;
            }
            return (last_eq as f64) / kf;
        }
        return (first_ge as f64) / kf;
    }

    // `bounds[first_ge - 1] < target < bounds[first_ge]`.
    if first_ge == 0 {
        return 0.0;
    }
    if first_ge >= bounds.len() {
        return 1.0;
    }
    let bucket = first_ge - 1;
    let lo = &bounds[bucket];
    let hi = &bounds[bucket + 1];
    let frac = interpolate_between(lo, hi, target);
    ((bucket as f64) + frac) / kf
}

/// Linear interpolation fraction `(target - lo) / (hi - lo)` in `[0.0, 1.0]`.
fn interpolate_between(lo: &Value, hi: &Value, target: &Value) -> f64 {
    if let (Some(a), Some(b), Some(x)) = (
        value_to_scalar(lo),
        value_to_scalar(hi),
        value_to_scalar(target),
    ) {
        let span = b - a;
        if span.is_finite() && span > 0.0 {
            return ((x - a) / span).clamp(0.0, 1.0);
        }
    }
    if let (Value::Text(a), Value::Text(b), Value::Text(x)) = (lo, hi, target) {
        return interpolate_bytes(a.as_bytes(), b.as_bytes(), x.as_bytes());
    }
    if let (Value::Bytea(a), Value::Bytea(b), Value::Bytea(x)) = (lo, hi, target) {
        return interpolate_bytes(a, b, x);
    }
    0.5
}

fn value_to_scalar(val: &Value) -> Option<f64> {
    match val {
        Value::Bool(b) => Some(if *b { 1.0 } else { 0.0 }),
        Value::Int64(i) => Some(*i as f64),
        Value::Float64(f) if f.is_finite() => Some(*f),
        Value::Numeric(n) if n.is_finite() => Some(n.to_f64()),
        Value::Date(d) => Some(f64::from(*d)),
        Value::Time(us) | Value::Timestamp(us) | Value::LocalTimestamp(us) => Some(*us as f64),
        _ => None,
    }
}

/// PostgreSQL-style base-256 prefix interpolation for ordered byte/text slices.
fn interpolate_bytes(lo: &[u8], hi: &[u8], target: &[u8]) -> f64 {
    let common = lo
        .iter()
        .zip(hi)
        .zip(target)
        .take_while(|((a, b), c)| a == b && b == c)
        .count();
    let to_f64 = |s: &[u8]| -> f64 {
        let mut acc = 0.0f64;
        let mut scale = 1.0f64;
        for &byte in s.iter().skip(common).take(8) {
            scale /= 256.0;
            acc += f64::from(byte) * scale;
        }
        acc
    };
    let a = to_f64(lo);
    let b = to_f64(hi);
    let x = to_f64(target);
    let span = b - a;
    if span > 0.0 {
        ((x - a) / span).clamp(0.0, 1.0)
    } else {
        0.5
    }
}

// ---- Simple AST predicate extraction for planner selectivity ----

fn extract_column_name(expr: &Expr) -> Option<&str> {
    match expr {
        Expr::Identifier(name) => Some(name.as_str()),
        Expr::CompoundIdent(parts) => parts.last().map(String::as_str),
        _ => None,
    }
}

fn extract_const_value(expr: &Expr, params: &[Value]) -> Option<Value> {
    match expr {
        Expr::Literal(v) => Some(v.clone()),
        Expr::Param(idx) => idx.checked_sub(1).and_then(|i| params.get(i)).cloned(),
        Expr::Unary {
            op: UnaryOp::Neg,
            expr: inner,
        } => match extract_const_value(inner, params)? {
            Value::Int64(n) => n.checked_neg().map(Value::Int64),
            Value::Float64(f) => Some(Value::Float64(-f)),
            _ => None,
        },
        Expr::Cast {
            expr: inner,
            data_type,
            ..
        } => {
            let v = extract_const_value(inner, params)?;
            v.cast_to(data_type).ok()
        }
        _ => None,
    }
}

fn flip_cmp(op: BinaryOp) -> Option<BinaryOp> {
    Some(match op {
        BinaryOp::Eq => BinaryOp::Eq,
        BinaryOp::Neq => BinaryOp::Neq,
        BinaryOp::Lt => BinaryOp::Gt,
        BinaryOp::Lte => BinaryOp::Gte,
        BinaryOp::Gt => BinaryOp::Lt,
        BinaryOp::Gte => BinaryOp::Lte,
        _ => return None,
    })
}

fn extract_col_const_cmp<'a>(
    left: &'a Expr,
    op: BinaryOp,
    right: &'a Expr,
    params: &[Value],
) -> Option<(&'a str, BinaryOp, Value)> {
    if !matches!(
        op,
        BinaryOp::Eq | BinaryOp::Neq | BinaryOp::Lt | BinaryOp::Lte | BinaryOp::Gt | BinaryOp::Gte
    ) {
        return None;
    }
    if let (Some(col), Some(val)) = (
        extract_column_name(left),
        extract_const_value(right, params),
    ) {
        return Some((col, op, val));
    }
    if let (Some(val), Some(col)) = (
        extract_const_value(left, params),
        extract_column_name(right),
    ) {
        return Some((col, flip_cmp(op)?, val));
    }
    None
}

fn is_const_array_expr(expr: &Expr) -> bool {
    match expr {
        Expr::ArrayLiteral(items) => items.iter().all(is_const_or_param),
        Expr::Cast {
            expr,
            is_domain: false,
            ..
        } => is_const_array_expr(expr),
        _ => is_const_or_param(expr),
    }
}

fn coerce_value_for_col(val: Value, dt: &DataType) -> Option<Value> {
    if val.is_null() {
        return Some(Value::Null);
    }
    if &val.data_type() == dt {
        return Some(val);
    }
    let casted = val.cast_to(dt).ok()?;
    // Reject lossy fractional-to-integer coercions (e.g. `1.4` -> `Int64(1)`) so `x = 1.4`
    // doesn't spuriously match integer MCV `1`.
    if matches!(
        dt,
        DataType::Int2 | DataType::Int4 | DataType::Int8 | DataType::Oid
    ) && matches!(val, Value::Float64(_) | Value::Numeric(_))
        && casted.cmp_sql(&val) != Some(Ordering::Equal)
    {
        return None;
    }
    Some(casted)
}

fn eval_const_for_col(expr: &Expr, dt: &DataType, env: &RowEnv<'_>) -> Option<Value> {
    match expr {
        Expr::Literal(v) => return coerce_value_for_col(v.clone(), dt),
        Expr::Param(idx) => {
            let v = idx.checked_sub(1).and_then(|i| env.params.get(i))?;
            return coerce_value_for_col(v.clone(), dt);
        }
        _ => {}
    }
    if !is_const_or_param(expr) {
        return None;
    }
    let val = eval_expr(expr, env).ok()?;
    coerce_value_for_col(val, dt)
}

fn extract_schema_col_const_cmp(
    expr: &Expr,
    schema: &TableSchema,
    alias: Option<&str>,
    env: &RowEnv<'_>,
) -> Option<(usize, BinaryOp, Value)> {
    let Expr::Binary { left, op, right } = expr else {
        return None;
    };
    if !matches!(
        op,
        BinaryOp::Eq | BinaryOp::Neq | BinaryOp::Lt | BinaryOp::Lte | BinaryOp::Gt | BinaryOp::Gte
    ) {
        return None;
    }
    if let Some(col_name) = extract_col_for_scan(left, schema, alias)
        && let Some(col_idx) = schema.col_index(col_name)
        && let Some(val) = eval_const_for_col(right, &schema.columns[col_idx].data_type, env)
    {
        return Some((col_idx, *op, val));
    }
    if let Some(col_name) = extract_col_for_scan(right, schema, alias)
        && let Some(col_idx) = schema.col_index(col_name)
        && let Some(val) = eval_const_for_col(left, &schema.columns[col_idx].data_type, env)
    {
        return Some((col_idx, flip_cmp(*op)?, val));
    }
    None
}

fn bound_is_null(bound: &Bound<Value>) -> bool {
    matches!(bound, Bound::Included(v) | Bound::Excluded(v) if v.is_null())
}

fn tighten_lower(current: &mut Bound<Value>, next: Bound<Value>) {
    if bound_is_null(current) {
        return;
    }
    if bound_is_null(&next) {
        *current = next;
        return;
    }
    match (&*current, &next) {
        (Bound::Unbounded, _) => *current = next,
        (Bound::Included(a), Bound::Included(b)) if b.cmp(a) == Ordering::Greater => {
            *current = next;
        }
        (Bound::Included(a), Bound::Excluded(b)) if b.cmp(a) != Ordering::Less => {
            *current = next;
        }
        (Bound::Excluded(a), Bound::Included(b) | Bound::Excluded(b))
            if b.cmp(a) == Ordering::Greater =>
        {
            *current = next;
        }
        _ => {}
    }
}

fn tighten_upper(current: &mut Bound<Value>, next: Bound<Value>) {
    if bound_is_null(current) {
        return;
    }
    if bound_is_null(&next) {
        *current = next;
        return;
    }
    match (&*current, &next) {
        (Bound::Unbounded, _) => *current = next,
        (Bound::Included(a), Bound::Included(b)) if b.cmp(a) == Ordering::Less => {
            *current = next;
        }
        (Bound::Included(a), Bound::Excluded(b)) if b.cmp(a) != Ordering::Greater => {
            *current = next;
        }
        (Bound::Excluded(a), Bound::Included(b) | Bound::Excluded(b))
            if b.cmp(a) == Ordering::Less =>
        {
            *current = next;
        }
        _ => {}
    }
}

fn tighten_lower_bound(bound: &BoundExpr, dt: &DataType, env: &RowEnv<'_>) -> Option<Bound<Value>> {
    match bound {
        BoundExpr::Unbounded | BoundExpr::NotNull | BoundExpr::PrefixEnd(_) | BoundExpr::Empty => {
            Some(Bound::Unbounded)
        }
        BoundExpr::Inclusive(e) => Some(Bound::Included(eval_const_for_col(e, dt, env)?)),
        BoundExpr::Exclusive(e) => Some(Bound::Excluded(eval_const_for_col(e, dt, env)?)),
        BoundExpr::All(parts) => {
            let mut cur = Bound::Unbounded;
            for p in parts {
                tighten_lower(&mut cur, tighten_lower_bound(p, dt, env)?);
            }
            Some(cur)
        }
    }
}

fn tighten_upper_bound(bound: &BoundExpr, dt: &DataType, env: &RowEnv<'_>) -> Option<Bound<Value>> {
    match bound {
        BoundExpr::Unbounded | BoundExpr::NotNull | BoundExpr::Empty => Some(Bound::Unbounded),
        BoundExpr::PrefixEnd(prefix) => Some(match crate::like::next_text_prefix(prefix) {
            Some(upper) => Bound::Excluded(Value::Text(upper)),
            None => Bound::Unbounded,
        }),
        BoundExpr::Inclusive(e) => Some(Bound::Included(eval_const_for_col(e, dt, env)?)),
        BoundExpr::Exclusive(e) => Some(Bound::Excluded(eval_const_for_col(e, dt, env)?)),
        BoundExpr::All(parts) => {
            let mut cur = Bound::Unbounded;
            for p in parts {
                tighten_upper(&mut cur, tighten_upper_bound(p, dt, env)?);
            }
            Some(cur)
        }
    }
}

fn combine_column_range<'a>(
    left: &'a Expr,
    right: &'a Expr,
    params: &[Value],
) -> Option<(&'a str, Bound<Value>, Bound<Value>)> {
    let Expr::Binary {
        left: l1,
        op: op1,
        right: r1,
    } = left
    else {
        return None;
    };
    let Expr::Binary {
        left: l2,
        op: op2,
        right: r2,
    } = right
    else {
        return None;
    };
    let (c1, o1, v1) = extract_col_const_cmp(l1, *op1, r1, params)?;
    let (c2, o2, v2) = extract_col_const_cmp(l2, *op2, r2, params)?;
    if !c1.eq_ignore_ascii_case(c2) {
        return None;
    }
    match (o1, o2) {
        (BinaryOp::Gt, BinaryOp::Lt) => Some((c1, Bound::Excluded(v1), Bound::Excluded(v2))),
        (BinaryOp::Gt, BinaryOp::Lte) => Some((c1, Bound::Excluded(v1), Bound::Included(v2))),
        (BinaryOp::Gte, BinaryOp::Lt) => Some((c1, Bound::Included(v1), Bound::Excluded(v2))),
        (BinaryOp::Gte, BinaryOp::Lte) => Some((c1, Bound::Included(v1), Bound::Included(v2))),
        (BinaryOp::Lt, BinaryOp::Gt) => Some((c1, Bound::Excluded(v2), Bound::Excluded(v1))),
        (BinaryOp::Lte, BinaryOp::Gt) => Some((c1, Bound::Excluded(v2), Bound::Included(v1))),
        (BinaryOp::Lt, BinaryOp::Gte) => Some((c1, Bound::Included(v2), Bound::Excluded(v1))),
        (BinaryOp::Lte, BinaryOp::Gte) => Some((c1, Bound::Included(v2), Bound::Included(v1))),
        _ => None,
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn unique_ascending_column_stats_and_range_selectivity() {
        let vals: Vec<Value> = (1..=1000).map(Value::Int64).collect();
        let col = compute_column_stats("id".into(), &vals, 1000);
        assert_eq!(col.null_frac, 0.0);
        assert_eq!(col.avg_width, 9);
        assert!((col.n_distinct - (-1.0)).abs() < 1e-5, "{}", col.n_distinct);
        assert!(col.most_common_vals.is_empty());
        assert_eq!(col.histogram_bounds.len(), MAX_HISTOGRAM_BOUNDS);
        assert_eq!(col.histogram_bounds[0], Value::Int64(1));
        assert_eq!(col.histogram_bounds[63], Value::Int64(1000));
        assert!((col.correlation - 1.0).abs() < 1e-5, "{}", col.correlation);

        let eq = estimate_eq_selectivity_with_rows(&col, &Value::Int64(42), 1000);
        assert!((eq - 0.001).abs() < 1e-5, "{eq}");

        let half = estimate_range_selectivity_with_rows(
            &col,
            Bound::Included(&Value::Int64(250)),
            Bound::Included(&Value::Int64(750)),
            1000,
        );
        assert!((half - 0.5).abs() < 0.02, "{half}");

        let lt100 = estimate_range_selectivity_with_rows(
            &col,
            Bound::Unbounded,
            Bound::Excluded(&Value::Int64(100)),
            1000,
        );
        assert!((lt100 - 0.1).abs() < 0.02, "{lt100}");
    }

    #[test]
    fn descending_column_has_negative_one_correlation() {
        let vals: Vec<Value> = (1..=500).rev().map(Value::Int64).collect();
        let col = compute_column_stats("x".into(), &vals, 500);
        assert!(
            (col.correlation - (-1.0)).abs() < 1e-5,
            "{}",
            col.correlation
        );
    }

    #[test]
    fn skewed_column_captures_mcvs_and_estimates_eq_and_range() {
        let mut vals = Vec::with_capacity(1000);
        for _ in 0..500 {
            vals.push(Value::Int64(0));
        }
        for _ in 0..200 {
            vals.push(Value::Int64(1));
        }
        for i in 2..=301 {
            vals.push(Value::Int64(i));
        }
        let col = compute_column_stats("k".into(), &vals, 1000);
        assert_eq!(col.most_common_vals, vec![Value::Int64(0), Value::Int64(1)]);
        assert!((col.most_common_freqs[0] - 0.5).abs() < 1e-5);
        assert!((col.most_common_freqs[1] - 0.2).abs() < 1e-5);

        let eq0 = estimate_eq_selectivity_with_rows(&col, &Value::Int64(0), 1000);
        let eq1 = estimate_eq_selectivity_with_rows(&col, &Value::Int64(1), 1000);
        let eq_tail = estimate_eq_selectivity_with_rows(&col, &Value::Int64(150), 1000);
        assert!((eq0 - 0.5).abs() < 1e-5, "{eq0}");
        assert!((eq1 - 0.2).abs() < 1e-5, "{eq1}");
        assert!((eq_tail - 0.001).abs() < 1e-4, "{eq_tail}");

        // Range [0, 151] covers MCVs 0 (0.5) + 1 (0.2) + half of tail [2..301] (0.15) = 0.85
        let rng = estimate_range_selectivity_with_rows(
            &col,
            Bound::Included(&Value::Int64(0)),
            Bound::Included(&Value::Int64(151)),
            1000,
        );
        assert!((rng - 0.85).abs() < 0.03, "{rng}");
    }

    #[test]
    fn high_null_column_and_all_null_column() {
        let mut vals = vec![Value::Null; 700];
        vals.extend((0..300).map(|i| Value::Text(format!("v{i}"))));
        let col = compute_column_stats("note".into(), &vals, 1000);
        assert!((col.null_frac - 0.7).abs() < 1e-5);
        assert!((estimate_is_null_selectivity(&col, false) - 0.7).abs() < 1e-5);
        assert!((estimate_is_null_selectivity(&col, true) - 0.3).abs() < 1e-5);

        let all_nulls = vec![Value::Null; 100];
        let null_col = compute_column_stats("empty".into(), &all_nulls, 100);
        assert_eq!(null_col.null_frac, 1.0);
        assert_eq!(null_col.avg_width, 0);
        assert_eq!(null_col.n_distinct, 0.0);
        assert_eq!(
            estimate_eq_selectivity_with_rows(&null_col, &Value::Int64(1), 100),
            0.0
        );
    }

    #[test]
    fn nan_and_inf_values_roundtrip_through_json_serde() {
        let vals = vec![
            Value::Float64(f64::NEG_INFINITY),
            Value::Float64(1.5),
            Value::Float64(f64::INFINITY),
            Value::Float64(f64::NAN),
            Value::Float64(f64::NAN),
        ];
        let col = compute_column_stats("f".into(), &vals, 5);
        let stats = TableStats {
            version: STATS_VERSION,
            row_count: 5,
            sample_size: 5,
            analyzed_at_ms: 1_700_000_000_000,
            columns: vec![col],
        };
        let bytes = to_json(&stats).unwrap();
        let decoded: TableStats = from_json(&bytes).unwrap();
        assert_eq!(decoded.row_count, 5);
        assert_eq!(decoded.columns.len(), 1);
        assert_eq!(decoded.columns[0].most_common_vals.len(), 1);
        assert!(matches!(
            decoded.columns[0].most_common_vals[0],
            Value::Float64(f) if f.is_nan()
        ));
    }

    #[test]
    fn reservoir_sampler_preserves_physical_order() {
        let mut sampler = ReservoirSampler::new(100, 42);
        for i in 0..5_000u64 {
            if let Some((idx, slot)) = sampler.next_slot() {
                sampler.put(idx, slot, i);
            }
        }
        let (total, samples) = sampler.into_ordered_samples();
        assert_eq!(total, 5_000);
        assert_eq!(samples.len(), 100);
        assert!(samples.windows(2).all(|w| w[0] < w[1]));
    }

    #[test]
    fn not_between_with_null_bounds_and_wide_values_width_threshold() {
        let vals: Vec<Value> = (1..=100).map(Value::Int64).collect();
        let col = compute_column_stats("x".into(), &vals, 100);
        let stats = TableStats {
            version: STATS_VERSION,
            row_count: 100,
            sample_size: 100,
            analyzed_at_ms: 0,
            columns: vec![col],
        };
        // x NOT BETWEEN NULL AND NULL => 0.0 (never true)
        let both_null = Expr::Between {
            expr: Box::new(Expr::Identifier("x".into())),
            low: Box::new(Expr::Literal(Value::Null)),
            high: Box::new(Expr::Literal(Value::Null)),
            negated: true,
        };
        assert_eq!(stats.estimate_expr_selectivity(&both_null, &[]), Some(0.0));

        // x NOT BETWEEN NULL AND 75 => x > 75 (~0.25)
        let lo_null = Expr::Between {
            expr: Box::new(Expr::Identifier("x".into())),
            low: Box::new(Expr::Literal(Value::Null)),
            high: Box::new(Expr::Literal(Value::Int64(75))),
            negated: true,
        };
        let sel_lo_null = stats.estimate_expr_selectivity(&lo_null, &[]).unwrap();
        assert!((sel_lo_null - 0.25).abs() < 0.05, "{sel_lo_null}");

        // x NOT BETWEEN 25 AND NULL => x < 25 (~0.25)
        let hi_null = Expr::Between {
            expr: Box::new(Expr::Identifier("x".into())),
            low: Box::new(Expr::Literal(Value::Int64(25))),
            high: Box::new(Expr::Literal(Value::Null)),
            negated: true,
        };
        let sel_hi_null = stats.estimate_expr_selectivity(&hi_null, &[]).unwrap();
        assert!((sel_hi_null - 0.25).abs() < 0.05, "{sel_hi_null}");

        // Values wider than STATS_WIDTH_THRESHOLD are excluded from MCV/histogram storage
        // while still counted in avg_width and n_distinct.
        let big = "a".repeat(2048);
        let wide_vals: Vec<Value> = (0..20)
            .map(|i| Value::Text(format!("{big}_{i}")))
            .chain(std::iter::repeat_n(Value::Text(big.clone()), 20))
            .collect();
        let wide_col = compute_column_stats("blob".into(), &wide_vals, 40);
        assert!(wide_col.avg_width > 2000);
        assert!(wide_col.most_common_vals.is_empty());
        assert!(wide_col.histogram_bounds.is_empty());
        // Purely wide column reports 0.0 correlation rather than random hash-order noise.
        assert_eq!(wide_col.correlation, 0.0);

        // Mixed-width column: interspersed wide blobs do not distort correlation of compact values.
        let mut mixed: Vec<Value> = Vec::new();
        for i in 0..40 {
            if i % 4 == 0 {
                mixed.push(Value::Text(format!("{big}_{i}")));
            } else {
                mixed.push(Value::Text(format!("k_{i:04}")));
            }
        }
        let mixed_col = compute_column_stats("mixed".into(), &mixed, 40);
        assert!(
            (mixed_col.correlation - 1.0).abs() < 1e-5,
            "mixed_col correlation={}",
            mixed_col.correlation
        );

        // Wide logically equal arrays with `-0.0` vs `0.0` hash identically.
        let a_pos = Value::Array(
            (0..200)
                .map(|i| Value::Float64(if i == 0 { 0.0 } else { i as f64 }))
                .collect(),
        );
        let a_neg = Value::Array(
            (0..200)
                .map(|i| Value::Float64(if i == 0 { -0.0 } else { i as f64 }))
                .collect(),
        );
        let arr_col = compute_column_stats("arr".into(), &[a_pos, a_neg], 2);
        assert!(
            (arr_col.effective_n_distinct(2) - 1.0).abs() < 1e-5,
            "expected -0.0 and 0.0 wide arrays to hash equal: {}",
            arr_col.n_distinct
        );
    }
}
