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
use crate::catalog::{KvView, from_json, table_stats_key, to_json};
use crate::error::SqlResult;
use crate::types::{Value, decode_row_without_schema, encode_row, encode_value};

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

// ---- Column & Table statistics computation ----

/// Compute [`ColumnStats`] from sampled values in physical scan order.
pub fn compute_column_stats(column_name: String, values: &[Value], total_rows: u64) -> ColumnStats {
    let sample_size = values.len() as u64;
    if sample_size == 0 || total_rows == 0 {
        return ColumnStats {
            column_name,
            ..ColumnStats::default()
        };
    }

    let mut null_count = 0u64;
    let mut total_width = 0u64;
    let mut scratch = Vec::new();
    let mut nonnull: Vec<(&Value, usize, u64)> = Vec::with_capacity(values.len());

    for val in values {
        if val.is_null() {
            null_count += 1;
        } else {
            let width = value_serialized_width(val, &mut scratch);
            total_width = total_width.saturating_add(width);
            let phys_idx = nonnull.len();
            nonnull.push((val, phys_idx, width));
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

    // Sort non-null values stably by SQL order (`Value::cmp`), preserving physical order on ties.
    nonnull.sort_by(|a, b| a.0.cmp(b.0));

    // Group identical values and track sorted rank spans for Spearman correlation.
    let mut groups: Vec<(&Value, u64, usize, usize, u64)> = Vec::new();
    let mut i = 0;
    while i < nonnull.len() {
        let (val, _, width) = nonnull[i];
        let start = i;
        i += 1;
        while i < nonnull.len() && nonnull[i].0.cmp(val) == Ordering::Equal {
            i += 1;
        }
        groups.push((val, (i - start) as u64, start, i, width));
    }

    let d = groups.len() as f64;
    let f1 = groups.iter().filter(|g| g.1 == 1).count() as f64;

    // Spearman rank correlation between physical position and average sorted rank.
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

    // Top-32 MCVs: require count >= 2 and width <= STATS_WIDTH_THRESHOLD; when there are more than
    // MAX_MCV_COUNT distinct values, require frequency >= 1.25x average count so uniform
    // high-cardinality columns go to the histogram instead of stuffing arbitrary entries into MCVs.
    let mut by_freq: Vec<(usize, u64)> = groups
        .iter()
        .enumerate()
        .filter(|(_, g)| g.1 >= 2 && g.4 <= STATS_WIDTH_THRESHOLD)
        .map(|(idx, g)| (idx, g.1))
        .collect();
    by_freq.sort_by(|a, b| b.1.cmp(&a.1).then_with(|| groups[a.0].0.cmp(groups[b.0].0)));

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
        most_common_vals.push(groups[g_idx].0.clone());
        most_common_freqs.push((count as f64 / sample_f) as f32);
    }

    // Build up to 64 equi-depth histogram bounds over non-null, non-MCV, compact values (already sorted!).
    let mut remaining: Vec<&Value> = Vec::new();
    let mut rem_distinct = 0usize;
    for (g_idx, (val, count, _, _, width)) in groups.iter().enumerate() {
        if !mcv_group_flags[g_idx] && *width <= STATS_WIDTH_THRESHOLD {
            rem_distinct += 1;
            remaining.extend(std::iter::repeat_n(*val, *count as usize));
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

/// Compute Spearman rank correlation between physical scan order and sorted logical rank
/// (using average ranks for ties; returns `1.0` when there is only 1 distinct value).
fn compute_correlation(
    nonnull: &[(&Value, usize, u64)],
    groups: &[(&Value, u64, usize, usize, u64)],
) -> f32 {
    let n = nonnull.len();
    if n <= 1 || groups.len() <= 1 {
        return 1.0;
    }
    let nf = n as f64;
    let mean = (nf - 1.0) / 2.0;
    let mut cov = 0.0f64;
    let mut var_x = 0.0f64;
    let mut var_y = 0.0f64;

    for &(_, _, start, end, _) in groups {
        let avg_rank = ((start + end - 1) as f64) / 2.0;
        let dy = avg_rank - mean;
        for &(_, phys_idx, _) in &nonnull[start..end] {
            let dx = phys_idx as f64 - mean;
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
        if mcv.cmp(value) == Ordering::Equal {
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
    }
}
