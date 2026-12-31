//! Shared index group-skip walker: jumps from partition prefix to partition prefix in O(log N)
//! and reads only the top `k` matching rows per group (in exact `(ORDER BY, ascending row_key)`
//! order). Used by `window_topn` (`rn = 1` / `rn <= k`) and ready for `DISTINCT ON`.

use super::ordered::{has_odd_keys, is_float, is_sortable_column, operand, tag_with_odd_keys};
use super::topk::MAX_TOPK_CAP;
use super::window_order_limit::table_col;
use super::*;
use crate::partial_index::lists_all;
use crate::planner::{KeyValue, Predicates, build_range_bounds, known_columns};
use crate::types::sort_key_value_len;

/// Minimum estimated rows in the scanned range before attempting a group-skip walk.
pub(super) const MIN_TABLE_ROWS: u64 = 500;
/// Minimum average rows per group (per `k` rows kept) needed for jumping to beat a full scan
/// when no aligned outer `LIMIT` stops the walk early. Tuned from Linux measurements at
/// 2/8/16/32/64 rows per group (1 and 8 clients; 8-client crossover is ~4-6 rows/group).
const MIN_ROWS_PER_GROUP: u64 = 16;
/// Groups sampled at each end (front and back) for the upfront rows-per-group decision.
const SAMPLE_MIN_ROWS: usize = 64;
const SAMPLE_MAX_ROWS: usize = 128;
/// Check skipped-rows-per-group progress every this many groups so mid-table skew aborts fast.
const CHECK_WINDOW: usize = 256;
/// Maximum index entries fetched in one B-tree page call.
const MAX_PAGE: usize = 256;
/// Waste budget for filtered-out rows or unindexed tie groups before falling back to full scan.
const MIN_WASTE_BUDGET: usize = 2_048;
const MAX_WASTE_BUDGET: usize = 4_096;

type Range = (Vec<u8>, Option<Vec<u8>>);

/// Outer `ORDER BY` + `LIMIT` aligned with the group columns, allowing early stop after `row_limit`
/// collected rows (finishing the group that reaches `row_limit`).
pub(super) struct OuterGroupOrder {
    /// Leading outer order columns: `(table_col_idx, asc, nulls_first)`.
    pub(super) cols: Vec<(usize, bool, Option<bool>)>,
    pub(super) row_limit: usize,
}

/// Request for a shared index group-skip walk.
pub(super) struct GroupSkipSpec<'a> {
    pub(super) table: &'a TableSchema,
    pub(super) alias: Option<&'a str>,
    pub(super) qual: &'a str,
    pub(super) partition_cols: &'a [usize],
    pub(super) order_by: &'a [OrderByExpr],
    pub(super) where_clause: Option<&'a Expr>,
    pub(super) per_group: usize,
    pub(super) outer_order: Option<OuterGroupOrder>,
    pub(super) columns: Option<Columns<'a>>,
    pub(super) params: &'a [Value],
    pub(super) tracks_reads: bool,
    pub(super) rough_rows: u64,
}

/// One winning row from a group: `(row_key, decoded_row, 1-based rank within group)`.
pub(super) struct GroupRow {
    pub(super) row_key: Vec<u8>,
    pub(super) row: Vec<Value>,
    pub(super) rn: i64,
}

/// Planned index walk for group-skipping.
struct GroupSkipPlan {
    /// `None` = primary key table entries.
    index: Option<(String, u32)>,
    is_partial: bool,
    key: Vec<usize>,
    index_width: usize,
    eq: Vec<KeyValue>,
    low: BoundExpr,
    high: BoundExpr,
    /// Unfixed partition columns live in `key[eq.len()..part_end]`.
    part_end: usize,
    /// Matched inner `ORDER BY` columns live in `key[part_end..order_end]`.
    order_end: usize,
    /// True if all `order_by` expressions are covered by `key[..order_end]`.
    inner_complete: bool,
    /// True if `key[..order_end]` contains the full primary key (no ties possible).
    inner_unique: bool,
    /// Direction of `key[part_end..order_end]` inside each group.
    inner_desc: bool,
    /// Inside each group, split `NULL`s on `key[part_end]` to match `NULLS FIRST`/`LAST`.
    inner_split_nulls: bool,
    /// Direction of jumping across groups.
    outer_desc: bool,
    /// Split `NULL` groups on `key[eq.len()]` when outer `ORDER BY` requires it.
    outer_split_nulls: bool,
    /// Early-stop row count when outer `ORDER BY` + `LIMIT` aligns with group order.
    stop_at_rows: Option<usize>,
    /// True if this walk reads a subset of what `base` would scan.
    within_base: bool,
    per_group: usize,
}

impl GroupSkipPlan {
    fn has_range(&self) -> bool {
        !matches!(
            (&self.low, &self.high),
            (BoundExpr::Unbounded, BoundExpr::Unbounded)
        )
    }

    fn unfixed_part_len(&self) -> usize {
        self.part_end - self.eq.len()
    }

    fn start_column(&self, schema: &TableSchema, i: usize, key: &mut Vec<u8>) {
        if self.index.is_some() && i == self.index_width {
            key.extend(row_prefix(schema.id));
        }
    }

    /// Byte offset where column `i` starts in an encoded key of this index/table.
    fn column_start(&self, key: &[u8], i: usize) -> SqlResult<usize> {
        const ROW_PREFIX: usize = 5;
        const INDEX_PREFIX: usize = 9;
        let mut at = if self.index.is_some() {
            INDEX_PREFIX
        } else {
            ROW_PREFIX
        };
        for c in 0..=i {
            if self.index.is_some() && c == self.index_width {
                at += ROW_PREFIX;
            }
            if c < i {
                at += (key.get(at..).and_then(sort_key_value_len))
                    .ok_or_else(|| SqlError::internal("corrupt index entry"))?;
            }
        }
        Ok(at)
    }

    /// Key ranges to walk across groups, in `outer_desc` order.
    fn ranges(&self, schema: &TableSchema, env: &RowEnv<'_>) -> Option<Vec<Range>> {
        let mut prefix = match &self.index {
            Some((_, id)) => index_prefix(schema.id, *id),
            None => row_prefix(schema.id),
        };
        let col_dt = |i: usize| &schema.columns[self.key[i]].data_type;
        for (i, e) in self.eq.iter().enumerate() {
            self.start_column(schema, i, &mut prefix);
            let value = match e {
                KeyValue::Null => Value::Null,
                KeyValue::Equal(e) => match operand(e, col_dt(i), env)? {
                    (Value::Null, _) | (_, false) => return Some(Vec::new()),
                    (value, true) => value,
                },
            };
            encode_sort_key(&[value], &mut prefix);
        }
        self.start_column(schema, self.eq.len(), &mut prefix);
        let nulls = [&prefix[..], &[0xFF]].concat();
        let end = next_prefix(&prefix);

        if self.has_range() {
            if self.low.has_empty() || self.high.has_empty() {
                return Some(Vec::new());
            }
            let (mut lo, mut hi) = (prefix.clone(), nulls);
            let (low, high) = (self.low.parts(), self.high.parts());
            let low = low.into_iter().map(|b| (b, true));
            for ((e, inclusive), is_low) in low.chain(high.into_iter().map(|b| (b, false))) {
                let (v, exact) = operand(e, col_dt(self.eq.len()), env)?;
                if v.is_null() {
                    return Some(Vec::new());
                }
                let mut k = prefix.clone();
                encode_sort_key(&[v], &mut k);
                if is_low != (inclusive || !exact) {
                    k = next_prefix(&k)?;
                }
                if is_low {
                    lo = lo.max(k);
                } else {
                    hi = hi.min(k);
                }
            }
            for text_prefix in self.high.prefix_ends() {
                let mut k = prefix.clone();
                crate::types::encode_text_sort_prefix(text_prefix, &mut k);
                k = next_prefix(&k)?;
                hi = hi.min(k);
            }
            return Some(match lo < hi {
                true => vec![(lo, Some(hi))],
                false => Vec::new(),
            });
        }
        if !self.outer_split_nulls {
            return Some(vec![(prefix, end)]);
        }
        let values = (prefix, Some(nulls.clone()));
        let nulls = (nulls, end);
        Some(if self.outer_desc {
            vec![values, nulls]
        } else {
            vec![nulls, values]
        })
    }
}

fn min_opt(a: Option<Vec<u8>>, b: Option<Vec<u8>>) -> Option<Vec<u8>> {
    match (a, b) {
        (Some(x), Some(y)) => Some(x.min(y)),
        (Some(x), None) | (None, Some(x)) => Some(x),
        (None, None) => None,
    }
}

/// Plan the best index (or primary key) for group-skipping `spec`.
fn plan_group_skip(
    planning: &Planning<'_>,
    spec: &GroupSkipSpec<'_>,
    base: &ScanPlan,
) -> SqlResult<Option<GroupSkipPlan>> {
    let schema = spec.table;
    let mut found = Predicates::default();
    if let Some(wc) = spec.where_clause {
        found.add(wc, schema, spec.alias, planning.env)?;
    }

    let base_index_id = match base {
        ScanPlan::IndexScan { index_id, .. } => Some(*index_id),
        ScanPlan::IndexRangeScan { index, .. } => index.as_ref().map(|(_, id, _)| *id),
        ScanPlan::KeyLookup(l) => l.index.as_ref().map(|(_, id)| *id),
        _ => None,
    };
    let is_seq_base = matches!(base, ScanPlan::SeqScan { .. });

    // Resolve all inner ORDER BY expressions to plain table columns.
    let mut inner_obs = Vec::with_capacity(spec.order_by.len());
    for ob in spec.order_by {
        let Some(c) = table_col(&ob.expr, schema, spec.alias) else {
            return Ok(None);
        };
        inner_obs.push((c, ob.asc, ob.nulls_first));
    }

    let indexes = schema
        .indexes
        .iter()
        .filter(|i| lists_all(i, schema, spec.alias, spec.where_clause, planning.env));

    let mut best: Option<GroupSkipPlan> = None;

    for index in std::iter::once(None).chain(indexes.map(Some)) {
        if index.is_none() && !schema.has_pk_row_key() {
            continue;
        }
        let mut key = index.map_or(Vec::new(), |i| i.columns.clone());
        let index_width = key.len();
        if schema.has_pk_row_key() {
            key.extend(&schema.primary_key);
        }
        let col_name = |c: usize| schema.columns[c].name.as_str();
        let eq: Vec<KeyValue> = key
            .iter()
            .map_while(|&c| {
                let ok = |v: &KeyValue| {
                    matches!(v, KeyValue::Null) || !is_float(&schema.columns[c].data_type)
                };
                found.key_value(col_name(c)).filter(ok)
            })
            .collect();
        let (low, high) = key
            .get(eq.len())
            .and_then(|&c| {
                build_range_bounds(col_name(c), &found.range, &found.prefix, &found.not_null)
            })
            .unwrap_or((BoundExpr::Unbounded, BoundExpr::Unbounded));

        // Skip indexes that can repeat rows for the same table entry.
        if let Some(idx) = index {
            let known = known_columns((&low, &high), schema, &key, eq.len());
            if idx.may_repeat_rows(schema, known) {
                continue;
            }
        }

        // Unfixed partition columns must occupy key[eq.len()..part_end] in any permutation.
        let unfixed_part: Vec<usize> = spec
            .partition_cols
            .iter()
            .copied()
            .filter(|c| !key[..eq.len()].contains(c))
            .collect();
        let part_end = eq.len() + unfixed_part.len();
        if key.len() < part_end {
            continue;
        }
        let part_slice = &key[eq.len()..part_end];
        let part_matches = unfixed_part.iter().all(|c| part_slice.contains(c))
            && part_slice.iter().enumerate().all(|(pos, &c)| {
                let col = &schema.columns[c];
                // Partition keys must not split equal values across legacy odd keys.
                !part_slice[..pos].contains(&c)
                    && is_sortable_column(col)
                    && tag_with_odd_keys(&col.data_type).is_none()
            });
        if !part_matches {
            continue;
        }

        // Check whether outer ORDER BY + LIMIT aligns with key[eq.len()..part_end].
        let mut outer_desc = false;
        let mut outer_split_nulls = false;
        let mut stop_at_rows = None;
        let has_range = !matches!((&low, &high), (BoundExpr::Unbounded, BoundExpr::Unbounded));
        if let Some(ogo) = &spec.outer_order {
            if unfixed_part.is_empty() {
                stop_at_rows = Some(ogo.row_limit);
            } else {
                let unfixed_ogo: Vec<_> = ogo
                    .cols
                    .iter()
                    .copied()
                    .filter(|(oc, ..)| !key[..eq.len()].contains(oc))
                    .collect();
                if unfixed_ogo.len() == unfixed_part.len() {
                    let mut dir: Option<bool> = None;
                    let mut split = false;
                    let mut ok = true;
                    for (i, &(oc, asc, nf)) in unfixed_ogo.iter().enumerate() {
                        if part_slice[i] != oc {
                            ok = false;
                            break;
                        }
                        let col = &schema.columns[oc];
                        let has_nulls = col.nullable && !schema.primary_key.contains(&oc);
                        let nulls_fit = !has_nulls || nf.is_none_or(|first| first != asc);
                        if !nulls_fit && (i > 0 || has_range) {
                            ok = false;
                            break;
                        }
                        if dir.is_some_and(|d| d == asc) {
                            ok = false;
                            break;
                        }
                        split |= !nulls_fit;
                        dir = Some(!asc);
                    }
                    if ok {
                        outer_desc = dir == Some(true);
                        outer_split_nulls = split;
                        stop_at_rows = Some(ogo.row_limit);
                    }
                }
            }
        }

        // Match inner ORDER BY against key[part_end..].
        let is_unique = |at: usize| {
            schema.has_pk_row_key() && schema.primary_key.iter().all(|c| key[..at].contains(c))
        };
        let mut at = part_end;
        let mut inner_dir: Option<bool> = None;
        let mut inner_split_nulls = false;
        let mut inner_complete = true;
        // Skip duplicate columns already fixed in key[..at].
        while key.get(at).is_some_and(|c| key[..at].contains(c)) {
            at += 1;
        }
        for &(c, asc, nf) in &inner_obs {
            if is_unique(at) {
                break;
            }
            if key[..at].contains(&c) {
                continue;
            }
            if key.get(at) != Some(&c) {
                inner_complete = false;
                break;
            }
            let col = &schema.columns[c];
            let has_nulls = col.nullable && !schema.primary_key.contains(&c);
            let nulls_fit = !has_nulls || nf.is_none_or(|first| first != asc);
            // Odd keys can only be checked on column 0; reject float/numeric inside groups.
            let is_odd_type = tag_with_odd_keys(&col.data_type).is_some();
            if !is_sortable_column(col)
                || is_odd_type
                || (!nulls_fit && inner_dir.is_some())
                || inner_dir.is_some_and(|d| d == asc)
            {
                inner_complete = false;
                break;
            }
            // If this is a single partition with a range bound on key[part_end], NULLs are excluded.
            if !nulls_fit && unfixed_part.is_empty() && has_range {
                inner_complete = false;
                break;
            }
            inner_split_nulls |= !nulls_fit;
            inner_dir = Some(!asc);
            at += 1;
            while key.get(at).is_some_and(|c| key[..at].contains(c)) {
                at += 1;
            }
        }
        // When inner ORDER BY is empty (e.g. `DISTINCT ON (a) ... ORDER BY a`), only an index
        // whose remaining suffix is exact ascending row_key preserves tie-breaking order.
        if inner_obs.is_empty() && index.is_some() && part_end != index_width {
            continue;
        }
        // Require at least one matched inner ORDER BY column (unless inner ORDER BY is empty/covered).
        if !inner_obs.is_empty() && at == part_end && !inner_complete {
            continue;
        }

        // If `WHERE` is a range on `key[eq.len()]` and `unfixed_part` is empty, it bounds the inner
        // ORDER BY column, which is fine. If `unfixed_part` is non-empty, `low`/`high` bounds the
        // first partition column.
        let inner_unique = is_unique(at);
        let idx_id = index.map(|i| i.id);
        let within_base =
            is_seq_base && index.is_none() || (base_index_id.is_some() && base_index_id == idx_id);
        let cand = GroupSkipPlan {
            index: index.map(|i| (i.name.clone(), i.id)),
            is_partial: index.is_some_and(|i| i.where_clause.is_some()),
            key,
            index_width,
            eq,
            low,
            high,
            part_end,
            order_end: at,
            inner_complete,
            inner_unique,
            inner_desc: inner_dir == Some(true),
            inner_split_nulls,
            outer_desc,
            outer_split_nulls,
            stop_at_rows,
            within_base,
            per_group: spec.per_group,
        };

        let score = |p: &GroupSkipPlan| {
            (
                p.stop_at_rows.is_some(),
                p.inner_complete,
                p.order_end,
                p.within_base,
                p.index.is_none(),
                p.eq.len(),
            )
        };
        if best.as_ref().is_none_or(|b| score(&cand) > score(b)) {
            best = Some(cand);
        }
    }
    Ok(best)
}

/// Decodes and filters rows for the group-skip walker, decoding only filter columns first.
struct RowFilter<'a> {
    session: &'a Session,
    decoder: RowDecoder,
    env: RowEnv<'a>,
    conditions: Vec<Condition<'a>>,
    mask: Option<Vec<bool>>,
    scratch: Vec<Value>,
    ctes: CteMap,
}

impl RowFilter<'_> {
    fn decode_if_match(&mut self, raw: &[u8]) -> SqlResult<Option<Vec<Value>>> {
        if self.conditions.is_empty() {
            return self.decoder.decode(raw).map(Some);
        }
        if let Some(mask) = &self.mask {
            let used = mask.iter().rposition(|&m| m).map_or(0, |i| i + 1);
            self.decoder
                .decode_into_mask(raw, mask, used, &mut self.scratch)?;
        } else {
            self.scratch = self.decoder.decode(raw)?;
        }
        let env = RowEnv {
            values: &self.scratch,
            ..self.env
        };
        if !self.session.all_true(&self.conditions, &env, &self.ctes)? {
            return Ok(None);
        }
        Ok(Some(match self.mask {
            Some(_) => self.decoder.decode(raw)?,
            None => std::mem::take(&mut self.scratch),
        }))
    }
}

struct GroupWalker<'a> {
    session: &'a Session,
    plan: &'a GroupSkipPlan,
    view: &'a dyn KvView,
    row_view: &'a dyn KvView,
    filter: RowFilter<'a>,
    /// Columns of full `order_by` for tie sorting when `!plan.inner_complete`.
    order_cols: Vec<(usize, bool, Option<bool>)>,
    seen: usize,
    matched: usize,
    total_waste: usize,
    first_match_budget: usize,
    waste_budget: usize,
}

enum FetchOutcome {
    Matched(Vec<u8>, Vec<Value>),
    Skipped,
    GiveUp,
}

impl GroupWalker<'_> {
    fn active_waste_budget(&self) -> usize {
        self.first_match_budget
            .saturating_add(self.matched.saturating_mul(8))
            .min(self.waste_budget)
    }

    /// Decode one index/table entry and apply `WHERE`.
    fn fetch_entry(&mut self, key: Vec<u8>, val: &[u8]) -> SqlResult<FetchOutcome> {
        self.session.interrupt.tick()?;
        self.seen += 1;
        let (row_key, maybe_row) = if self.plan.index.is_none() {
            (key, self.filter.decode_if_match(val)?)
        } else {
            let row_key = index_entry_row_key(&key, self.plan.index_width)?.to_vec();
            let Some(raw) = self.row_view.kv_get(&row_key)? else {
                return Ok(FetchOutcome::Skipped);
            };
            (row_key, self.filter.decode_if_match(&raw)?)
        };
        match maybe_row {
            Some(row) => {
                self.matched += 1;
                Ok(FetchOutcome::Matched(row_key, row))
            }
            None => {
                self.total_waste += 1;
                if self.total_waste >= self.active_waste_budget() {
                    Ok(FetchOutcome::GiveUp)
                } else {
                    Ok(FetchOutcome::Skipped)
                }
            }
        }
    }

    /// Walk `[lo, hi)` forward and append up to `need` matching rows into `out`.
    /// Returns `Ok(false)` if `waste_budget` is exceeded.
    fn collect_forward(
        &mut self,
        mut lo: Vec<u8>,
        hi: Option<Vec<u8>>,
        k: usize,
        out: &mut Vec<(Vec<u8>, Vec<Value>)>,
    ) -> SqlResult<bool> {
        let mut page = (k.saturating_sub(out.len())).clamp(1, MAX_PAGE) + 1;
        while out.len() < k {
            if hi.as_ref().is_some_and(|h| &lo >= h) {
                break;
            }
            let left_waste = self.active_waste_budget().saturating_sub(self.total_waste);
            let need = k.saturating_sub(out.len());
            let n = page.min(left_waste.saturating_add(need).max(1));
            let entries = self
                .view
                .kv_range_limit(Some(&lo), hi.as_deref(), Some(n))?;
            let is_full = entries.len() == n;
            let last = entries.last().map(|(ek, _)| ek.clone());
            for (ek, ev) in entries {
                match self.fetch_entry(ek, &ev)? {
                    FetchOutcome::GiveUp => return Ok(false),
                    FetchOutcome::Skipped => {}
                    FetchOutcome::Matched(rk, row) => {
                        out.push((rk, row));
                        if out.len() == k {
                            return Ok(true);
                        }
                    }
                }
            }
            if !is_full {
                break;
            }
            let Some(mut last) = last else {
                break;
            };
            last.push(0);
            lo = last;
            page = (page * 2).min(MAX_PAGE);
        }
        Ok(true)
    }

    /// Walk `[lo, hi)` backward when `inner_unique` (no ties possible).
    fn collect_backward_unique(
        &mut self,
        lo: Vec<u8>,
        mut hi: Option<Vec<u8>>,
        k: usize,
        out: &mut Vec<(Vec<u8>, Vec<Value>)>,
    ) -> SqlResult<bool> {
        let mut page = (k.saturating_sub(out.len())).clamp(1, MAX_PAGE) + 1;
        while out.len() < k {
            if hi.as_ref().is_some_and(|h| &lo >= h) {
                break;
            }
            let left_waste = self.active_waste_budget().saturating_sub(self.total_waste);
            let need = k.saturating_sub(out.len());
            let n = page.min(left_waste.saturating_add(need).max(1));
            let entries = self.view.kv_range_rev_limit(Some(&lo), hi.as_deref(), n)?;
            let is_full = entries.len() == n;
            let last = entries.last().map(|(ek, _)| ek.clone());
            for (ek, ev) in entries {
                match self.fetch_entry(ek, &ev)? {
                    FetchOutcome::GiveUp => return Ok(false),
                    FetchOutcome::Skipped => {}
                    FetchOutcome::Matched(rk, row) => {
                        out.push((rk, row));
                        if out.len() == k {
                            return Ok(true);
                        }
                    }
                }
            }
            if !is_full {
                break;
            }
            let Some(last) = last else {
                break;
            };
            hi = Some(last);
            page = (page * 2).min(MAX_PAGE);
        }
        Ok(true)
    }

    /// Walk `[lo, hi)` backward when `inner_complete && !inner_unique`: handles ties in exact
    /// ascending `row_key` order in 1 seek when distinct, or O(k) forward scan on large tie groups.
    fn collect_backward_ties(
        &mut self,
        lo: Vec<u8>,
        mut hi: Option<Vec<u8>>,
        k: usize,
        out: &mut Vec<(Vec<u8>, Vec<Value>)>,
    ) -> SqlResult<bool> {
        let mut page = (k.saturating_sub(out.len())).clamp(1, MAX_PAGE) + 1;
        while out.len() < k {
            if hi.as_ref().is_some_and(|h| &lo >= h) {
                break;
            }
            let left_waste = self.active_waste_budget().saturating_sub(self.total_waste);
            let need = k.saturating_sub(out.len());
            let n = page.min(left_waste.saturating_add(need).max(1));
            let entries = self.view.kv_range_rev_limit(Some(&lo), hi.as_deref(), n)?;
            if entries.is_empty() {
                break;
            }
            let is_full = entries.len() == n;
            let mut ends = Vec::with_capacity(entries.len());
            for (ek, _) in &entries {
                ends.push(self.plan.column_start(ek, self.plan.order_end)?);
            }
            let mut start = 0usize;
            let mut advanced_hi = None;
            while start < entries.len() && out.len() < k {
                let prefix = &entries[start].0[..ends[start]];
                let mut end = start + 1;
                while end < entries.len() && &entries[end].0[..ends[end]] == prefix {
                    end += 1;
                }
                if end == entries.len() && is_full {
                    // This tie group may continue before entries[end - 1]; scan it forward in
                    // ascending row_key order so even huge tie groups take O(k).
                    let tie = prefix.to_vec();
                    let t_lo = tie.clone().max(lo.clone());
                    let t_hi = min_opt(next_prefix(&tie), hi.clone());
                    if !self.collect_forward(t_lo, t_hi, k, out)? {
                        return Ok(false);
                    }
                    advanced_hi = Some(tie);
                    break;
                }
                // Complete tie group inside `entries`: reverse gives ascending row_key order.
                for idx in (start..end).rev() {
                    let (ek, ev) = (&entries[idx].0, &entries[idx].1);
                    match self.fetch_entry(ek.clone(), ev)? {
                        FetchOutcome::GiveUp => return Ok(false),
                        FetchOutcome::Skipped => {}
                        FetchOutcome::Matched(rk, row) => {
                            out.push((rk, row));
                            if out.len() == k {
                                return Ok(true);
                            }
                        }
                    }
                }
                start = end;
            }
            if out.len() >= k || !is_full {
                break;
            }
            hi = advanced_hi.or_else(|| entries.last().map(|(ek, _)| ek.clone()));
            page = (page * 2).min(MAX_PAGE);
        }
        Ok(true)
    }

    /// Collect all matching rows inside a single tie group `[t_lo, t_hi)` when `!inner_complete`,
    /// then sort by full `order_by` + ascending `row_key` and keep up to `k - out.len()`.
    fn collect_tie_group_unsorted(
        &mut self,
        mut t_lo: Vec<u8>,
        t_hi: Option<Vec<u8>>,
        k: usize,
        out: &mut Vec<(Vec<u8>, Vec<Value>)>,
    ) -> SqlResult<bool> {
        let need = k.saturating_sub(out.len());
        let mut group: Vec<(Vec<u8>, Vec<Value>)> = Vec::new();
        let mut page = need.clamp(1, MAX_PAGE) + 1;
        loop {
            if t_hi.as_ref().is_some_and(|h| &t_lo >= h) {
                break;
            }
            let left_waste = self.active_waste_budget().saturating_sub(self.total_waste);
            let n = page.min(left_waste.saturating_add(need).max(1));
            let entries = self
                .view
                .kv_range_limit(Some(&t_lo), t_hi.as_deref(), Some(n))?;
            let is_full = entries.len() == n;
            let last = entries.last().map(|(ek, _)| ek.clone());
            for (ek, ev) in entries {
                match self.fetch_entry(ek, &ev)? {
                    FetchOutcome::GiveUp => return Ok(false),
                    FetchOutcome::Skipped => {}
                    FetchOutcome::Matched(rk, row) => {
                        group.push((rk, row));
                        if group.len() > need {
                            self.total_waste += 1;
                            if self.total_waste >= self.active_waste_budget() {
                                return Ok(false);
                            }
                        }
                    }
                }
            }
            if !is_full {
                break;
            }
            let Some(mut last) = last else {
                break;
            };
            last.push(0);
            t_lo = last;
            page = (page * 2).min(MAX_PAGE);
        }
        let order_cols = &self.order_cols;
        group.sort_by(|(ka, ra), (kb, rb)| {
            for &(col, asc, nf) in order_cols {
                let ord = compare_order_values(&ra[col], &rb[col], asc, nf);
                if ord.is_ne() {
                    return ord;
                }
            }
            ka.cmp(kb)
        });
        out.extend(group.into_iter().take(need));
        Ok(true)
    }

    /// Walk `[lo, hi)` when `!inner_complete`: step tie-group by tie-group on `key[..order_end]`
    /// and sort each tie group by the full `order_by`.
    fn collect_partial_order(
        &mut self,
        mut lo: Vec<u8>,
        mut hi: Option<Vec<u8>>,
        k: usize,
        out: &mut Vec<(Vec<u8>, Vec<Value>)>,
    ) -> SqlResult<bool> {
        while out.len() < k {
            if hi.as_ref().is_some_and(|h| &lo >= h) {
                break;
            }
            let first = if self.plan.inner_desc {
                self.view.kv_range_rev_limit(Some(&lo), hi.as_deref(), 1)?
            } else {
                self.view
                    .kv_range_limit(Some(&lo), hi.as_deref(), Some(1))?
            };
            let Some((ek, _)) = first.into_iter().next() else {
                break;
            };
            let end = self.plan.column_start(&ek, self.plan.order_end)?;
            let tie = ek[..end].to_vec();
            let t_lo = tie.clone().max(lo.clone());
            let t_hi = min_opt(next_prefix(&tie), hi.clone());
            if !self.collect_tie_group_unsorted(t_lo, t_hi.clone(), k, out)? {
                return Ok(false);
            }
            if self.plan.inner_desc {
                hi = Some(tie);
            } else {
                let Some(next_lo) = next_prefix(&tie) else {
                    break;
                };
                lo = next_lo;
            }
        }
        Ok(true)
    }

    /// Collect the top `k` matching rows for one partition range `[p_lo, p_hi)`.
    fn collect_group(
        &mut self,
        p_prefix: &[u8],
        p_lo: Vec<u8>,
        p_hi: Option<Vec<u8>>,
        out: &mut Vec<GroupRow>,
    ) -> SqlResult<bool> {
        let k = self.plan.per_group;
        let mut sub_ranges = Vec::with_capacity(2);
        if self.plan.inner_split_nulls {
            // `p_prefix` already includes `ROW_PREFIX` when `part_end == index_width`.
            let mut nulls = p_prefix.to_vec();
            nulls.push(0xFF);
            let vals_lo = p_lo.clone();
            let vals_hi = min_opt(Some(nulls.clone()), p_hi.clone());
            let nulls_lo = nulls.max(p_lo);
            let nulls_hi = p_hi;
            if self.plan.inner_desc {
                // DESC NULLS LAST: values backward first, then NULLs.
                sub_ranges.push((vals_lo, vals_hi));
                sub_ranges.push((nulls_lo, nulls_hi));
            } else {
                // ASC NULLS FIRST: NULLs first, then values.
                sub_ranges.push((nulls_lo, nulls_hi));
                sub_ranges.push((vals_lo, vals_hi));
            }
        } else {
            sub_ranges.push((p_lo, p_hi));
        }

        let mut group_rows: Vec<(Vec<u8>, Vec<Value>)> = Vec::with_capacity(k);
        for (slo, shi) in sub_ranges {
            if group_rows.len() >= k {
                break;
            }
            if shi.as_ref().is_some_and(|h| &slo >= h) {
                continue;
            }
            let ok = if !self.plan.inner_complete {
                self.collect_partial_order(slo, shi, k, &mut group_rows)?
            } else if !self.plan.inner_desc {
                self.collect_forward(slo, shi, k, &mut group_rows)?
            } else if self.plan.inner_unique {
                self.collect_backward_unique(slo, shi, k, &mut group_rows)?
            } else {
                self.collect_backward_ties(slo, shi, k, &mut group_rows)?
            };
            if !ok {
                return Ok(false);
            }
        }
        for (idx, (row_key, row)) in group_rows.into_iter().enumerate() {
            out.push(GroupRow {
                row_key,
                row,
                rn: idx as i64 + 1,
            });
        }
        Ok(true)
    }
}

/// Inspect one end of `[lo, hi)` in a single B-tree range call (`sample_n` entries) and return
/// `(avg_rows_per_group, distinct_groups_seen, first_group_prefix)`.
fn sample_side(
    view: &dyn KvView,
    plan: &GroupSkipPlan,
    lo: &[u8],
    hi: Option<&[u8]>,
    sample_n: usize,
    reverse: bool,
) -> SqlResult<Option<(u64, usize, Vec<u8>)>> {
    let entries = if reverse {
        view.kv_range_rev_limit(Some(lo), hi, sample_n)?
    } else {
        view.kv_range_limit(Some(lo), hi, Some(sample_n))?
    };
    if entries.is_empty() {
        return Ok(None);
    }
    let full = entries.len() == sample_n;
    let mut first_prefix: Option<Vec<u8>> = None;
    let mut cur: Option<&[u8]> = None;
    let mut cur_count = 0u64;
    let mut complete_groups = 0usize;
    let mut complete_rows = 0u64;
    let mut total_groups = 0usize;
    for (ek, _) in &entries {
        let off = plan.column_start(ek, plan.part_end)?;
        let p = &ek[..off];
        if cur == Some(p) {
            cur_count += 1;
        } else {
            if cur.is_some() {
                complete_groups += 1;
                complete_rows += cur_count;
            } else {
                first_prefix = Some(p.to_vec());
            }
            cur = Some(p);
            cur_count = 1;
            total_groups += 1;
        }
    }
    if !full || complete_groups == 0 {
        complete_groups += 1;
        complete_rows += cur_count;
    }
    let complete_avg = complete_rows / complete_groups as u64;
    let total_avg = entries.len() as u64 / total_groups as u64;
    Ok(Some((
        complete_avg.max(total_avg),
        total_groups,
        first_prefix.unwrap_or_default(),
    )))
}

/// Sample the front and back of `ranges` and decide up front whether group-skipping beats a full
/// scan, returning `Some(est_rows_per_group)` when worth jumping. Uses two batch range calls when
/// reads are untracked (minimizing B-tree descents), and 1-key probes + `rough_size` under
/// `SERIALIZABLE` so interior keys are not added to read sets.
/// When `refine_rpg` is true (competing against another index), refines single-group samples with
/// a capped `rough_size` so `est_rows_per_group` is not capped at `SAMPLE_MAX_ROWS`.
fn worth_jumping(
    view: &dyn KvView,
    plan: &GroupSkipPlan,
    ranges: &[Range],
    total_rows: u64,
    tracks_reads: bool,
    refine_rpg: bool,
) -> SqlResult<Option<u64>> {
    if total_rows < MIN_TABLE_ROWS {
        return Ok(None);
    }
    if let Some(row_limit) = plan.stop_at_rows {
        let ok = row_limit <= MAX_TOPK_CAP && (row_limit as u64).saturating_mul(4) < total_rows;
        return Ok(ok.then_some(total_rows));
    }
    let min_rpg = MIN_ROWS_PER_GROUP.saturating_mul(plan.per_group as u64);
    if plan.unfixed_part_len() == 0 {
        return Ok((total_rows >= min_rpg).then_some(total_rows));
    }

    if tracks_reads {
        let far = (min_rpg.saturating_mul(2) as usize).max(64);
        let mut sizes: Vec<u64> = Vec::with_capacity(4);
        for (rev, range) in [(false, ranges.first()), (true, ranges.last())] {
            let Some((rlo, rhi)) = range else { continue };
            let mut lo = rlo.clone();
            let mut hi = rhi.clone();
            for _ in 0..2 {
                if hi.as_ref().is_some_and(|h| &lo >= h) {
                    break;
                }
                let found = if rev {
                    view.kv_range_rev_limit(Some(&lo), hi.as_deref(), 1)?
                } else {
                    view.kv_range_limit(Some(&lo), hi.as_deref(), Some(1))?
                };
                let Some((ek, _)) = found.into_iter().next() else {
                    break;
                };
                let p_off = plan.column_start(&ek, plan.part_end)?;
                let p = ek[..p_off].to_vec();
                let p_next = next_prefix(&p);
                let p_lo = p.clone().max(lo.clone());
                let p_hi = min_opt(p_next.clone(), hi.clone());
                sizes.push(rough_size(view, Some(&p_lo), p_hi.as_deref(), far)?);
                if rev {
                    hi = Some(p);
                } else if let Some(nlo) = p_next {
                    lo = nlo;
                } else {
                    break;
                }
            }
        }
        if sizes.is_empty() {
            return Ok(None);
        }
        sizes.sort_unstable();
        let med = sizes[sizes.len() / 2];
        return Ok((med >= min_rpg).then_some(med));
    }

    let sample_n = (min_rpg.saturating_mul(4) as usize).clamp(SAMPLE_MIN_ROWS, SAMPLE_MAX_ROWS);

    let Some((flo, fhi)) = ranges.first() else {
        return Ok(None);
    };
    let Some((blo, bhi)) = ranges.last() else {
        return Ok(None);
    };

    // Sample the starting end first: if it already has fewer than `min_rpg` rows per group,
    // we always fall back regardless of the far end, so skip scanning the far end.
    let (front_rpg, front_groups, front_p0, back_rpg, back_groups, back_p0) = if plan.outer_desc {
        let Some((br, bg, bp)) = sample_side(view, plan, blo, bhi.as_deref(), sample_n, true)?
        else {
            return Ok(None);
        };
        if br < min_rpg {
            return Ok(None);
        }
        let Some((fr, fg, fp)) = sample_side(view, plan, flo, fhi.as_deref(), sample_n, false)?
        else {
            return Ok(None);
        };
        (fr, fg, fp, br, bg, bp)
    } else {
        let Some((fr, fg, fp)) = sample_side(view, plan, flo, fhi.as_deref(), sample_n, false)?
        else {
            return Ok(None);
        };
        if fr < min_rpg {
            return Ok(None);
        }
        let Some((br, bg, bp)) = sample_side(view, plan, blo, bhi.as_deref(), sample_n, true)?
        else {
            return Ok(None);
        };
        (fr, fg, fp, br, bg, bp)
    };

    let refine =
        |rpg: u64, groups: usize, p0: &[u8], rlo: &[u8], rhi: Option<&[u8]>| -> SqlResult<u64> {
            if !refine_rpg || groups > 1 || p0.is_empty() {
                return Ok(rpg);
            }
            let p_lo = p0.max(rlo);
            let p_hi = min_opt(next_prefix(p0), rhi.map(ToOwned::to_owned));
            Ok(rough_size(view, Some(p_lo), p_hi.as_deref(), FEW_PENDING_WRITES)?.max(rpg))
        };

    if front_rpg >= min_rpg && back_rpg >= min_rpg {
        let f = refine(front_rpg, front_groups, &front_p0, flo, fhi.as_deref())?;
        let b = refine(back_rpg, back_groups, &back_p0, blo, bhi.as_deref())?;
        return Ok(Some(f.saturating_add(b) / 2));
    }
    if front_rpg < min_rpg && back_rpg < min_rpg {
        return Ok(None);
    }

    // Skewed table (one end has large groups, the other has tiny groups): only jump if the end
    // we start walking from has large groups beyond its very first group (so 1 giant group +
    // many 1-row groups rejects up front while 90%-large + 10%-small tail still jumps).
    let (start_rpg, start_groups, start_p0, rlo, rhi, rev) = if plan.outer_desc {
        (back_rpg, back_groups, back_p0, blo, bhi, true)
    } else {
        (front_rpg, front_groups, front_p0, flo, fhi, false)
    };
    if start_rpg < min_rpg {
        return Ok(None);
    }
    if start_groups >= 2 {
        return Ok(Some(start_rpg));
    }
    let (next_lo, next_hi) = if rev {
        (rlo.clone(), Some(start_p0))
    } else {
        let Some(nlo) = next_prefix(&start_p0) else {
            return Ok(Some(total_rows));
        };
        (nlo, rhi.clone())
    };
    if next_hi.as_ref().is_some_and(|h| &next_lo >= h) {
        return Ok(Some(total_rows));
    }
    let Some((next_rpg, next_groups, next_p0)) =
        sample_side(view, plan, &next_lo, next_hi.as_deref(), sample_n, rev)?
    else {
        return Ok(Some(total_rows));
    };
    if next_rpg < min_rpg {
        return Ok(None);
    }
    let est = refine(
        next_rpg,
        next_groups,
        &next_p0,
        &next_lo,
        next_hi.as_deref(),
    )?;
    Ok(Some(est))
}

/// Estimated `(matching_rows, lookup_cost)` of a non-SeqScan `base` plan, using a capped
/// `rough_size` (`FEW_PENDING_WRITES`) so it costs at most one B-tree descent.
/// Returns `Ok(None)` if evaluating `base`'s key expression fails (let `base` report the error).
fn base_scan_work(
    planning: &Planning<'_>,
    schema: &TableSchema,
    base: &ScanPlan,
) -> SqlResult<Option<(u64, u64)>> {
    let work = match base {
        ScanPlan::KeyLookup(kl) => return Ok(Some((kl.cost, kl.cost))),
        ScanPlan::AnyOf(any) => return Ok(Some((any.cost, any.cost))),
        ScanPlan::NoRows { .. } => return Ok(Some((0, 0))),
        _ => match crate::key_lookup::work_of(planning, schema, base) {
            Ok(w) => w,
            Err(e) if e.is_needs_offload() => return Err(e),
            Err(_) => {
                planning.interrupt.check()?;
                return Ok(None);
            }
        },
    };
    match work {
        crate::key_lookup::Work::Lookups(cost) => Ok(Some((cost, cost))),
        crate::key_lookup::Work::Range((start, end), rows_per_lookup) => {
            let rows = rough_size(
                planning.view,
                start.as_deref(),
                end.as_deref(),
                FEW_PENDING_WRITES,
            )?;
            Ok(Some((rows, rows / rows_per_lookup + 1)))
        }
    }
}

/// Output of a completed group-skip walk.
pub(super) struct GroupSkipResult {
    pub(super) rows: Vec<GroupRow>,
    pub(super) seen: usize,
    pub(super) _mem: crate::memory::MemoryReservation,
}

/// Result of attempting [`run`]: either the index walk completed, or it fell back and returns
/// the planned `base` scan so callers can consider streaming top-k without re-planning.
pub(super) enum GroupSkipOutcome {
    Hit(GroupSkipResult),
    Fallback(Box<ScanPlan>),
}

/// Try executing a group-skip index walk for `spec`. Returns [`GroupSkipOutcome::Fallback`] when
/// a full scan is better or the walk aborted on waste/skew budget.
pub(super) fn run<'a>(
    session: &Session,
    spec: GroupSkipSpec<'a>,
    view: &'a dyn KvView,
) -> SqlResult<GroupSkipOutcome> {
    session.interrupt.check()?;
    if spec.per_group == 0 {
        return Ok(GroupSkipOutcome::Hit(GroupSkipResult {
            rows: Vec::new(),
            seen: 0,
            _mem: crate::memory::MemoryReservation::new(),
        }));
    }
    let env = RowEnv::empty(spec.params, &session.branch);
    let stats_lookup = session.stats_lookup();
    let planning = Planning {
        view,
        env: &env,
        interrupt: &session.interrupt,
        max_lookup_cost: u64::MAX,
        known_rows: &[],
        stats: Some(&stats_lookup),
    };
    let base = plan_table_scan(
        &planning,
        spec.table,
        spec.alias,
        spec.where_clause,
        &[],
        None,
    )?;
    match run_with_base(session, spec, view, &env, &planning, &base)? {
        Some(res) => Ok(GroupSkipOutcome::Hit(res)),
        None => Ok(GroupSkipOutcome::Fallback(Box::new(base))),
    }
}

fn run_with_base<'a>(
    session: &Session,
    mut spec: GroupSkipSpec<'a>,
    view: &'a dyn KvView,
    env: &RowEnv<'_>,
    planning: &Planning<'_>,
    base: &ScanPlan,
) -> SqlResult<Option<GroupSkipResult>> {
    let Some(plan) = plan_group_skip(planning, &spec, base)? else {
        return Ok(None);
    };
    // If `plan_table_scan` chose a different index/lookup (e.g. `WHERE user_id = $1` or
    // `WHERE status = 'pending'`):
    // - Under SERIALIZABLE (`tracks_reads`), always yield so we never expand read sets beyond
    //   what `base` reads.
    // - Otherwise, compare a capped `rough_size` of `base` against what the walk expects to touch
    //   and yield only when `base` is cheaper (so selective lookups win while non-selective
    //   indexes like 10% `status` still jump).
    let base_work = if !plan.within_base && !matches!(base, ScanPlan::SeqScan { .. }) {
        if spec.tracks_reads {
            return Ok(None);
        }
        let Some((base_rows, base_cost)) = base_scan_work(planning, spec.table, base)? else {
            return Ok(None);
        };
        if base_cost <= crate::key_lookup::FEW_LOOKUPS {
            return Ok(None);
        }
        Some((base_rows, base_cost))
    } else {
        None
    };
    let Some(ranges) = plan.ranges(spec.table, env) else {
        return Ok(None);
    };
    if ranges.is_empty() {
        return Ok(Some(GroupSkipResult {
            rows: Vec::new(),
            seen: 0,
            _mem: crate::memory::MemoryReservation::new(),
        }));
    }
    // Guard against legacy odd keys on equality-prefix columns (or column 0).
    if let Some((lo, _)) = ranges.first() {
        let check_end = plan.eq.len().max(1).min(plan.key.len());
        for i in 0..check_end {
            let col_dt = &spec.table.columns[plan.key[i]].data_type;
            if has_odd_keys(view, &lo[..plan.column_start(lo, i)?], col_dt)? {
                return Ok(None);
            }
        }
    }

    // For primary-key walks, probe and sample using a zero-column view so wide overflow values
    // are never read just to inspect group key prefixes.
    let key_only = plan.index.is_none().then(|| {
        RowColumnsView::new(
            view,
            spec.table,
            Columns::new(spec.table.id, vec![false; spec.table.columns.len()]),
        )
    });
    let probe_view: &dyn KvView = match &key_only {
        Some(v) => v,
        None => view,
    };

    let full_non_partial = plan.eq.is_empty() && !plan.has_range() && !plan.is_partial;
    let total_rows = if full_non_partial && spec.rough_rows > 0 {
        spec.rough_rows
    } else {
        let mut rows = 0u64;
        for (lo, hi) in &ranges {
            rows = rows.saturating_add(rough_size(
                probe_view,
                Some(lo),
                hi.as_deref(),
                FEW_PENDING_WRITES,
            )?);
        }
        rows
    };

    let walk_row_divisor = if plan.index.is_some() {
        1
    } else {
        crate::key_lookup::SCANNED_ROWS_PER_LOOKUP
    };
    // When `plan` narrows the scanned range with its own predicates (`eq`/`range`), `base_rows`
    // still reflects the full table, so estimate selectivity against full table rows.
    let table_rows = if base_work.is_some() && (!plan.eq.is_empty() || plan.has_range()) {
        let rp = row_prefix(spec.table.id);
        let rp_end = next_prefix(&rp);
        rough_size(probe_view, Some(&rp), rp_end.as_deref(), FEW_PENDING_WRITES)?.max(total_rows)
    } else {
        total_rows
    };
    // Pre-check before sampling: if `base` is already cheaper than the minimum walk cost, yield
    // immediately without spending sample descents.
    if let Some((base_rows, base_cost)) = base_work {
        let inv_p = table_rows.div_ceil(base_rows.max(1)).max(1);
        let (min_groups, need_rows) = match plan.stop_at_rows {
            Some(lim) => (
                (lim as u64).div_ceil(plan.per_group as u64).max(1),
                lim as u64,
            ),
            None => (1, plan.per_group as u64),
        };
        let min_entries = need_rows.saturating_mul(inv_p).min(total_rows);
        let min_walk_cost = min_groups.saturating_add(min_entries / walk_row_divisor);
        if base_cost <= min_walk_cost.saturating_mul(2) {
            return Ok(None);
        }
    }

    let Some(est_rpg) = worth_jumping(
        probe_view,
        &plan,
        &ranges,
        total_rows,
        spec.tracks_reads,
        base_work.is_some(),
    )?
    else {
        return Ok(None);
    };

    if let Some((base_rows, base_cost)) = base_work
        && plan.stop_at_rows.is_none()
    {
        let inv_p = table_rows.div_ceil(base_rows.max(1)).max(1);
        let est_groups = if plan.unfixed_part_len() == 0 {
            1
        } else {
            (total_rows / est_rpg.max(1)).max(1)
        };
        let per_group_entries = (plan.per_group as u64)
            .saturating_mul(inv_p)
            .min(est_rpg.max(1));
        let expected_entries = est_groups.saturating_mul(per_group_entries).min(total_rows);
        let expected_walk_cost = est_groups.saturating_add(expected_entries / walk_row_divisor);
        if base_cost <= expected_walk_cost.saturating_mul(2) {
            return Ok(None);
        }
    }

    let names = column_bindings(spec.table, spec.qual);
    let types = column_types(spec.table);
    let mut conjuncts = Vec::new();
    if let Some(wc) = spec.where_clause {
        split_and_conjuncts(wc, &mut conjuncts);
    }
    let conditions = session.compile_conditions(conjuncts, &names, spec.params, None);
    let mut mask = Some(vec![false; names.len()]);
    for (compiled, _) in &conditions {
        mask = mask.zip(compiled.as_ref()).map(|(mut m, c)| {
            c.mark_cols(&mut m);
            m
        });
    }
    let mut order_cols = Vec::with_capacity(spec.order_by.len());
    for ob in spec.order_by {
        let Some(c) = table_col(&ob.expr, spec.table, spec.alias) else {
            return Ok(None);
        };
        order_cols.push((c, ob.asc, ob.nulls_first));
    }

    let columns_view = spec
        .columns
        .take()
        .map(|c| RowColumnsView::new(view, spec.table, c));
    let row_view: &dyn KvView = match &columns_view {
        Some(v) => v,
        None => view,
    };
    let walk_view: &dyn KvView = if plan.index.is_none() { row_view } else { view };

    let (first_match_budget, waste_budget) = if plan.index.is_some() {
        // Secondary-index `WHERE` rejects do random point lookups (`kv_get`), which are much
        // costlier per row than a sequential scan (especially cold). Abort quickly if no rows
        // match at all, and bound total waste by a small fraction of the table.
        let first_cap = (total_rows / 8_192).clamp(32, 64) as usize;
        let base_budget = match plan.stop_at_rows {
            Some(lim) => lim.saturating_mul(8).clamp(64, 1_024),
            None => 1_024,
        };
        let table_cap = (total_rows / 8).clamp(64, 1_024) as usize;
        let total_cap = base_budget.min(table_cap);
        (first_cap.min(total_cap), total_cap)
    } else {
        let base_budget = match plan.stop_at_rows {
            Some(lim) => lim
                .saturating_mul(16)
                .clamp(MIN_WASTE_BUDGET, MAX_WASTE_BUDGET),
            None => MIN_WASTE_BUDGET,
        };
        let table_cap = (total_rows / 8).clamp(64, MAX_WASTE_BUDGET as u64) as usize;
        let cap = base_budget.min(table_cap);
        (cap, cap)
    };

    let mut walker = GroupWalker {
        session,
        plan: &plan,
        view: walk_view,
        row_view,
        filter: RowFilter {
            session,
            decoder: RowDecoder::new(spec.table),
            env: RowEnv {
                col_names: &names,
                types: &types,
                ..*env
            },
            conditions,
            mask,
            scratch: row_not_loaded(spec.table.id, names.len()),
            ctes: CteMap::new(),
        },
        order_cols,
        seen: 0,
        matched: 0,
        total_waste: 0,
        first_match_budget,
        waste_budget,
    };

    let min_rpg = MIN_ROWS_PER_GROUP.saturating_mul(plan.per_group as u64);
    let max_groups = (total_rows / min_rpg.max(1)).saturating_mul(2) + 64;
    let mut out = Vec::new();
    let mut groups_visited = 0usize;

    for (range_lo, range_hi) in ranges {
        if plan.stop_at_rows.is_some_and(|lim| out.len() >= lim) {
            break;
        }
        let mut cur_lo = range_lo;
        let mut cur_hi = range_hi;
        let mut win_start_groups = groups_visited;
        let mut win_start_lo = cur_lo.clone();
        let mut win_start_hi = cur_hi.clone();

        loop {
            session.interrupt.tick()?;
            if plan.stop_at_rows.is_some_and(|lim| out.len() >= lim) {
                break;
            }
            if cur_hi.as_ref().is_some_and(|h| &cur_lo >= h) {
                break;
            }
            if plan.stop_at_rows.is_none()
                && groups_visited.saturating_sub(win_start_groups) >= CHECK_WINDOW
            {
                // Measure the exact window just walked instead of subtracting two full-range
                // rough estimates (whose +-3x variance can cancel to 0 on large tables).
                let skipped = if plan.outer_desc {
                    rough_size(
                        probe_view,
                        cur_hi.as_deref(),
                        win_start_hi.as_deref(),
                        FEW_PENDING_WRITES,
                    )?
                } else {
                    rough_size(
                        probe_view,
                        Some(&win_start_lo),
                        Some(&cur_lo),
                        FEW_PENDING_WRITES,
                    )?
                };
                let target = (CHECK_WINDOW as u64).saturating_mul(min_rpg);
                if groups_visited as u64 > max_groups || skipped.saturating_mul(2) < target {
                    // Do not give up when the walk is nearly done (e.g., many large groups
                    // followed by a small tail of tiny groups).
                    let cur_rem = rough_size(
                        probe_view,
                        Some(&cur_lo),
                        cur_hi.as_deref(),
                        FEW_PENDING_WRITES,
                    )?;
                    if cur_rem >= total_rows / 8 {
                        return Ok(None);
                    }
                }
                win_start_groups = groups_visited;
                win_start_lo = cur_lo.clone();
                win_start_hi = cur_hi.clone();
            }

            if plan.unfixed_part_len() == 0 {
                // Single partition constrained by WHERE equalities.
                let prefix = cur_lo.clone();
                if !walker.collect_group(&prefix, cur_lo, cur_hi, &mut out)? {
                    return Ok(None);
                }
                break;
            }

            let probe = if plan.outer_desc {
                probe_view.kv_range_rev_limit(Some(&cur_lo), cur_hi.as_deref(), 1)?
            } else {
                probe_view.kv_range_limit(Some(&cur_lo), cur_hi.as_deref(), Some(1))?
            };
            let Some((first_key, _)) = probe.into_iter().next() else {
                break;
            };
            let p_off = plan.column_start(&first_key, plan.part_end)?;
            let p = first_key[..p_off].to_vec();
            let p_next = next_prefix(&p);
            let p_lo = p.clone().max(cur_lo.clone());
            let p_hi = min_opt(p_next.clone(), cur_hi.clone());

            if !walker.collect_group(&p, p_lo, p_hi, &mut out)? {
                return Ok(None);
            }
            groups_visited += 1;

            if plan.outer_desc {
                cur_hi = Some(p);
            } else {
                let Some(next_lo) = p_next else {
                    break;
                };
                cur_lo = next_lo;
            }
        }
    }

    Ok(Some(GroupSkipResult {
        rows: out,
        seen: walker.seen,
        _mem: crate::memory::MemoryReservation::new(),
    }))
}
