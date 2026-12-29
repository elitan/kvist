//! Choosing between a scan of the table and all single ranges of keys that `=`, `<`, `>` and `BETWEEN`
//! leave of the primary key and of each index.

use kvist_store::next_prefix;

use crate::ast::{BinaryOp, Expr, IndexMethod, OrderByExpr};
use crate::catalog::{IndexSchema, TableSchema, row_prefix};
use crate::error::SqlResult;
use crate::executor::{MAX_TOPK_CAP, OrderedScan, only_needs_row, plan_ordered_scan};
use crate::key_lookup::{
    FEW_LOOKUPS, FEW_PENDING_WRITES, Work, has_one_key, has_one_key_per_value, lookup_keys, work_of,
};
use crate::planner::{
    BoundExpr, KeyValue, Planning, Predicates, ScanPlan, build_range_bounds, expression_lookups,
    expression_prefix_ranges, has_sorted_column_keys,
};
use crate::stats::{SEQSCAN_SELECTIVITY_CUTOFF, STATS_SEQSCAN_MIN_ROWS, TableStats};

/// So many rows of an index range are kept in memory, instead of a scan that is sent while it runs.
const MAX_ROWS_INSTEAD_OF_SCAN: u64 = 1 << 16;

/// The range of a key whose first columns have one value each, and whose next one has bounds.
/// `None` if there are no such bounds.
fn key_range(
    planning: &Planning<'_>,
    schema: &TableSchema,
    (index, columns): (Option<&IndexSchema>, &[usize]),
    found: &Predicates<'_>,
) -> Option<ScanPlan> {
    let mut eq = Vec::new();
    for &c in columns {
        let column = &schema.columns[c];
        let value = found.key_value(&column.name).filter(|value| match value {
            // Zero and NaN have several keys.
            KeyValue::Equal(value) => {
                has_one_key_per_value(&column.data_type)
                    && has_one_key(value, &column.data_type, planning.env)
            }
            KeyValue::Null => true,
        });
        let Some(value) = value else {
            break;
        };
        eq.push((column.name.clone(), value));
    }
    let next = *columns.get(eq.len())?;
    let column = &schema.columns[next];
    let (ranges, prefixes) = match has_sorted_column_keys(column) {
        true => (&found.range[..], &found.prefix[..]),
        false => (&[][..], &[][..]),
    };
    let (low, high) = build_range_bounds(&column.name, ranges, prefixes, &found.not_null)?;
    Some(ScanPlan::IndexRangeScan {
        table: schema.name.clone(),
        index: index.map(|i| (i.name.clone(), i.id, next)),
        eq,
        low,
        high,
        in_table_order: false,
        limit_pushdown: None,
    })
}

/// All of a partial index, if there is no value to look up in it.
fn whole_index(
    schema: &TableSchema,
    index: &IndexSchema,
    equal: &[(&str, &Expr)],
) -> Option<ScanPlan> {
    let first = *index.columns.first()?;
    let name = &schema.columns[first].name;
    if index.where_clause.is_none() || equal.iter().any(|(n, _)| n.eq_ignore_ascii_case(name)) {
        return None;
    }
    Some(ScanPlan::IndexRangeScan {
        table: schema.name.clone(),
        index: Some((index.name.clone(), index.id, first)),
        eq: Vec::new(),
        low: BoundExpr::Unbounded,
        high: BoundExpr::Unbounded,
        in_table_order: false,
        limit_pushdown: None,
    })
}

/// See [`whole_index`].
fn is_whole_index(plan: &ScanPlan) -> bool {
    use BoundExpr::Unbounded;
    let ScanPlan::IndexRangeScan {
        index,
        eq,
        low,
        high,
        ..
    } = plan
    else {
        return false;
    };
    index.is_some() && eq.is_empty() && matches!((low, high), (Unbounded, Unbounded))
}

/// The part of the table that the conditions on its primary key leave, whatever index there is for
/// the other conditions.
pub(crate) fn plan_primary_key_range(
    planning: &Planning<'_>,
    schema: &TableSchema,
    alias: Option<&str>,
    filter: &Expr,
) -> SqlResult<Option<ScanPlan>> {
    if !schema.has_pk_row_key() {
        return Ok(None);
    }
    let found = Predicates::of(filter, schema, alias, planning.env)?;
    Ok(key_range(
        planning,
        schema,
        (None, &schema.primary_key),
        &found,
    ))
}

struct Candidate {
    plan: ScanPlan,
    work: Work,
    /// How many entries its range has without uncommitted ones.
    stored: u64,
    /// Set if this would keep all rows in memory, instead of a plan that can send them while it
    /// reads. The other plan has to cost so many times as much.
    replaces_scan: Option<u64>,
}

impl Candidate {
    fn new(planning: &Planning<'_>, schema: &TableSchema, plan: ScanPlan) -> SqlResult<Self> {
        let work = work_of(planning, schema, &plan)?;
        let stored = match &work {
            Work::Lookups(_) => 0,
            Work::Range((start, end), _) => {
                (planning.view).kv_rough_size(start.as_deref(), end.as_deref())?
            }
        };
        Ok(Self {
            plan,
            work,
            stored,
            replaces_scan: None,
        })
    }

    /// The cost, and whether that is known. Otherwise it is at least this: there are `far`
    /// uncommitted entries, or more.
    fn cost(&self, planning: &Planning<'_>, far: usize) -> (u64, bool) {
        match &self.work {
            Work::Lookups(cost) => (*cost, true),
            Work::Range((start, end), entries_per_lookup) => {
                let view = planning.view;
                let pending = view.kv_pending_writes(start.as_deref(), end.as_deref(), far);
                let entries = self.stored.saturating_add(pending.min(far) as u64);
                let cost = (entries / entries_per_lookup).saturating_add(1);
                match self.replaces_scan {
                    Some(_) if entries > MAX_ROWS_INSTEAD_OF_SCAN => (u64::MAX, true),
                    Some(lead) => (cost.saturating_mul(lead), pending < far),
                    None => (cost, pending < far),
                }
            }
        }
    }
}

/// Are all rows of `range` surely among those that `plan` reads?
fn reads_no_others(schema: &TableSchema, range: &ScanPlan, plan: &ScanPlan) -> bool {
    if matches!(plan, ScanPlan::SeqScan { .. }) {
        return true;
    }
    let ScanPlan::IndexRangeScan { index, eq, .. } = range else {
        return false;
    };
    let column_after = |index: &Option<(String, u32, usize)>, eq: &[_]| match index {
        Some((_, _, column)) => *column,
        None => schema.primary_key[eq.len()],
    };
    let has_value = |c: usize| {
        let mut equal = eq.iter().filter(|(_, v)| matches!(v, KeyValue::Equal(_)));
        equal.any(|(name, _)| schema.col_index(name) == Some(c))
    };
    // Only a partial index knows which rows it leaves out.
    let id = index.as_ref().map(|(_, id, _)| *id);
    let own = match plan {
        ScanPlan::IndexScan { index_id, .. } => Some(*index_id),
        ScanPlan::IndexRangeScan { index, .. } => index.as_ref().map(|(_, id, _)| *id),
        _ => None,
    };
    let is_expr_id = |id: Option<u32>| {
        id.is_some_and(|id| {
            schema
                .indexes
                .iter()
                .any(|i| i.id == id && i.is_expression_index())
        })
    };
    if is_expr_id(id) || is_expr_id(own) {
        return own == id;
    }
    let is_partial = |i: &IndexSchema| Some(i.id) == own && i.where_clause.is_some();
    if own != id && schema.indexes.iter().any(is_partial) {
        return false;
    }
    match plan {
        ScanPlan::IndexScan { index_id, .. } => {
            let index = schema.indexes.iter().find(|i| i.id == *index_id);
            let column = index.and_then(|i| i.columns.first());
            column.is_some_and(|&c| has_value(c))
        }
        ScanPlan::IndexRangeScan {
            index: own, eq: e, ..
        } => {
            let bounded = column_after(own, e);
            has_value(bounded) || column_after(index, eq) == bounded
        }
        _ => false,
    }
}

/// Estimate selectivity of a non-partial secondary B-Tree `IndexScan` or `IndexRangeScan`
/// using cached `TableStats`. Returns `None` for primary-key scans, partial indexes, or
/// expression indexes without column stats.
fn secondary_plan_selectivity(
    stats: &TableStats,
    schema: &TableSchema,
    plan: &ScanPlan,
    env: &crate::eval::RowEnv<'_>,
) -> Option<f64> {
    match plan {
        ScanPlan::IndexScan {
            index_id,
            key_expr,
            next_keys,
            ..
        } => {
            let idx = schema.indexes.iter().find(|i| i.id == *index_id)?;
            if idx.where_clause.is_some() || idx.is_expression_index() || idx.columns.is_empty() {
                return None;
            }
            let first_name = &schema.columns[idx.columns[0]].name;
            let kv = KeyValue::Equal(key_expr.clone());
            let mut sel = stats.estimate_key_value_selectivity(schema, first_name, &kv, env)?;
            for (pos, val) in next_keys.iter().enumerate() {
                let &cidx = idx.columns.get(pos + 1)?;
                let cname = &schema.columns[cidx].name;
                sel *= stats.estimate_eq_selectivity(cname, val)?;
            }
            Some(sel)
        }
        ScanPlan::IndexRangeScan {
            index: Some((_, idx_id, col_idx)),
            eq,
            low,
            high,
            ..
        } => {
            let idx = schema.indexes.iter().find(|i| i.id == *idx_id)?;
            if idx.where_clause.is_some() || idx.is_expression_index() {
                return None;
            }
            let mut sel = 1.0f64;
            for (cname, kv) in eq {
                sel *= stats.estimate_key_value_selectivity(schema, cname, kv, env)?;
            }
            sel *= stats.estimate_bound_selectivity(schema, *col_idx, low, high, env)?;
            Some(sel)
        }
        _ => None,
    }
}

/// True if `plan` is a non-partial secondary B-Tree `IndexRangeScan` whose cached `TableStats`
/// selectivity exceeds [`SEQSCAN_SELECTIVITY_CUTOFF`].
fn range_exceeds_seqscan_cutoff(
    stats: &TableStats,
    schema: &TableSchema,
    plan: &ScanPlan,
    env: &crate::eval::RowEnv<'_>,
) -> bool {
    matches!(plan, ScanPlan::IndexRangeScan { index: Some(_), .. })
        && secondary_plan_selectivity(stats, schema, plan, env)
            .is_some_and(|sel| sel > SEQSCAN_SELECTIVITY_CUTOFF)
}

/// Tables with at most this many rows are faster to `SeqScan` than to probe via a secondary
/// prefix `IndexRangeScan` (which still does PK lookups and re-checks the `LIKE` filter).
const SMALL_PREFIX_SCAN_ROWS: u64 = 128;

fn is_secondary_prefix_only(plan: &ScanPlan) -> bool {
    matches!(
        plan,
        ScanPlan::IndexRangeScan {
            index: Some(_),
            eq,
            high: BoundExpr::PrefixEnd(_),
            ..
        } if eq.is_empty()
    )
}

fn table_is_small_for_prefix(planning: &Planning<'_>, schema: &TableSchema) -> SqlResult<bool> {
    if planning.view.kv_pending_writes(None, None, 1) == 0
        && let Some(stats) = planning.table_stats(schema.id)?
    {
        return Ok(stats.row_count <= SMALL_PREFIX_SCAN_ROWS);
    }
    let start = row_prefix(schema.id);
    let end = next_prefix(&start);
    let stored = planning.view.kv_rough_size(Some(&start), end.as_deref())?;
    if stored > SMALL_PREFIX_SCAN_ROWS {
        return Ok(false);
    }
    let pending = planning.view.kv_pending_writes(
        Some(&start),
        end.as_deref(),
        SMALL_PREFIX_SCAN_ROWS as usize + 1,
    );
    Ok(stored.saturating_add(pending as u64) <= SMALL_PREFIX_SCAN_ROWS)
}

/// The cheapest way to read all rows that `filter` allows, if `plan` is not that. `plan` stays if it
/// is for something that this knows nothing about.
///
/// With a `limit`, a walk through what `plan` reads can end early, so it only gives way to a plan
/// that is likely to be faster than that. `walk` is that walk.
#[allow(clippy::too_many_arguments)]
pub(crate) fn cheapest_scan(
    planning: &Planning<'_>,
    schema: &TableSchema,
    alias: Option<&str>,
    filter: &Expr,
    found: &Predicates<'_>,
    order_by: &[OrderByExpr],
    limit: Option<usize>,
    mut plan: ScanPlan,
    walk: Option<&OrderedScan>,
) -> SqlResult<ScanPlan> {
    let own_index = match &plan {
        ScanPlan::SeqScan { .. } => None,
        ScanPlan::IndexRangeScan { index, .. } => Some(index.as_ref().map(|(_, id, _)| *id)),
        ScanPlan::IndexScan { index_id, .. } => {
            let index = schema.indexes.iter().find(|i| i.id == *index_id);
            if index.is_some_and(IndexSchema::finds_one_row) {
                // At most one row.
                return Ok(plan);
            }
            Some(Some(*index_id))
        }
        ScanPlan::GinJsonbScan { index_id, est, .. }
        | ScanPlan::GinTextScan { index_id, est, .. } => {
            if est.is_some_and(|e| e.cost <= FEW_LOOKUPS)
                && !matches!(
                    filter,
                    Expr::Binary {
                        op: BinaryOp::And,
                        ..
                    }
                )
            {
                return Ok(plan);
            }
            Some(Some(*index_id))
        }
        _ => return Ok(plan),
    };
    // Others may change rows that a scan reads and an index leaves out. Then this has to run again.
    let tracks_reads = planning.view.tracks_reads();
    if tracks_reads && limit.is_some() {
        return Ok(plan);
    }

    let (equal, ranges) = (&found.eq, &found.range);
    let is_key = |name: &str| {
        let first = schema.primary_key.first();
        first.is_some_and(|&c| name.eq_ignore_ascii_case(&schema.columns[c].name))
    };
    let is_partial = |i: &IndexSchema| i.where_clause.is_some();
    let has_partial = schema.indexes.iter().any(is_partial);
    let has_expr_index = schema
        .indexes
        .iter()
        .any(|i| i.method == IndexMethod::BTree && i.is_expression_index());
    let has_null_tests = !found.null.is_empty() || !found.not_null.is_empty();
    if own_index == Some(None)
        && !has_partial
        && !has_expr_index
        && equal.is_empty()
        && !has_null_tests
        && ranges.iter().all(|(name, ..)| is_key(name))
        && found.prefix.iter().all(|(name, _)| is_key(name))
    {
        // No index finds fewer rows.
        return Ok(plan);
    }
    let has_value = |c: &usize| {
        let column = &schema.columns[*c];
        (equal.iter()).any(|(name, value)| {
            name.eq_ignore_ascii_case(&column.name)
                && has_one_key_per_value(&column.data_type)
                && has_one_key(value, &column.data_type, planning.env)
        })
    };
    if lookup_keys(schema, alias, Some(filter), planning.env)
        .any(|(index, columns)| index.is_none_or(|i| i.unique) && columns.iter().all(has_value))
    {
        // `find_key_lookup` finds at most one row.
        return Ok(plan);
    }
    let mut others = Vec::new();
    if !ranges.is_empty() || !found.prefix.is_empty() || !found.not_null.is_empty() || has_partial {
        for (index, columns) in lookup_keys(schema, alias, Some(filter), planning.env) {
            let range = key_range(planning, schema, (index, columns), found);
            others.extend(range.or_else(|| whole_index(schema, index?, equal)));
        }
    }
    if has_partial {
        let lookups = expression_lookups(schema, alias, filter, planning.env);
        let partial = lookups.filter(|(index, _)| index.where_clause.is_some());
        others.extend(partial.map(|(_, plan)| plan));
    }
    if has_expr_index {
        for (_, expr_plan) in expression_prefix_ranges(schema, alias, filter, planning.env)? {
            others.push(expr_plan);
        }
    }
    let equal_columns = |plan: &ScanPlan| match plan {
        ScanPlan::IndexScan { next_keys, .. } => 1 + next_keys.len(),
        ScanPlan::IndexRangeScan { eq, .. } => eq.len(),
        _ => 0,
    };
    if matches!(plan, ScanPlan::IndexRangeScan { .. }) {
        // It is one of them. Other indexes that start with the same column find as many rows, but
        // for partial ones.
        let column = |plan: &ScanPlan| match plan {
            ScanPlan::IndexRangeScan { index, .. } => match index {
                Some((_, id, column)) => {
                    let is_expr = schema
                        .indexes
                        .iter()
                        .any(|i| i.id == *id && i.is_expression_index());
                    (!is_expr).then_some(*column)
                }
                None => schema.primary_key.first().copied(),
            },
            _ => None,
        };
        let index_id = |p: &ScanPlan| match p {
            ScanPlan::IndexRangeScan {
                index: Some((_, id, _)),
                ..
            } => Some(*id),
            _ => None,
        };
        let plan_id = index_id(&plan);
        let plan_col = column(&plan);
        let plan_eq = equal_columns(&plan);
        others.retain(|p| {
            let pid = index_id(p);
            if pid.is_some() && pid == plan_id && equal_columns(p) <= plan_eq {
                return false;
            }
            let is_primary_key = matches!(p, ScanPlan::IndexRangeScan { index: None, .. });
            let is_smaller = matches!(p, ScanPlan::IndexRangeScan { index: Some((_, id, _)), .. }
                if own_index != Some(Some(*id)) && schema.indexes.iter().any(|i| i.id == *id && is_partial(i)));
            equal_columns(p) > 0
                || is_smaller
                || plan_col.is_none()
                || column(p) != plan_col
                || is_primary_key && own_index != Some(None)
        });
    }
    let is_scan = own_index.is_none();
    // `plan` reads the table itself, in its order. A scan reads at least as much.
    let reads_table = is_scan || own_index == Some(None);
    if reads_table && others.is_empty() {
        return Ok(plan);
    }
    others.sort_by_key(|p| std::cmp::Reverse(equal_columns(p)));
    // Subqueries and functions of the user may fail for the rows that only another plan reads, or
    // take long.
    let may_read_others = only_needs_row(filter);
    if !may_read_others {
        others.retain(|p| reads_no_others(schema, p, &plan));
    }

    let is_only_equality = matches!(
        filter,
        Expr::Binary {
            op: BinaryOp::Eq,
            ..
        }
    );
    if others.is_empty() && walk.is_some() && is_only_equality {
        // The walk finds a common value soon, and it compares itself with `plan`.
        return Ok(plan);
    }
    let ends_early = walk.filter(|walk| walk.is_within_base());
    let walk = limit.filter(|_| ends_early.is_some());
    // Without a limit, rows in the right order can be sent while they are read.
    let is_in_order = |plan: &ScanPlan| -> SqlResult<bool> {
        let all = Some(usize::MAX);
        Ok(!order_by.is_empty()
            && limit.is_none()
            && plan_ordered_scan(
                Some(planning),
                schema,
                alias,
                Some(filter),
                order_by,
                all,
                plan,
            )?
            .is_some_and(|walk| walk.is_within_base() && walk.is_in_order()))
    };
    let keeps_order = !reads_table && is_in_order(&plan)?;
    // When `TableStats` is cached for a non-LIMIT, non-tracked query, prune non-partial secondary
    // range scans whose selectivity exceeds `SEQSCAN_SELECTIVITY_CUTOFF` so `kv_rough_size` jitter
    // cannot override a stats-driven `SeqScan` (and skip needless B+Tree probes).
    if is_scan
        && limit.is_none()
        && !tracks_reads
        && !others.is_empty()
        && let Some(stats) = planning.table_stats(schema.id)?
        && stats.row_count >= STATS_SEQSCAN_MIN_ROWS
    {
        others.retain(|p| !range_exceeds_seqscan_cutoff(&stats, schema, p, planning.env));
    }
    // Of the rows that an index has for a value, it is enough to look at a part that has all that
    // match. `wider` has all of them.
    let mut wider = None;
    if matches!(plan, ScanPlan::IndexScan { .. }) {
        let mut narrower = None;
        for (idx_pos, p) in others.iter().enumerate() {
            let is_as_good = match ends_early {
                Some(walk) => walk.uses_index_of(p),
                None => !keeps_order || is_in_order(p)?,
            };
            if is_as_good && reads_no_others(schema, p, &plan) {
                narrower = Some(idx_pos);
                break;
            }
        }
        if let Some(narrower) = narrower {
            wider = Some(std::mem::replace(&mut plan, others.remove(narrower)));
        }
    }
    // Only bypass the live `kv_rough_size` SeqScan comparison when uncommitted pending writes
    // exist in the index range (e.g. after bulk `UPDATE`/`DELETE` + `ANALYZE` inside an open
    // transaction, where `kv_rough_size + kv_pending_writes` double-counts deleted entries).
    // For committed state (`pending == 0`), `kv_pending_writes(None, None, 1)` returns `0` in one
    // instruction so autocommit and read-only-tx queries pay zero `table_stats` / `work_of` cost,
    // and stale committed stats still automatically switch to `SeqScan` via live `kv_rough_size`!
    let plan_verified_selective = !reads_table
        && limit.is_none()
        && !tracks_reads
        && planning.view.kv_pending_writes(None, None, 1) > 0
        && planning
            .table_stats(schema.id)?
            .filter(|s| s.row_count >= STATS_SEQSCAN_MIN_ROWS)
            .and_then(|stats| secondary_plan_selectivity(&stats, schema, &plan, planning.env))
            .is_some_and(|sel| sel <= SEQSCAN_SELECTIVITY_CUTOFF)
        && match work_of(planning, schema, &plan) {
            Ok(Work::Range((start, end), _)) => {
                planning
                    .view
                    .kv_pending_writes(start.as_deref(), end.as_deref(), 1)
                    > 0
            }
            Ok(Work::Lookups(_)) => false,
            Err(e) if e.is_needs_offload() => return Err(e),
            Err(_) => false,
        };
    if !tracks_reads && walk.is_none() && order_by.is_empty() && may_read_others && !keeps_order {
        if is_secondary_prefix_only(&plan) && table_is_small_for_prefix(planning, schema)? {
            return Ok(ScanPlan::SeqScan {
                table: schema.name.clone(),
                limit_pushdown: None,
            });
        }
        if reads_table
            && others.iter().any(is_secondary_prefix_only)
            && table_is_small_for_prefix(planning, schema)?
        {
            others.retain(|p| !is_secondary_prefix_only(p));
        }
    }
    // A single exact GIN predicate with `LIMIT` and no `ORDER BY` streams postings and stops at
    // `LIMIT` even if all matches lie at the end of the table, so don't replace it with `SeqScan`.
    let gin_streams_to_limit = matches!(
        &plan,
        ScanPlan::GinJsonbScan {
            est: Some(est),
            ..
        } | ScanPlan::GinTextScan {
            est: Some(est),
            ..
        } if est.exact_postings
    ) && order_by.is_empty()
        && limit.is_some()
        && !matches!(
            filter,
            Expr::Binary {
                op: BinaryOp::And,
                ..
            }
        );
    if !reads_table
        && !tracks_reads
        && walk.is_none()
        && may_read_others
        && !keeps_order
        && !plan_verified_selective
        && !gin_streams_to_limit
    {
        others.push(ScanPlan::SeqScan {
            table: schema.name.clone(),
            limit_pushdown: None,
        });
    }
    if others.is_empty() && (wider.is_none() || walk.is_some()) {
        // The walk uses all conditions, whatever it starts from.
        return Ok(wider.unwrap_or(plan));
    }

    // The estimates can be wrong, and the rows can be anywhere in the table. A scan that only keeps
    // the first rows does not even decode the others.
    let keeps_few = !order_by.is_empty()
        && limit.is_some_and(|limit| limit <= MAX_TOPK_CAP)
        && walk.is_none()
        && may_read_others;
    let lead = if keeps_few { 4 } else { 2 };

    // If a key cannot be computed, `plan` reports why.
    let own = match Candidate::new(planning, schema, plan.clone()) {
        Ok(c) => c,
        Err(e) if e.is_needs_offload() => return Err(e),
        Err(_) => {
            planning.interrupt.check()?;
            return Ok(wider.unwrap_or(plan));
        }
    };

    // Those with values for more columns go first. The first one with little to read will do.
    let few = |c: &Candidate| {
        let (cost, is_known) = c.cost(planning, FEW_PENDING_WRITES);
        is_known && cost <= FEW_LOOKUPS
    };
    let (narrow, wide): (Vec<_>, Vec<_>) =
        (others.into_iter()).partition(|p| wider.is_none() && equal_columns(p) > 0);
    let mut candidates = Vec::new();
    let (mut own, mut own_at) = (Some(own), 0);
    for other in narrow
        .into_iter()
        .map(Some)
        .chain([None])
        .chain(wide.into_iter().map(Some))
    {
        let candidate = match other {
            None => {
                own_at = candidates.len();
                own.take()
            }
            // Only `plan` has to work.
            Some(mut other) => {
                let mut replaces = reads_table && matches!(other, ScanPlan::IndexScan { .. });
                // Any of its rows will do, unless other conditions leave them out.
                let stops_early = is_whole_index(&other) && order_by.is_empty() && limit.is_some();
                if let ScanPlan::IndexRangeScan {
                    index: Some(_),
                    in_table_order,
                    ..
                } = &mut other
                {
                    replaces = reads_table && !stops_early;
                    *in_table_order = reads_table;
                }
                // All that this finds has to be sorted in memory.
                replaces |= keeps_order && !is_in_order(&other)?;
                let other = match Candidate::new(planning, schema, other) {
                    Ok(c) => Some(c),
                    Err(e) if e.is_needs_offload() => return Err(e),
                    Err(_) => None,
                };
                other.map(|c| Candidate {
                    replaces_scan: replaces.then_some(lead),
                    ..c
                })
            }
        };
        let Some(candidate) = candidate else {
            planning.interrupt.check()?;
            continue;
        };
        if few(&candidate) {
            return Ok(candidate.plan);
        }
        candidates.push(candidate);
    }

    let mut far = FEW_PENDING_WRITES;
    loop {
        planning.interrupt.check()?;
        let costs: Vec<_> = candidates.iter().map(|c| c.cost(planning, far)).collect();
        let best = (0..costs.len()).min_by_key(|&i| costs[i].0).unwrap_or(0);
        let (cost, is_known) = costs[best];
        // The others cost at least what is known of them.
        if !is_known && far < usize::MAX {
            far = far.saturating_mul(16);
            continue;
        }
        let best = candidates.swap_remove(best).plan;
        // If the rows of `best` are spread evenly, the walk finds enough after this share of `plan`.
        let stops_early = is_whole_index(&best) && order_by.is_empty();
        let is_worth_it = stops_early
            || walk.is_none_or(|limit| {
                let (all, found) = (costs[own_at].0, cost);
                found.saturating_mul(found) <= all.saturating_mul(limit as u64)
            });
        return Ok(if is_worth_it { best } else { plan });
    }
}

#[cfg(test)]
mod tests {
    use std::sync::Arc;

    use kvist_store::{KvistStore, SimIo, StoreConfig, SystemClock};

    use super::*;
    use crate::ast::{Query, SetExpr, Statement};
    use crate::catalog::{KvView, load_table};
    use crate::eval::RowEnv;
    use crate::planner::plan_table_scan;
    use crate::{Session, parse_one};

    /// Comparisons of enums are ranks when they get here. If one is not, its keys are still in the
    /// order of the names, not of the labels.
    #[test]
    fn labels_have_no_ranges_of_keys() {
        let io = || Arc::new(SimIo::new());
        let config = StoreConfig::default();
        let store = KvistStore::open_with_io(io(), io(), Arc::new(SystemClock), config).unwrap();
        let mut s = Session::new(store.clone(), "main");
        s.execute_sql(
            "CREATE TYPE level AS ENUM ('z_low', 'a_high');
             CREATE TABLE jobs (id INT PRIMARY KEY, org INT, level level, name TEXT);
             CREATE INDEX jobs_level ON jobs (org, level);
             CREATE INDEX jobs_name ON jobs (org, name);",
        )
        .unwrap();
        let view = store.read_branch("main").unwrap();
        let table = load_table(&view, "jobs").unwrap().unwrap();
        let planning = Planning {
            view: &view,
            env: &RowEnv::empty(&[], "main"),
            interrupt: &Default::default(),
            max_lookup_cost: u64::MAX,
            known_rows: &[],
            stats: None,
        };
        for (column, has_range) in [("level", false), ("name", true)] {
            let sql = format!("SELECT * FROM jobs WHERE org = 7 AND {column} > 'b'");
            let Statement::Query(Query {
                body: SetExpr::Select(select),
                ..
            }) = parse_one(&sql).unwrap()
            else {
                panic!("{sql}");
            };
            let filter = select.where_clause.unwrap();
            let conditions = Predicates::of(&filter, &table, None, planning.env).unwrap();
            let found =
                lookup_keys(&table, None, Some(&filter), planning.env).any(|(index, columns)| {
                    key_range(&planning, &table, (index, columns), &conditions).is_some()
                });
            assert_eq!(found, has_range, "{column}");
        }
    }

    /// Counts the estimates.
    struct Estimates<'a>(&'a kvist_store::ReadSnapshot, std::cell::Cell<u32>);

    impl KvView for Estimates<'_> {
        fn kv_get(&self, key: &[u8]) -> SqlResult<Option<Vec<u8>>> {
            self.0.kv_get(key)
        }
        fn kv_scan_prefix(&self, prefix: &[u8]) -> SqlResult<Vec<(Vec<u8>, Vec<u8>)>> {
            self.0.kv_scan_prefix(prefix)
        }
        fn kv_range(
            &self,
            start: Option<&[u8]>,
            end: Option<&[u8]>,
        ) -> SqlResult<Vec<(Vec<u8>, Vec<u8>)>> {
            self.0.kv_range(start, end)
        }
        fn kv_rough_size(&self, start: Option<&[u8]>, end: Option<&[u8]>) -> SqlResult<u64> {
            self.1.set(self.1.get() + 1);
            self.0.kv_rough_size(start, end)
        }
    }

    /// For a page of rows, that would take a good part of the time.
    #[test]
    fn plans_that_cannot_win_are_not_compared() {
        let io = || Arc::new(SimIo::new());
        let config = StoreConfig::default();
        let store = KvistStore::open_with_io(io(), io(), Arc::new(SystemClock), config).unwrap();
        let mut s = Session::new(store.clone(), "main");
        s.execute_sql(
            "CREATE TABLE t (id INT PRIMARY KEY, org INT, at INT, status INT);
             INSERT INTO t SELECT i, i % 10, i, i % 7 FROM generate_series(1, 5000) i;
             CREATE INDEX t_org_at ON t (org, at);
             CREATE INDEX t_org_status ON t (org, status);
             CREATE INDEX t_at ON t (at);",
        )
        .unwrap();
        let snapshot = store.read_branch("main").unwrap();
        let table = load_table(&snapshot, "t").unwrap().unwrap();
        for (rest, estimates) in [
            ("org = 7 AND at > 900 ORDER BY at DESC LIMIT 20", 0),
            ("org = 7 AND at > 900 LIMIT 20", 0),
            ("at BETWEEN 900 AND 2000 ORDER BY at LIMIT 20", 0),
            ("id > 900 ORDER BY id LIMIT 20", 0),
            ("org = 7 ORDER BY at DESC LIMIT 20", 0),
            // Another plan can be better: all after 900, or those of this status.
            (
                "org = 7 AND at > 900 AND status > 2 ORDER BY at LIMIT 20",
                3,
            ),
            ("org = 7 AND at > 900", 3),
        ] {
            let sql = format!("SELECT * FROM t WHERE {rest}");
            let Statement::Query(query) = parse_one(&sql).unwrap() else {
                panic!("{sql}");
            };
            let SetExpr::Select(select) = &query.body else {
                panic!("{sql}");
            };
            let view = Estimates(&snapshot, Default::default());
            let planning = Planning {
                view: &view,
                env: &RowEnv::empty(&[], "main"),
                interrupt: &Default::default(),
                max_lookup_cost: u64::MAX,
                known_rows: &[],
                stats: None,
            };
            let limit = query.limit.is_some().then_some(20);
            let filter = select.where_clause.as_ref();
            plan_table_scan(&planning, &table, None, filter, &query.order_by, limit).unwrap();
            assert_eq!(view.1.get(), estimates, "{sql}");
        }
    }

    #[test]
    fn unique_non_null_point_lookups_skip_rough_size_but_nulls_partial_and_deferrable_do_not() {
        let io = || Arc::new(SimIo::new());
        let config = StoreConfig::default();
        let store = KvistStore::open_with_io(io(), io(), Arc::new(SystemClock), config).unwrap();
        let mut s = Session::new(store.clone(), "main");
        s.execute_sql(
            "CREATE TABLE u (
                 a INT,
                 b INT,
                 email TEXT,
                 u1 INT,
                 u2 INT,
                 p_code TEXT,
                 d_code TEXT,
                 active BOOLEAN,
                 grp INT,
                 PRIMARY KEY (a, b),
                 CONSTRAINT u_d_code UNIQUE (d_code) DEFERRABLE
             );
             CREATE UNIQUE INDEX u_email_uniq ON u (email);
             CREATE UNIQUE INDEX u_comp_uniq ON u (u1, u2);
             CREATE UNIQUE INDEX u_partial_uniq ON u (p_code) WHERE active;
             CREATE INDEX u_grp_idx ON u (grp);
             INSERT INTO u
             SELECT i, i,
                    CASE WHEN i <= 200 THEN NULL ELSE 'user_' || i || '.invalid.test' END,
                    i % 50,
                    CASE WHEN i <= 200 THEN NULL ELSE i END,
                    'p_' || i,
                    'd_' || i,
                    true,
                    i % 10
             FROM generate_series(1, 1000) i;",
        )
        .unwrap();
        let snapshot = store.read_branch("main").unwrap();
        let table = load_table(&snapshot, "u").unwrap().unwrap();

        let count_estimates = |sql: &str| -> u32 {
            let Statement::Query(query) = parse_one(sql).unwrap() else {
                panic!("{sql}");
            };
            let SetExpr::Select(select) = &query.body else {
                panic!("{sql}");
            };
            let view = Estimates(&snapshot, Default::default());
            let planning = Planning {
                view: &view,
                env: &RowEnv::empty(&[], "main"),
                interrupt: &Default::default(),
                max_lookup_cost: u64::MAX,
                known_rows: &[],
                stats: None,
            };
            let filter = select.where_clause.as_ref();
            let plan =
                plan_table_scan(&planning, &table, None, filter, &query.order_by, None).unwrap();
            // Also verify `estimate_cost` (called by `plan_early_scan`) does not probe rough_size.
            let _ = crate::key_lookup::estimate_cost(&planning, &table, &plan, false).unwrap();
            view.1.get()
        };

        // Full non-NULL equality on PK, composite PK, single unique index, composite unique index,
        // and small PK IN list must skip `kv_rough_size`.
        for sql in [
            "SELECT * FROM u WHERE a = 10 AND b = 10",
            "SELECT * FROM u WHERE email = 'user_500.invalid.test'",
            "SELECT * FROM u WHERE u1 = 5 AND u2 = 505",
            "SELECT * FROM u WHERE (a, b) IN ((1, 1), (2, 2), (3, 3))",
        ] {
            assert_eq!(count_estimates(sql), 0, "expected 0 rough_size for: {sql}");
        }

        // NULL keys in unique indexes can match many rows and MUST NOT skip `kv_rough_size`.
        // Partial unique, deferrable unique, composite unique prefix, and non-unique indexes
        // MUST also keep running `kv_rough_size`.
        for sql in [
            "SELECT * FROM u WHERE email IS NULL",
            "SELECT * FROM u WHERE u1 = 1 AND u2 IS NULL",
            "SELECT * FROM u WHERE p_code = 'p_500' AND active",
            "SELECT * FROM u WHERE d_code = 'd_500'",
            "SELECT * FROM u WHERE u1 = 5",
            "SELECT * FROM u WHERE grp = 7",
        ] {
            assert!(
                count_estimates(sql) > 0,
                "expected >0 rough_size for: {sql}"
            );
        }

        // Verify NULL unique index queries return all 200 matching rows.
        let null_rows = s
            .execute_sql("SELECT count(*) FROM u WHERE email IS NULL")
            .unwrap();
        assert_eq!(null_rows[0].rows, vec![vec![crate::Value::Int64(200)]]);
        let comp_null_rows = s
            .execute_sql("SELECT count(*) FROM u WHERE u1 = 1 AND u2 IS NULL")
            .unwrap();
        assert_eq!(comp_null_rows[0].rows, vec![vec![crate::Value::Int64(4)]]);
    }

    #[test]
    fn has_single_unique_lookup_never_evaluates_volatile_or_writing_functions() {
        let io = || Arc::new(SimIo::new());
        let config = StoreConfig::default();
        let store = KvistStore::open_with_io(io(), io(), Arc::new(SystemClock), config).unwrap();
        let mut s = Session::new(store.clone(), "main");
        s.execute_sql(
            "CREATE SEQUENCE seq_probe START 1;
             CREATE TABLE log_calls (id SERIAL PRIMARY KEY);
             CREATE TABLE a (id INT PRIMARY KEY, v INT);
             CREATE TABLE b (id INT PRIMARY KEY, a_id INT);
             INSERT INTO a VALUES (1, 10), (2, 20), (3, 30);
             INSERT INTO b VALUES (1, 1), (2, 2), (3, 3);
             CREATE FUNCTION f_with_insert() RETURNS INT LANGUAGE SQL AS $$
                 INSERT INTO log_calls DEFAULT VALUES;
                 SELECT 2;
             $$;",
        )
        .unwrap();

        // `Predicates::of` only collects `is_const_or_param`, so `has_single_unique_lookup`
        // must return false without evaluating `nextval` or `f_with_insert`.
        let snapshot = store.read_branch("main").unwrap();
        let table_a = load_table(&snapshot, "a").unwrap().unwrap();
        for sql in [
            "SELECT * FROM a WHERE id = nextval('seq_probe')",
            "SELECT * FROM a WHERE id = f_with_insert()",
        ] {
            let Statement::Query(Query {
                body: SetExpr::Select(sel),
                ..
            }) = parse_one(sql).unwrap()
            else {
                panic!("{sql}");
            };
            let filter = sel.where_clause.unwrap();
            assert!(
                !crate::key_lookup::has_single_unique_lookup(
                    &table_a,
                    None,
                    &filter,
                    &RowEnv::empty(&[], "main"),
                ),
                "volatile expression must not match has_single_unique_lookup: {sql}"
            );
        }

        // Compare execution counts in a JOIN (which runs `scan_first_table` ->
        // `has_single_unique_lookup`) against a single-table scan (which does not).
        s.execute_sql("SELECT a.id FROM a WHERE a.id = nextval('seq_probe')")
            .unwrap();
        let seq_after_single = s
            .execute_sql("SELECT currval('seq_probe')")
            .unwrap()
            .pop()
            .unwrap()
            .rows[0][0]
            .clone();

        s.execute_sql("ALTER SEQUENCE seq_probe RESTART WITH 1")
            .unwrap();
        s.execute_sql(
            "SELECT a.id, b.id FROM a JOIN b ON b.a_id = a.id WHERE a.id = nextval('seq_probe')",
        )
        .unwrap();
        let seq_after_join = s
            .execute_sql("SELECT currval('seq_probe')")
            .unwrap()
            .pop()
            .unwrap()
            .rows[0][0]
            .clone();
        assert_eq!(seq_after_join, seq_after_single);

        s.execute_sql("SELECT a.id FROM a WHERE a.id = f_with_insert()")
            .unwrap();
        let calls_after_single = s
            .execute_sql("SELECT count(*) FROM log_calls")
            .unwrap()
            .pop()
            .unwrap()
            .rows[0][0]
            .clone();

        s.execute_sql("DELETE FROM log_calls").unwrap();
        s.execute_sql(
            "SELECT a.id, b.id FROM a JOIN b ON b.a_id = a.id WHERE a.id = f_with_insert()",
        )
        .unwrap();
        let calls_after_join = s
            .execute_sql("SELECT count(*) FROM log_calls")
            .unwrap()
            .pop()
            .unwrap()
            .rows[0][0]
            .clone();
        assert_eq!(calls_after_join, calls_after_single);
    }
}
