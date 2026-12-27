//! Choosing between a scan of the table and all single ranges of keys that `=`, `<`, `>` and `BETWEEN`
//! leave of the primary key and of each index.

use crate::ast::{BinaryOp, Expr, OrderByExpr};
use crate::catalog::{IndexSchema, TableSchema};
use crate::error::SqlResult;
use crate::executor::{MAX_TOPK_CAP, only_needs_row, plan_ordered_scan};
use crate::key_lookup::{
    FEW_LOOKUPS, FEW_PENDING_WRITES, Work, has_one_key, has_one_key_per_value, lookup_keys, work_of,
};
use crate::planner::{
    BoundExpr, Planning, ScanPlan, build_range_bounds, collect_predicates, has_sorted_column_keys,
};

/// So many rows of an index range are kept in memory, instead of a scan that is sent while it runs.
const MAX_ROWS_INSTEAD_OF_SCAN: u64 = 1 << 16;

type Conditions<'a> = Vec<(&'a str, &'a Expr)>;
type Ranges<'a> = Vec<(&'a str, BinaryOp, &'a Expr)>;

fn conditions<'a>(
    schema: &TableSchema,
    alias: Option<&str>,
    filter: &'a Expr,
) -> (Conditions<'a>, Ranges<'a>) {
    let (mut eq, mut ranges) = (Vec::new(), Vec::new());
    collect_predicates(filter, schema, alias, &mut eq, &mut ranges, &mut Vec::new());
    (eq, ranges)
}

/// The range of a key whose first columns have one value each, and whose next one has bounds.
/// `None` if there are no such bounds.
fn key_range(
    planning: &Planning<'_>,
    schema: &TableSchema,
    (index, columns): (Option<&IndexSchema>, &[usize]),
    (equal, ranges): (&Conditions<'_>, &Ranges<'_>),
) -> Option<ScanPlan> {
    let mut eq = Vec::new();
    for &c in columns {
        let column = &schema.columns[c];
        let value = (equal.iter())
            .find(|(name, _)| name.eq_ignore_ascii_case(&column.name))
            .map(|(_, value)| *value)
            // Zero and NaN have several keys.
            .filter(|value| {
                has_one_key_per_value(&column.data_type)
                    && has_one_key(value, &column.data_type, planning.env)
            });
        let Some(value) = value else {
            break;
        };
        eq.push((column.name.clone(), value.clone()));
    }
    let next = *columns.get(eq.len())?;
    let column = &schema.columns[next];
    if !has_sorted_column_keys(column) {
        return None;
    }
    let (low, high) = build_range_bounds(&column.name, ranges)?;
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
    equal: &Conditions<'_>,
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
) -> Option<ScanPlan> {
    if !schema.has_pk_row_key() {
        return None;
    }
    let (equal, ranges) = conditions(schema, alias, filter);
    key_range(
        planning,
        schema,
        (None, &schema.primary_key),
        (&equal, &ranges),
    )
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
                let entries = self.stored + pending.min(far) as u64;
                let cost = entries / entries_per_lookup + 1;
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
    let ScanPlan::IndexRangeScan { index, eq, .. } = range else {
        return false;
    };
    let column_after = |index: &Option<(String, u32, usize)>, eq: &[_]| match index {
        Some((_, _, column)) => *column,
        None => schema.primary_key[eq.len()],
    };
    let has_value = |c: usize| (eq.iter()).any(|(name, _)| schema.col_index(name) == Some(c));
    match plan {
        ScanPlan::SeqScan { .. } => true,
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

/// The cheapest way to read all rows that `filter` allows, if `plan` is not that. `plan` stays if it
/// is for something that this knows nothing about.
///
/// With a `limit`, a walk through what `plan` reads can end early, so it only gives way to a plan
/// that is likely to be faster than that.
pub(crate) fn cheapest_scan(
    planning: &Planning<'_>,
    schema: &TableSchema,
    alias: Option<&str>,
    filter: &Expr,
    order_by: &[OrderByExpr],
    limit: Option<usize>,
    plan: ScanPlan,
) -> SqlResult<ScanPlan> {
    let own_index = match &plan {
        ScanPlan::SeqScan { .. } => None,
        ScanPlan::IndexRangeScan { index, .. } => Some(index.as_ref().map(|(_, id, _)| *id)),
        ScanPlan::IndexScan { index_id, .. } => {
            let index = schema.indexes.iter().find(|i| i.id == *index_id);
            if index.is_some_and(|i| i.unique && i.key_len() == 1) {
                // At most one row.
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

    let (equal, ranges) = conditions(schema, alias, filter);
    let is_key = |name: &str| {
        let first = schema.primary_key.first();
        first.is_some_and(|&c| name.eq_ignore_ascii_case(&schema.columns[c].name))
    };
    let is_partial = |i: &IndexSchema| i.where_clause.is_some();
    let has_partial = schema.indexes.iter().any(is_partial);
    if own_index == Some(None)
        && !has_partial
        && equal.is_empty()
        && ranges.iter().all(|(name, ..)| is_key(name))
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
    if !ranges.is_empty() || has_partial {
        for (index, columns) in lookup_keys(schema, alias, Some(filter), planning.env) {
            let range = key_range(planning, schema, (index, columns), (&equal, &ranges));
            others.extend(range.or_else(|| whole_index(schema, index?, &equal)));
        }
    }
    let equal_columns = |plan: &ScanPlan| match plan {
        ScanPlan::IndexRangeScan { eq, .. } => eq.len(),
        _ => 0,
    };
    if matches!(plan, ScanPlan::IndexRangeScan { .. }) {
        // It is one of them. Other indexes that start with the same column find as many rows, but
        // for partial ones.
        let column = |plan: &ScanPlan| match plan {
            ScanPlan::IndexRangeScan { index, .. } => match index {
                Some((_, _, column)) => Some(*column),
                None => schema.primary_key.first().copied(),
            },
            _ => None,
        };
        others.retain(|p| {
            let is_primary_key = matches!(p, ScanPlan::IndexRangeScan { index: None, .. });
            let is_smaller = matches!(p, ScanPlan::IndexRangeScan { index: Some((_, id, _)), .. }
                if own_index != Some(Some(*id)) && schema.indexes.iter().any(|i| i.id == *id && is_partial(i)));
            equal_columns(p) > 0
                || is_smaller
                || column(p) != column(&plan)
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

    let walk = plan_ordered_scan(
        Some(planning),
        schema,
        alias,
        Some(filter),
        order_by,
        limit,
        &plan,
    );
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
    let walk = limit.filter(|_| walk.is_some_and(|walk| walk.is_within_base()));
    // Without a limit, rows in the right order can be sent while they are read.
    let is_in_order = |plan: &ScanPlan| {
        let all = Some(usize::MAX);
        !order_by.is_empty()
            && limit.is_none()
            && plan_ordered_scan(
                Some(planning),
                schema,
                alias,
                Some(filter),
                order_by,
                all,
                plan,
            )
            .is_some_and(|walk| walk.is_within_base() && walk.is_in_order())
    };
    let keeps_order = !reads_table && is_in_order(&plan);
    if !reads_table && !tracks_reads && walk.is_none() && may_read_others && !keeps_order {
        others.push(ScanPlan::SeqScan {
            table: schema.name.clone(),
            limit_pushdown: None,
        });
    }
    if others.is_empty() {
        return Ok(plan);
    }

    // The estimates can be wrong, and the rows can be anywhere in the table. A scan that only keeps
    // the first rows does not even decode the others.
    let keeps_few = !order_by.is_empty()
        && limit.is_some_and(|limit| limit <= MAX_TOPK_CAP)
        && walk.is_none()
        && may_read_others;
    let lead = if keeps_few { 4 } else { 2 };

    // If a key cannot be computed, `plan` reports why.
    let Ok(own) = Candidate::new(planning, schema, plan.clone()) else {
        planning.interrupt.check()?;
        return Ok(plan);
    };

    // Those with values for more columns go first. The first one with little to read will do.
    let few = |c: &Candidate| {
        let (cost, is_known) = c.cost(planning, FEW_PENDING_WRITES);
        is_known && cost <= FEW_LOOKUPS
    };
    let (narrow, wide): (Vec<_>, Vec<_>) = (others.into_iter()).partition(|p| equal_columns(p) > 0);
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
                let mut replaces = false;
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
                replaces |= keeps_order && !is_in_order(&other);
                let other = Candidate::new(planning, schema, other).ok();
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
    use crate::catalog::load_table;
    use crate::eval::RowEnv;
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
            let (equal, ranges) = conditions(&table, None, &filter);
            let found =
                lookup_keys(&table, None, Some(&filter), planning.env).any(|(index, columns)| {
                    key_range(&planning, &table, (index, columns), (&equal, &ranges)).is_some()
                });
            assert_eq!(found, has_range, "{column}");
        }
    }
}
