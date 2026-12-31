//! `min(c)` and `max(c)` without reading all rows: the first or the last row of an index on `c`.

use super::ordered::OrderedScan;
use super::*;

/// Rows to look up before reading all of them instead, if the first ones do not meet the `WHERE`.
const MAX_WASTE: u64 = 64;
/// Read all rows if that is expected to take less than this many times the lookups.
const MIN_GAIN: u64 = 10;

pub(super) struct Ends {
    /// For each aggregate, a walk that ends at the first row, and the column to take from that.
    walks: Vec<(OrderedScan, usize)>,
    filter: Option<Expr>,
    barrier_prefix: usize,
    alias: Option<String>,
}

impl Ends {
    pub(super) fn describe(&self) -> String {
        let walks: Vec<_> = self.walks.iter().map(|(walk, _)| walk.describe()).collect();
        walks.join(", ")
    }
}

/// The column of a `min` or `max`, where it is in the table, and whether the last value is wanted.
fn wanted_end<'e>(
    aggregate: &'e Expr,
    table: &TableSchema,
    alias: Option<&str>,
) -> Option<(&'e Expr, usize, bool)> {
    let Expr::Function {
        name,
        args,
        filter: None,
        over: None,
        order_by,
        ..
    } = aggregate
    else {
        return None;
    };
    if !order_by.is_empty() {
        return None;
    }
    let last = match name.to_ascii_lowercase().as_str() {
        "min" => false,
        "max" => true,
        _ => return None,
    };
    let [column] = args.as_slice() else {
        return None;
    };
    let at = table.col_index(extract_col_for_scan(column, table, alias)?)?;
    Some((column, at, last))
}

impl Session {
    /// Find an index for each of `aggregates`, which are not grouped. `source` is how all rows would
    /// be read.
    pub(super) fn plan_ends(
        &self,
        (table, alias): (&TableSchema, Option<&str>),
        filter: Option<&Expr>,
        barrier_prefix: usize,
        aggregates: &[Expr],
        source: Option<&AggSource>,
    ) -> SqlResult<Option<Ends>> {
        // Nothing is better than looking up one row.
        let is_one_row = matches!(
            source,
            Some(AggSource::Lookup(ScanPlan::PkLookup { .. }, _))
        );
        if is_one_row || filter.is_some_and(contains_volatile) {
            return Ok(None);
        }
        let all = ScanPlan::SeqScan {
            table: table.name.clone(),
            limit_pushdown: None,
        };
        let mut walks = Vec::new();
        for aggregate in aggregates {
            let Some((column, at, last)) = wanted_end(aggregate, table, alias) else {
                return Ok(None);
            };
            let order = [OrderByExpr {
                expr: column.clone(),
                asc: !last,
                nulls_first: Some(false),
            }];
            let Some(walk) = plan_ordered_scan(None, table, alias, filter, &order, Some(1), &all)?
            else {
                return Ok(None);
            };
            walks.push((walk, at));
        }
        if walks.is_empty() {
            return Ok(None);
        }
        // Another index may find the few rows that meet the `WHERE`. Then only a walk that finds its
        // row at once is better.
        let max_waste = match source {
            Some(AggSource::Scan(_, (from, to))) if filter.is_some() => {
                let view = self.base_view()?;
                let rows = rough_size(&view, from.as_deref(), to.as_deref(), FEW_PENDING_WRITES)?;
                (rows / STREAMED_ROWS_PER_INDEX_ROW / MIN_GAIN).min(MAX_WASTE)
            }
            _ => 0,
        };
        let empty_env = RowEnv::empty(&[], "");
        let mut all_covered = true;
        if let Some(f) = filter {
            for (walk, _) in &walks {
                if !walk.covers(f, table, alias, &empty_env)? {
                    all_covered = false;
                    break;
                }
            }
        }
        if max_waste == 0 && !all_covered {
            return Ok(None);
        }
        let walks = (walks.into_iter())
            .map(|(walk, at)| (walk.for_any_first_row(max_waste as usize), at))
            .collect();
        Ok(Some(Ends {
            walks,
            filter: filter.cloned(),
            barrier_prefix,
            alias: alias.map(str::to_string),
        }))
    }

    /// Add the rows that `ends` finds to the aggregates in `states`. `None` if all rows have to be
    /// read. Also returns the number of rows seen across walks.
    pub(super) fn read_ends(
        &self,
        ends: &Ends,
        table: &TableSchema,
        params: &[Value],
        mut states: Vec<AggState>,
    ) -> SqlResult<Option<(Vec<AggState>, usize)>> {
        let empty_ctes = CteMap::new();
        self.try_plan(|| {
            let mut total_seen = 0usize;
            for ((walk, column), state) in ends.walks.iter().zip(&mut states) {
                let (alias, filter) = (ends.alias.as_deref(), ends.filter.as_ref());
                let walked = self.with_scan_view(|view| {
                    ordered::run(
                        self,
                        walk,
                        view,
                        table,
                        alias,
                        filter,
                        params,
                        &empty_ctes,
                        ends.barrier_prefix,
                        false,
                    )
                })?;
                let Some(walked) = walked else {
                    return Ok(None);
                };
                total_seen += walked.seen;
                for (_, row) in &walked.rows {
                    state.update(&row[*column])?;
                }
            }
            Ok(Some((states, total_seen)))
        })
    }
}
