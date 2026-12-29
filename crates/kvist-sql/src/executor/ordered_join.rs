//! `ORDER BY` and `LIMIT` above a join, or above a subquery in `WHERE`: join or check only the first
//! rows of the first table.
//!
//! If `ORDER BY` starts with columns of the first table that an index has in order, its first rows
//! are joined alone. Those after them can only add rows to the end of the result. If too few rows are
//! left after the join, it starts over with more of them, and at last with all rows as usual.
//!
//! The rows of the first table go into the join in the order of the table, and joins keep that order.
//! So the sort that follows returns rows that tie in the same order as for the whole join.

use super::catalog_tables::ReadBefore;
use super::exists::EarlyCost;
use super::joined_table::{conditions, equal_pairs, same_kind};
use super::known_keys::list_query;
use super::ordered::OrderedScan;
use super::*;
use crate::ast::reads_if_repeatable;
use crate::key_filter::{KeyColumn, KeyFilter};
use crate::key_lookup::{is_in_lookup_key, starts_lookup_key};
use crate::parser::may_be_named;

/// All costs are in rows that are found by their key. The first tries together may cost this part of
/// what the usual way costs at least, and not more than a fixed number.
const TRIES_PART: usize = 10;
const MAX_TRIES_COST: usize = 10_000;
/// Maximum `LIMIT + OFFSET` for a rotated `ORDER BY <later_table_col> LIMIT` join; above this,
/// probing thousands of rows through nested index lookups loses to hash join + sort.
const ROTATED_MAX_WANTED: usize = 512;
/// Cap on total lookup budget for a rotated join.
const ROTATED_MAX_TRIES_COST: usize = 4_000;
/// Cap on 0-match retry batch size for a rotated join (e.g. a skewed prefix of users with no
/// matching orders), so empty prefixes bail out in < 1 ms.
const ROTATED_ZERO_RETRY: usize = 160;
/// Counting more rows than this makes no difference.
const FAR: usize = MAX_TRIES_COST * TRIES_PART;
/// Rows that the first try may leave out per wanted row, in any case.
const WASTE_PER_ROW: usize = 8;
/// Joining a narrow row in the usual way costs about as much as this part of a lookup.
const JOINED_ROWS_PER_LOOKUP: usize = 4;
/// How many times as many rows to try if none was left after the join.
const GROWTH: usize = 8;
/// Joining fewer rows than this takes no longer than planning. That matters in a lateral join, which
/// does it for each outer row.
const MIN_FOUND: usize = 100;
/// Without `ORDER BY`, tables smaller than this are already fast in a plain hash join.
const UNORDERED_MIN_ROWS: usize = 1_000;
/// Cap on filtered-out rows read in one try without `ORDER BY`, so a thrown-away try stays cheap.
const UNORDERED_MAX_WASTE: usize = 2_000;
/// Cap on a single 0-match retry without `ORDER BY` when no single-table RHS filter exists.
const UNORDERED_ZERO_RETRY: usize = 256;
/// Fraction (`1 / N`) of `table_rows` that an unordered in-memory `KeyFilter` scan may read before
/// giving up and falling back to the usual join/scan (reusing already-read RHS/EXISTS keys and the
/// built `KeyFilter`). `1 / 40` (2.5%) keeps late-match / no-match bail-out overhead under 5%.
const UNORDERED_KEY_SCAN_PART: usize = 40;
/// Maximum RHS / `EXISTS` key count for which we test an `IN`-list index lookup on table 0 before
/// switching straight to in-memory `KeyFilter` streaming (avoids expensive `lookup_cost` probes on
/// thousands of keys).
const UNORDERED_MAX_FEW_KEYS: usize = 512;
/// Small first-try batch size for unordered `EXISTS` so 0-match queries pay <= ~0.15 ms before
/// materializing and reusing `Exists::Hashed`.
const UNORDERED_EXISTS_FIRST_TRY: usize = 8;

/// A join of which only the first rows are wanted.
struct OrderedJoin {
    /// How many.
    wanted: usize,
    /// Is there an `ORDER BY`?
    is_ordered: bool,
    /// True if the leading inner-join block was rotated so a later table became `from[0]`.
    is_rotated: bool,
    /// True if an inner/cross joined table has unpushed filters (so `filtered_first` can solve
    /// 0-match or very selective filters cheaply on fallback).
    rhs_may_filter_first: bool,
    /// True if every joined table (excluding `LATERAL`) has a usable index/PK lookup key.
    all_joins_have_lookup_key: bool,
    /// How to find the first rows of the first table. `None` for an unfiltered unordered scan
    /// (`SeqScan` with `limit_pushdown`).
    scan: Option<OrderedScan>,
    /// Roughly how many rows that table has, and how many the keys leave without a limit.
    table_rows: usize,
    found: usize,
    /// [`MAX_TRIES_COST`], or less.
    max_tries_cost: usize,
    /// The part of `WHERE` that needs no other table.
    condition: Option<Expr>,
    /// Is there a row in the result for each one of the first table that meets `condition`?
    keeps_rows: bool,
}

impl OrderedJoin {
    /// What all tries together may cost if about this `share` of the rows found meet the condition.
    /// The usual way finds all of them, or scans the table, and joins those that meet it.
    fn max_cost(&self, share: f64) -> usize {
        let find = (self.table_rows / STREAMED_ROWS_PER_LOOKUP as usize).min(self.found);
        let usual = find + (self.found as f64 * share) as usize / JOINED_ROWS_PER_LOOKUP;
        let part = if self.is_ordered {
            TRIES_PART
        } else {
            TRIES_PART * 2
        };
        self.wanted + (usual / part).min(self.max_tries_cost)
    }
}

/// RHS table(s) already scanned during an unordered 0-hit probe, reused on fallback so nothing is
/// read twice (nor is the table-0 `KeyFilter` rebuilt if streaming bailed out).
#[derive(Default)]
pub(super) struct PrefetchedRhs {
    pub tables: ReadBefore,
    pub checked: Vec<usize>,
    pub key_filter: Option<(usize, KeyFilter)>,
}

/// What came of joining the first rows alone.
pub(super) enum Tried {
    /// The columns and the first rows of the result, or a few more. They are not sorted yet, but come
    /// in the same order as in the whole result.
    Done(Vec<ColumnInfo>, Vec<Vec<Value>>),
    /// There is no fast way. For another page of the same query there may be one, if it `is_sorted`
    /// by a column of the first table.
    Not {
        is_sorted: bool,
        prefetched: Option<Box<PrefetchedRhs>>,
    },
}

/// What is known of the first table before a `SELECT` with joins runs.
#[derive(Default)]
pub(super) struct FirstTable<'a> {
    /// See [`Tried::Not`].
    pub is_sorted: bool,
    pub rows: Option<FirstRows<'a>>,
    pub prefetched: Option<Box<PrefetchedRhs>>,
    /// If the leading inner-join block was rotated for `ORDER BY <later_table_col> LIMIT`,
    /// `exec_select` uses this to restore `SELECT *` column order back to original `FROM` order.
    pub rotated: Option<&'a super::joins::ReorderedJoins>,
}

/// The first rows of the first table, to be joined alone.
pub(super) struct FirstRows<'a> {
    pub rows: Relation,
    /// `None` if there is only one try.
    pub budget: Option<&'a ReadBudget>,
}

/// What a try may still cost.
pub(super) struct ReadBudget(Cell<usize>);

impl ReadBudget {
    pub fn left(&self) -> u64 {
        self.0.get() as u64
    }

    /// Fails if it is not enough. The usual way then takes over.
    pub fn spend(&self, cost: u64) -> SqlResult<()> {
        let left = (self.left().checked_sub(cost))
            .ok_or_else(|| SqlError::internal("the first rows of a join cost too much"))?;
        self.0.set(left as usize);
        Ok(())
    }
}

impl Session {
    /// Join only the first rows of the first table for a `SELECT` with `ORDER BY` and `LIMIT`, if that
    /// is faster.
    ///
    /// Not a part of `exec_select`, which needs a small stack frame for nested views.
    #[inline(never)]
    pub(super) fn first_rows_of_join(
        &self,
        sel: &SelectStmt,
        params: &[Value],
        ctes: &CteMap,
        order_by: &[OrderByExpr],
        limit: Option<usize>,
    ) -> SqlResult<Tried> {
        let mut rotated = None;
        let first_table = match self.sorted_first_table(sel, ctes, order_by, limit)? {
            Some(found) => found,
            None => {
                // If `ORDER BY` sorts by a later table inside the leading plain `INNER JOIN`
                // block, try rotating that table into `from[0]` so `ordered_join` can stream its
                // index in order and stop at `LIMIT`.
                let Some(_wanted) = rows_limit(sel, limit).filter(|&n| n > 0) else {
                    return Ok(Tried::Not {
                        is_sorted: false,
                        prefetched: None,
                    });
                };
                let Some(rot) = self.rotate_join_for_order_by(sel, params, ctes, order_by)? else {
                    return Ok(Tried::Not {
                        is_sorted: false,
                        prefetched: None,
                    });
                };
                rotated = Some(rot);
                let rot_sel = &rotated.as_ref().unwrap().sel;
                let Some(found) = self.sorted_first_table(rot_sel, ctes, order_by, limit)? else {
                    return Ok(Tried::Not {
                        is_sorted: false,
                        prefetched: None,
                    });
                };
                found
            }
        };
        let sel_ref = rotated.as_ref().map_or(sel, |r| &r.sel);
        // Rewrite enum comparisons to enum order before `first_rows`, `probe_filtered_rhs`, or
        // `stream_first_with_key_filter` evaluates predicates (otherwise `<`/`<=`/`BETWEEN` run as
        // lexicographical text).
        let sel_cow = self.with_enum_order(sel_ref, params, ctes)?;
        let sel = &*sel_cow;
        let first = (first_table.0.as_str(), first_table.1);
        let known_rows = first_table.2;
        let is_rotated = rotated.is_some();
        let mut is_sorted = !order_by.is_empty() && !is_rotated;
        let mut prefetched: Option<Box<PrefetchedRhs>> = None;
        let rotated_ref = rotated.as_deref();
        let mut run = || {
            let known = self.known_conditions(sel, &first, params, ctes, true)?;
            let Some(known) = known else {
                // No subquery is left, so the scan of the table can stop by itself.
                is_sorted = false;
                return Ok(None);
            };
            let plan = self.plan_ordered_join(
                sel,
                first.clone(),
                known_rows,
                known,
                params,
                ctes,
                order_by,
                limit,
                is_rotated,
            )?;
            let Some(join) = plan else {
                return Ok(None);
            };
            // About what the first try may cost.
            let few = join.wanted.saturating_mul(WASTE_PER_ROW);
            if self.list_is_cheap(sel, &first, (few, 0), params, ctes)? {
                return Ok(None);
            }
            self.try_first_rows(
                sel,
                &first,
                &join,
                params,
                ctes,
                order_by,
                limit,
                &mut prefetched,
                rotated_ref,
            )
        };
        // It may be an error of a row that a join leaves out in the usual way. On error or
        // give-up, drop `rotated` so fallback runs the original query as written.
        let res = run().or_else(|e| match &e.sqlstate()[..2] {
            // Out of resources, or the statement has to run again.
            "53" | "40" => Err(e),
            _ if e.is_needs_offload() => Err(e),
            _ => {
                if is_rotated {
                    is_sorted = false;
                }
                self.if_retry_may_help(e).map(|()| None)
            }
        });
        #[cfg(test)]
        if matches!(res, Ok(None)) {
            TRIES.with_borrow_mut(|tries| tries.gave_up = subquery::READS.take());
        }
        Ok(match res? {
            Some((columns, rows)) => Tried::Done(columns, rows),
            None => Tried::Not {
                is_sorted,
                prefetched,
            },
        })
    }

    /// The first table of a join, or the only one if `WHERE` has a subquery, and how its columns are
    /// qualified. Applies to `ORDER BY <first_table_col> ... LIMIT` as well as unordered `LIMIT`.
    #[allow(clippy::type_complexity)]
    fn sorted_first_table(
        &self,
        sel: &SelectStmt,
        ctes: &CteMap,
        order_by: &[OrderByExpr],
        limit: Option<usize>,
    ) -> SqlResult<Option<(String, Arc<TableSchema>, Option<usize>)>> {
        if rows_limit(sel, limit).is_none() {
            return Ok(None);
        }
        // Without either, the scan of the table can stop by itself.
        let drops_rows_later = !sel.joins.is_empty()
            || sel.from.len() == 1 && sel.where_clause.as_ref().is_some_and(has_real_subquery);
        if !drops_rows_later {
            return Ok(None);
        }
        if order_by.is_empty() {
            // Filterless `LEFT JOIN .. LIMIT` is already handled directly by `JoinLimit::before`.
            if sel.where_clause.is_none()
                && !sel.joins.is_empty()
                && sel.joins.iter().all(|j| j.join_type == JoinType::Left)
            {
                return Ok(None);
            }
            if self.is_tracking_reads()
                || (self.tx.as_ref()).is_some_and(|tx| tx.isolation == IsolationLevel::Serializable)
            {
                return Ok(None);
            }
            // Fast O(1) cached stats check before `plain_table` + `rough_rows` so small tables
            // (< UNORDERED_MIN_ROWS) pay ~0%.
            let cached_rows = self.fast_table_row_count(&sel.from[0], ctes);
            if let Some(r) = cached_rows
                && (r as usize) < UNORDERED_MIN_ROWS
            {
                return Ok(None);
            }
            let Some((qual, table)) = self.plain_table(&sel.from[0], ctes)? else {
                return Ok(None);
            };
            let rows = match cached_rows {
                Some(r) => r as usize,
                None => self.rough_rows(&table)? as usize,
            };
            if rows < UNORDERED_MIN_ROWS {
                return Ok(None);
            }
            return Ok(Some((qual.to_string(), table, Some(rows))));
        }
        let key = &order_by[0];
        let alias = alias_of(&sel.from[0]);
        let first = self.plain_table(&sel.from[0], ctes)?;
        Ok(first
            .filter(|(_, t)| extract_col_for_scan(&key.expr, t, alias).is_some())
            .map(|(q, t)| (q.to_string(), t, None)))
    }

    /// The conditions on the only table that get a value from [`Self::with_known_values`], with that
    /// value. `None` if they are all that `WHERE` has subqueries for.
    fn known_conditions(
        &self,
        sel: &SelectStmt,
        (qual, table): &(&str, Arc<TableSchema>),
        params: &[Value],
        ctes: &CteMap,
        run: bool,
    ) -> SqlResult<Option<Vec<Expr>>> {
        let wc = sel.where_clause.as_ref().filter(|_| sel.joins.is_empty());
        let Some(wc) = wc.filter(|_| !self.has_positional_ctid(table, qual)) else {
            return Ok(Some(Vec::new()));
        };
        let (names, types) = (column_bindings(table, qual), column_types(table));
        let wc = self.resolve_condition(wc, "WHERE", &names, &types, ctes)?;
        let view = self.base_view()?;
        let stats_lookup = self.stats_lookup();
        let planning = Planning {
            view: &view,
            env: &RowEnv::empty(params, &self.branch),
            interrupt: &self.interrupt,
            max_lookup_cost: u64::MAX,
            known_rows: &[],
            stats: Some(&stats_lookup),
        };
        let target = Target {
            table,
            alias: alias_of(&sel.from[0]),
            names: &names,
            types: &types,
        };
        let Some(known) = self.with_known_values(&planning, target, &wc, ctes, run)? else {
            return Ok(Some(Vec::new()));
        };
        if !has_real_subquery(&known) {
            return Ok(None);
        }
        // This leaves out filters that are off. The results of the subqueries are kept.
        let wc = self.fold_constants((table, qual), &wc, params);
        let mut conjuncts = Vec::new();
        split_and_conjuncts(&wc, &mut conjuncts);
        let mut filled = Vec::new();
        for conjunct in conjuncts.into_iter().filter(|c| has_real_subquery(c)) {
            let (mut conjunct, mut found) = (conjunct.clone(), false);
            self.fill_in(&mut conjunct, target, planning.env, ctes, run, &mut found)?;
            if found && !has_real_subquery(&conjunct) {
                filled.push(conjunct);
            }
        }
        Ok(Some(filled))
    }

    /// Does the usual way look up at most `max_rows` rows of its only table, by the result of an
    /// `IN (SELECT ..)` or of an `EXISTS` that costs at most `max_exists`?
    fn list_is_cheap(
        &self,
        sel: &SelectStmt,
        (qual, table): &(&str, Arc<TableSchema>),
        (max_rows, max_exists): (usize, usize),
        params: &[Value],
        ctes: &CteMap,
    ) -> SqlResult<bool> {
        let may_find = match max_exists {
            0 => has_list(sel),
            _ => sel.joins.is_empty(),
        };
        let Some(wc) = sel.where_clause.as_ref().filter(|_| may_find) else {
            return Ok(false);
        };
        if !self.outer().is_empty() {
            return Ok(false);
        }
        let max_exists = EarlyCost {
            known: max_exists as u64,
            unknown: 0,
        };
        let (names, types) = (column_bindings(table, qual), column_types(table));
        let wc = self.resolve_condition(wc, "WHERE", &names, &types, ctes)?;
        let (target, max) = ((&**table, *qual), Some(max_exists));
        let known = self.plan_known_keys(target, None, Some(&wc), None, max, params, ctes)?;
        let Some((plan, _)) = known else {
            return Ok(false);
        };
        Ok(self.lookup_cost(table, &plan, params)? <= max_rows as u64)
    }

    #[allow(clippy::too_many_arguments, clippy::type_complexity)]
    fn try_first_rows(
        &self,
        sel: &SelectStmt,
        table: &(&str, Arc<TableSchema>),
        join: &OrderedJoin,
        params: &[Value],
        ctes: &CteMap,
        order_by: &[OrderByExpr],
        limit: Option<usize>,
        prefetched: &mut Option<Box<PrefetchedRhs>>,
        rotated: Option<&super::joins::ReorderedJoins>,
    ) -> SqlResult<Option<(Vec<ColumnInfo>, Vec<Vec<Value>>)>> {
        let mut n = if !join.is_ordered && sel.joins.is_empty() {
            join.wanted.min(UNORDERED_EXISTS_FIRST_TRY)
        } else if !join.is_ordered && !join.keeps_rows && sel.where_clause.is_some() {
            join.wanted.max(24)
        } else {
            join.wanted
        };
        let mut max_waste = match join.condition {
            Some(_) => (join.max_cost(0.0).saturating_sub(n) + n.saturating_mul(WASTE_PER_ROW))
                .min(join.found / TRIES_PART),
            None => join.found / TRIES_PART,
        };
        if join.is_rotated {
            max_waste = max_waste.min(ROTATED_MAX_TRIES_COST / 4);
        } else if !join.is_ordered {
            let cap = (join.found / 40)
                .min(UNORDERED_MAX_WASTE)
                .max(n.saturating_mul(4));
            max_waste = max_waste.min(cap);
        }
        let mut spent = 0;
        loop {
            let Some(rows) = self.first_rows(sel, join, params, ctes, order_by, n, max_waste)?
            else {
                return Ok(None);
            };
            let is_first = spent == 0;
            let read = rows.2.len();
            #[cfg(test)]
            TRIES.with_borrow_mut(|tries| tries.joined.push(read));
            let seen = self.first_rows_read.get().max(read);
            spent += seen;
            let max_cost = join.max_cost(read as f64 / seen.max(1) as f64);
            // The first try is small in any case. For a rotated join whose table-0 filter already
            // scanned rows on try 1 (e.g. `WHERE u.tier = 'pro'`), still leave enough budget to
            // probe the joined table(s) for the matched batch once before giving up.
            let few = if join.is_rotated {
                join.wanted
                    .saturating_mul(sel.joins.len())
                    .saturating_mul(16)
                    .min(ROTATED_MAX_WANTED)
            } else {
                join.wanted.saturating_mul(sel.joins.len())
            };
            let left = max_cost
                .saturating_sub(spent)
                .max(if is_first { few } else { 0 });
            if left == 0 && !join.keeps_rows {
                return Ok(None);
            }
            let budget = ReadBudget(Cell::new(left));
            let first = FirstTable {
                is_sorted: join.is_ordered,
                rows: Some(FirstRows {
                    rows,
                    budget: (!join.keeps_rows).then_some(&budget),
                }),
                prefetched: None,
                rotated,
            };
            let res = self.exec_select(sel, params, ctes, order_by, limit, None, first)?;
            let found = res.1.len();
            if read < n || found >= join.wanted {
                return Ok(Some(res));
            }
            spent += left - budget.0.get();
            if join.is_rotated {
                // If an unpushed filter on another table rejected every row of try 1, bail out
                // immediately rather than retrying 8x (keeps correlated / unanalyzed rare filters
                // within <= 5% overhead). For empty prefixes without a WHERE filter (skewed
                // users with 0 orders), cap 0-match retries tightly at `ROTATED_ZERO_RETRY`.
                if found == 0
                    && ((is_first && join.rhs_may_filter_first) || read >= ROTATED_ZERO_RETRY)
                {
                    return Ok(None);
                }
                n = match found {
                    0 => read.saturating_mul(GROWTH).min(ROTATED_ZERO_RETRY),
                    _ => (read.saturating_mul(join.wanted) / found).saturating_mul(3) / 2 + 1,
                };
            } else if !join.is_ordered && found == 0 {
                // After a 0-hit first try on an RHS-filtered join or EXISTS, probe the RHS /
                // EXISTS keys once and keep them: few/0 keys fall back reusing them (nothing read
                // twice); many keys stream the driving table in memory against a KeyFilter up to
                // the scan budget.
                if is_first && self.outer().is_empty() {
                    if sel.joins.is_empty() {
                        return self.try_unordered_after_zero_exists(
                            sel, table, join, params, ctes, order_by, limit,
                        );
                    }
                    if join.rhs_may_filter_first && join.all_joins_have_lookup_key {
                        return self.try_unordered_after_zero_rhs(
                            sel, table, join, params, ctes, order_by, limit, prefetched,
                        );
                    }
                }
                if join.rhs_may_filter_first || sel.joins.is_empty() || read >= UNORDERED_ZERO_RETRY
                {
                    return Ok(None);
                }
                n = read.saturating_mul(GROWTH).min(UNORDERED_ZERO_RETRY);
            } else {
                n = match found {
                    0 => read.saturating_mul(GROWTH),
                    // A few more than what should be enough.
                    _ => (read.saturating_mul(join.wanted) / found).saturating_mul(3) / 2 + 1,
                };
            }
            let left = max_cost.saturating_sub(spent);
            let next = n.saturating_mul(seen) / read.max(1);
            if next > left || (join.is_rotated && n > left) {
                return Ok(None);
            }
            // The subquery may hold for a few keys only. If no row was left, the next try may be lost
            // as well.
            let max_rows = if found == 0 { left } else { next };
            if self.list_is_cheap(sel, table, (max_rows, left), params, ctes)? {
                return Ok(None);
            }
            max_waste = left - n;
            if !join.is_ordered {
                max_waste = max_waste.min(UNORDERED_MAX_WASTE);
            }
        }
    }

    /// After a 0-hit first try on an unordered `WHERE EXISTS (...) LIMIT`, materialize the `EXISTS`
    /// key set once (cached in `self.subqueries` so fallback never re-runs it). Zero or few keys
    /// fall back to `known_keys`; many keys stream the driving table against an in-memory
    /// `KeyFilter` up to the budget.
    #[allow(clippy::too_many_arguments, clippy::type_complexity)]
    fn try_unordered_after_zero_exists(
        &self,
        sel: &SelectStmt,
        first_table: &(&str, Arc<TableSchema>),
        join: &OrderedJoin,
        params: &[Value],
        ctes: &CteMap,
        order_by: &[OrderByExpr],
        limit: Option<usize>,
    ) -> SqlResult<Option<(Vec<ColumnInfo>, Vec<Vec<Value>>)>> {
        let (qual, table) = first_table;
        let Some(wc) = &sel.where_clause else {
            return Ok(None);
        };
        let names = column_bindings(table, qual);
        let types = column_types(table);
        let wc_resolved = self.resolve_condition(wc, "WHERE", &names, &types, ctes)?;
        let mut conjuncts = Vec::new();
        split_and_conjuncts(&wc_resolved, &mut conjuncts);

        let mut all_names = names.clone();
        all_names.push((Some((*qual).to_string()), "ctid".into()));
        let mut all_types = types.clone();
        all_types.push(DataType::Text);

        let rows = join.table_rows as u64;
        let max_cost = (rows / SCANNED_ROWS_PER_LOOKUP).max(FEW_LOOKUPS);
        let max_early = EarlyCost {
            known: max_cost,
            unknown: rows / 10,
        };
        let max_few = (rows / 20).max(FEW_LOOKUPS);
        let key_col =
            |expr: &Expr| select::column_of(expr, &names).filter(|&c| c < table.columns.len());

        let mut found_hashed = None;
        for c in &conjuncts {
            if let Expr::Exists {
                subquery,
                negated: false,
            } = c
            {
                let helps = |keys: &[Expr]| {
                    keys.iter()
                        .any(|k| key_col(k).is_some_and(|col| is_in_lookup_key(table, col)))
                        || keys.iter().any(|k| key_col(k).is_some())
                };
                if let Some(hashed) = self.exists_early(
                    subquery,
                    (&all_names, &all_types),
                    max_early,
                    helps,
                    params,
                    ctes,
                )? {
                    found_hashed = Some(hashed);
                    break;
                }
            }
        }
        let Some(hashed) = found_hashed else {
            return Ok(None);
        };
        // 0 keys: fallback hits cached `Exists::Hashed` -> `ScanPlan::NoRows` immediately.
        if hashed.found.rows.is_empty() {
            return Ok(None);
        }
        // Few keys: fallback hits cached `Exists::Hashed` -> fast index lookup on table 0. Skip
        // `plan_known_keys` when there are many keys so we don't spend ~100ms+ building/probing a
        // huge `IN` list only to discard it.
        if hashed.found.rows.len() <= UNORDERED_MAX_FEW_KEYS
            && let Some((plan, _)) = self.plan_known_keys(
                (table, qual),
                None,
                Some(&wc_resolved),
                None,
                Some(max_early),
                params,
                ctes,
            )?
            && self.lookup_cost(table, &plan, params)? <= max_few
        {
            return Ok(None);
        }
        // Many keys: build an in-memory KeyFilter on table 0 from `hashed.found.rows` and stream
        // table 0 once up to `max_scan`.
        let mut key_cols = Vec::new();
        for (i, key_expr) in hashed.keys.iter().enumerate() {
            if let Some(col) = key_col(key_expr)
                && let Some(rcol) = hashed.found.columns.get(i)
                && let Some(kc) =
                    KeyColumn::new((i, &rcol.data_type), (col, &table.columns[col].data_type))
            {
                key_cols.push(kc);
            }
        }
        if key_cols.is_empty() {
            return Ok(None);
        }
        let key_filter = KeyFilter::new(key_cols, &hashed.found.rows, &self.interrupt)?;
        self.stream_first_with_key_filter(
            sel,
            first_table,
            join,
            &key_filter,
            params,
            ctes,
            order_by,
            limit,
        )
    }

    /// After a 0-hit first try on an unordered join with an RHS filter, run the RHS filter once
    /// and save the filtered RHS table in `prefetched` so fallback never reads it twice. Zero or
    /// few keys fall back to `filtered_first`; many keys stream table 0 against a `KeyFilter`.
    #[allow(clippy::too_many_arguments, clippy::type_complexity)]
    fn try_unordered_after_zero_rhs(
        &self,
        sel: &SelectStmt,
        table: &(&str, Arc<TableSchema>),
        join: &OrderedJoin,
        params: &[Value],
        ctes: &CteMap,
        order_by: &[OrderByExpr],
        limit: Option<usize>,
        prefetched: &mut Option<Box<PrefetchedRhs>>,
    ) -> SqlResult<Option<(Vec<ColumnInfo>, Vec<Vec<Value>>)>> {
        let mut conjuncts = Vec::new();
        if let Some(wc) = &sel.where_clause {
            split_and_conjuncts(wc, &mut conjuncts);
        }
        let early = self.early_where(sel, &conjuncts, &self.outer(), params, ctes);
        let used = (!self.read_all_columns.get()).then(|| UsedNames::of(sel, order_by, &[]));
        #[cfg(test)]
        let used = used.map(|u| u.without(self.forget_column.as_deref()));
        let max_few = (join.table_rows as u64 / 20)
            .max(FEW_LOOKUPS)
            .min(UNORDERED_MAX_FEW_KEYS as u64);
        let Some(probe) = self.probe_filtered_rhs(&early, used.as_ref(), max_few, ctes)? else {
            return Ok(None);
        };
        *prefetched = Some(Box::new(PrefetchedRhs {
            tables: probe.read,
            checked: probe.checked,
            key_filter: None,
        }));
        if probe.is_empty || probe.lookup_cost.is_some() {
            return Ok(None);
        }
        let Some((rhs_place, key_filter)) = probe.key_filter else {
            return Ok(None);
        };
        let res = self.stream_first_with_key_filter(
            sel,
            table,
            join,
            &key_filter,
            params,
            ctes,
            order_by,
            limit,
        )?;
        if res.is_none()
            && let Some(pf) = prefetched.as_deref_mut()
        {
            pf.key_filter = Some((rhs_place, key_filter));
        }
        Ok(res)
    }

    /// Stream `table` once in table order using a resumable key cursor, decoding only the
    /// `KeyFilter` (and compilable `on_first`) columns per row, and join/filter candidate batches
    /// until `join.wanted` output rows are found or the scan budget (`table_rows / 40`) is hit.
    #[allow(clippy::too_many_arguments, clippy::type_complexity)]
    fn stream_first_with_key_filter(
        &self,
        sel: &SelectStmt,
        (qual, table): &(&str, Arc<TableSchema>),
        join: &OrderedJoin,
        key_filter: &KeyFilter,
        params: &[Value],
        ctes: &CteMap,
        order_by: &[OrderByExpr],
        limit: Option<usize>,
    ) -> SqlResult<Option<(Vec<ColumnInfo>, Vec<Vec<Value>>)>> {
        let names = column_bindings(table, qual);
        let types = column_types(table);
        let num_cols = table.columns.len();

        let mut own_preds = Vec::new();
        if let Some(cond) = &join.condition {
            let resolved = self.resolve_condition(cond, "WHERE", &names, &types, ctes)?;
            let mut parts = Vec::new();
            split_and_conjuncts(&resolved, &mut parts);
            for p in parts {
                if let Some(compiled) = compile_expr(p, &names, params) {
                    own_preds.push(compiled);
                }
            }
        }

        let mut pred_mask = vec![false; num_cols];
        for col in key_filter.columns() {
            if col < num_cols {
                pred_mask[col] = true;
            }
        }
        for p in &own_preds {
            p.mark_cols(&mut pred_mask);
        }
        let pred_end = pred_mask.iter().rposition(|&m| m).map_or(0, |i| i + 1);

        let used = (!self.read_all_columns.get()).then(|| UsedNames::of(sel, order_by, &[]));
        #[cfg(test)]
        let used = used.map(|u| u.without(self.forget_column.as_deref()));
        let out_cols_spec = used.as_ref().and_then(|u| u.columns_of(qual, table));
        let decoder = RowDecoder::new(table);

        let prefix = self.scope_physical_key(&row_prefix(table.id));
        let end = next_prefix(&prefix);
        let max_scan = (join.table_rows / UNORDERED_KEY_SCAN_PART).max(UNORDERED_ZERO_RETRY);

        let mut start_after: Option<Vec<u8>> = None;
        let mut total_scanned = 0usize;
        let mut join_budget_left = join.max_cost(1.0);
        let mut out_cols: Option<Vec<ColumnInfo>> = None;
        let mut out_rows: Vec<Vec<Value>> = Vec::new();
        let mut out_mem = MemoryReservation::new();
        let tracking = memory::is_tracking_active();
        let mut scratch = row_not_loaded(table.id, num_cols);

        loop {
            let need = join.wanted.saturating_sub(out_rows.len());
            if need == 0 {
                return Ok(Some((out_cols.unwrap_or_default(), out_rows)));
            }
            let budget_left = max_scan.saturating_sub(total_scanned);
            if budget_left == 0 || join_budget_left == 0 {
                return Ok(None);
            }
            let want_batch = (need + need / 2 + 8).min(join.wanted.saturating_mul(4).max(32));
            let start_key = match &start_after {
                Some(k) => {
                    let mut next = Vec::with_capacity(k.len() + 1);
                    next.extend_from_slice(k);
                    next.push(0);
                    next
                }
                None => prefix.clone(),
            };
            let range = (Some(start_key.as_slice()), end.as_deref());

            let mut batch_rows: Vec<Vec<Value>> = Vec::with_capacity(want_batch.min(256));
            let mut batch_mem = MemoryReservation::new();
            let mut batch_scanned = 0usize;
            let mut last_key: Option<Vec<u8>> = None;
            let mut hit_stop = false;

            let mut visit = |k: &[u8], raw: &[u8]| -> SqlResult<bool> {
                self.interrupt.tick()?;
                batch_scanned += 1;
                decoder.decode_into_mask(raw, &pred_mask, pred_end, &mut scratch)?;
                let mut passes = key_filter.may_match(&scratch);
                if passes {
                    for p in &own_preds {
                        match p.eval_bool(&scratch) {
                            Ok(true) => {}
                            Ok(false) => {
                                passes = false;
                                break;
                            }
                            Err(e) if e.is_needs_offload() => return Err(e),
                            // Keep row so `WHERE` after join reports any error only if it matches.
                            Err(_) => {}
                        }
                    }
                }
                if passes {
                    let row = match &out_cols_spec {
                        Some(cols) => decoder.decode_columns(raw, cols)?,
                        None => decoder.decode(raw)?,
                    };
                    if tracking {
                        batch_mem.try_grow(memory::estimate_row_bytes(&row))?;
                    }
                    batch_rows.push(row);
                    if batch_rows.len() >= want_batch {
                        last_key = Some(k.to_vec());
                        hit_stop = true;
                        return Ok(false);
                    }
                }
                if batch_scanned >= budget_left {
                    hit_stop = true;
                    return Ok(false);
                }
                Ok(true)
            };

            let source = self.read_source()?;
            source.record_range(range.0, range.1);
            source.for_each_in_range(range, None, &mut visit)?;

            total_scanned += batch_scanned;
            #[cfg(test)]
            subquery::READS.with_borrow_mut(|(rows, _)| *rows += batch_scanned);
            let reached_end = !hit_stop;

            if !batch_rows.is_empty() {
                #[cfg(test)]
                TRIES.with_borrow_mut(|tries| tries.joined.push(batch_rows.len()));
                let budget = ReadBudget(Cell::new(join_budget_left));
                let first = FirstTable {
                    is_sorted: false,
                    rows: Some(FirstRows {
                        rows: (names.clone(), types.clone(), batch_rows),
                        budget: Some(&budget),
                    }),
                    prefetched: None,
                    rotated: None,
                };
                let res = self.exec_select(sel, params, ctes, order_by, limit, None, first)?;
                drop(batch_mem);
                join_budget_left = budget.0.get();
                out_cols = Some(res.0);
                if tracking {
                    let added: usize = res.1.iter().map(|r| memory::estimate_row_bytes(r)).sum();
                    out_mem.try_grow(added)?;
                }
                out_rows.extend(res.1);
                if out_rows.len() >= join.wanted {
                    return Ok(Some((out_cols.unwrap(), out_rows)));
                }
            }

            if reached_end {
                if let Some(cols) = out_cols {
                    return Ok(Some((cols, out_rows)));
                }
                let first = FirstTable {
                    is_sorted: false,
                    rows: Some(FirstRows {
                        rows: (names, types, Vec::new()),
                        budget: None,
                    }),
                    prefetched: None,
                    rotated: None,
                };
                return Ok(Some(
                    self.exec_select(sel, params, ctes, order_by, limit, None, first)?,
                ));
            }
            if total_scanned >= max_scan || last_key.is_none() {
                return Ok(None);
            }
            start_after = last_key;
        }
    }

    /// The first `n` rows of the first table that meet the condition, or a few more, in the order of
    /// the table. Fewer only if there are no others. `None` if it would read more than `max_waste`
    /// others.
    #[allow(clippy::too_many_arguments)]
    fn first_rows(
        &self,
        sel: &SelectStmt,
        join: &OrderedJoin,
        params: &[Value],
        ctes: &CteMap,
        order_by: &[OrderByExpr],
        n: usize,
        max_waste: usize,
    ) -> SqlResult<Option<Relation>> {
        let used = (!self.read_all_columns.get()).then(|| UsedNames::of(sel, order_by, &[]));
        #[cfg(test)]
        let used = used.map(|u| u.without(self.forget_column.as_deref()));
        if join.scan.is_none() {
            let rows = self.scan_in_mode(ScanMode::TableOrder, || {
                self.scan_table_factor(
                    &sel.from[0],
                    used.as_ref(),
                    None,
                    &[],
                    Some(n),
                    params,
                    ctes,
                    None,
                    &[],
                )
            })?;
            self.first_rows_read.set(rows.2.len());
            return Ok(Some(rows));
        }
        let asked = Asked {
            offer: None,
            where_done: Cell::new(false),
            where_resolved: Cell::new(false),
            skip_row_fetch: false,
            select: None,
            is_selected: Cell::new(false),
        };
        let rows = self.scan_in_mode(ScanMode::FirstRows(max_waste), || {
            self.scan_table_factor(
                &sel.from[0],
                used.as_ref(),
                join.condition.as_ref(),
                order_by,
                Some(n),
                params,
                ctes,
                Some(&asked),
                &[],
            )
        })?;
        Ok(asked.where_done.get().then_some(rows))
    }

    /// `known` are more conditions on the first table, which follow from those with a subquery.
    #[allow(clippy::too_many_arguments)]
    fn plan_ordered_join(
        &self,
        sel: &SelectStmt,
        (qual, table): (&str, Arc<TableSchema>),
        known_rows: Option<usize>,
        known: Vec<Expr>,
        params: &[Value],
        ctes: &CteMap,
        order_by: &[OrderByExpr],
        limit: Option<usize>,
        is_rotated: bool,
    ) -> SqlResult<Option<OrderedJoin>> {
        let Some(wanted) = rows_limit(sel, limit).filter(|n| *n > 0) else {
            return Ok(None);
        };
        // For rotated joins, skip large `LIMIT + OFFSET` (`> ROTATED_MAX_WANTED`) upfront:
        // probing thousands of rows through nested index lookups loses to hash join + sort.
        if is_rotated && wanted > ROTATED_MAX_WANTED {
            return Ok(None);
        }
        // RIGHT and FULL joins make up rows for those that are missing on the left.
        let makes_rows = |j: &Join| matches!(j.join_type, JoinType::Right | JoinType::Full);
        if sel.joins.iter().any(makes_rows)
            || table.is_unpopulated_matview()
            // A live query has to know all rows that may belong to its result at a later time.
            || self.is_tracking_reads()
            // With a primary key, `ctid` is the position in a full scan.
            || self.needs_ctid.get()
        {
            return Ok(None);
        }
        let alias = alias_of(&sel.from[0]);
        // Otherwise a name could mean either of them.
        if sel.joins.iter().any(|j| may_be_named(&j.right, qual))
            || !self
                .take_outer_aggregates(Cow::Borrowed(sel), ctes)?
                .1
                .is_empty()
        {
            return Ok(None);
        }
        let mut conjuncts = Vec::new();
        if let Some(wc) = &sel.where_clause {
            split_and_conjuncts(wc, &mut conjuncts);
        }
        let used = vec![false; conjuncts.len()];
        let early = self.early_where(sel, &conjuncts, &self.outer(), params, ctes);
        let names = column_bindings(&table, qual);
        let types = column_types(&table);
        let on_first: Vec<&Expr> = early.on_last(&names, names.len(), &used).collect();
        let on_first_len = on_first.len();
        let keeps_rows = on_first_len == conjuncts.len()
            && sel.joins.iter().all(|j| j.join_type == JoinType::Left);
        let on_first = on_first.into_iter().cloned().chain(known);
        let condition = on_first.fold(None, first_table::and);
        let bound = match &condition {
            Some(c) => {
                let c = self.resolve_condition(c, "WHERE", &names, &types, ctes)?;
                let c = self.condition_for_indexes((&table, qual), &c, params);
                // The scan notes itself what it uses the values for.
                let reads = OuterReads::default();
                let bound = bind_outer_refs(&c, &table, alias, &early.outer, &reads);
                reads.not_used();
                Some(bound)
            }
            None => None,
        };
        let is_ordered = !order_by.is_empty();
        let table_rows = match known_rows {
            Some(r) => r,
            None => self.rough_rows(&table)? as usize,
        };
        if !is_ordered && (table_rows < UNORDERED_MIN_ROWS || wanted >= table_rows / 2) {
            return Ok(None);
        }
        let (scan, found) = if !is_ordered && bound.is_none() {
            (None, table_rows)
        } else {
            let plan = self.with_view(|view| {
                let env = RowEnv::empty(params, &self.branch);
                let stats_lookup = self.stats_lookup();
                let planning = Planning {
                    view,
                    env: &env,
                    interrupt: &self.interrupt,
                    max_lookup_cost: u64::MAX,
                    known_rows: &[],
                    stats: Some(&stats_lookup),
                };
                let (bound, wanted) = (bound.as_ref(), Some(wanted));
                let base = plan_table_scan(&planning, &table, alias, bound, order_by, wanted)?;
                let scan = plan_ordered_scan(
                    Some(&planning),
                    &table,
                    alias,
                    bound,
                    order_by,
                    wanted,
                    &base,
                )?;
                let Some(mut scan) = scan else {
                    return Ok(None);
                };
                scan.may_give_up(usize::MAX);
                if !scan.may_pay_off(view, &table, &env)? {
                    return Ok(None);
                }
                let found = scan.rows_without_limit(view, &table, &env, FAR)?;
                Ok(Some((scan, found)))
            })?;
            let Some((scan, found)) = plan.filter(|(_, found)| *found >= MIN_FOUND) else {
                return Ok(None);
            };
            (Some(scan), found)
        };

        if !self.is_repeatable(sel)? {
            return Ok(None);
        }
        // The usual way reads nothing then.
        if self.is_always_false(&early, ctes)? {
            return Ok(None);
        }
        let rhs_may_filter_first = !sel.joins.is_empty()
            && sel.joins.iter().any(|j| {
                matches!(j.join_type, JoinType::Inner | JoinType::Cross)
                    && (on_first_len < conjuncts.len()
                        || j.on.as_ref().is_some_and(|e| {
                            matches!(
                                e,
                                Expr::Binary {
                                    op: BinaryOp::And,
                                    ..
                                }
                            )
                        }))
            });
        // Or it finds the rows of the first table by the filter of another one.
        let mut max_tries_cost = if is_rotated {
            ROTATED_MAX_TRIES_COST
        } else if is_ordered {
            MAX_TRIES_COST
        } else {
            MAX_TRIES_COST / 5
        };
        if is_ordered
            && !keeps_rows
            && let Some(cost) = self.cost_of_filtered_first(&early, MIN_FOUND as u64, ctes)?
        {
            let cost = cost as usize;
            if cost < MIN_FOUND || (is_rotated && cost < wanted.saturating_mul(32).max(1_000)) {
                return Ok(None);
            }
            // If those are all over the index, this many of its rows have as many of them as wanted.
            let all = if found < FAR { found } else { table_rows };
            let expected = wanted.saturating_mul(all) / cost;
            max_tries_cost = match expected <= cost / 4 {
                true => cost / 2,
                false => cost / TRIES_PART,
            }
            .min(max_tries_cost);
        }

        let mut join = OrderedJoin {
            wanted,
            is_ordered,
            is_rotated,
            rhs_may_filter_first,
            all_joins_have_lookup_key: true,
            scan,
            table_rows,
            found,
            max_tries_cost,
            condition,
            keeps_rows,
        };
        if is_rotated && wanted > join.max_cost(1.0) {
            return Ok(None);
        }
        if !keeps_rows {
            let Some(all_keys) = self.is_cheap_to_repeat(&early, (&table, names), ctes, &join)?
            else {
                return Ok(None);
            };
            // Rotated joins must have an index/PK lookup key into every non-lateral joined table;
            // otherwise each try would repeatedly scan an unindexed joined table.
            if is_rotated && !all_keys {
                return Ok(None);
            }
            join.all_joins_have_lookup_key = all_keys;
        }
        Ok(Some(join))
    }

    /// Does it make no difference how often this part of a query runs? See [`reads_if_repeatable`].
    pub(super) fn is_repeatable(&self, part: &impl serde::Serialize) -> SqlResult<bool> {
        let Some(reads) = reads_if_repeatable(part) else {
            return Ok(false);
        };
        for (schema, name, _) in reads {
            // It may call any function.
            if self.is_view(schema.as_deref(), &name)? {
                return Ok(false);
            }
        }
        Ok(true)
    }

    /// Is there a condition in `WHERE` that is false for all rows?
    pub(super) fn is_always_false(&self, early: &EarlyWhere<'_>, ctes: &CteMap) -> SqlResult<bool> {
        let used = vec![false; early.conjuncts.len()];
        let constant = self.early_filter(early, (&[], &[]), 0, &used, ctes)?;
        let mut any_row = vec![Vec::new()];
        constant.keep_own(&mut any_row, &self.interrupt)?;
        constant.outer_reads.not_used();
        Ok(any_row.is_empty())
    }

    /// Do the joins read only a few rows for a few rows of the first `table`? Returns `Some(true)`
    /// if every non-lateral joined table has a usable lookup key, `Some(false)` if one is small
    /// enough to scan without a lookup key, or `None` if repeating would cost too much.
    fn is_cheap_to_repeat(
        &self,
        early: &EarlyWhere<'_>,
        (table, names): (&TableSchema, Vec<(Option<String>, String)>),
        ctes: &CteMap,
        first: &OrderedJoin,
    ) -> SqlResult<Option<bool>> {
        let max_cost = first.max_cost(1.0) as u64;
        let types = |t: &TableSchema| t.columns.iter().map(|c| c.data_type.clone()).collect();
        let mut left: Vec<Relation> = vec![(names, types(table), Vec::new())];
        if early.sel.joins.iter().any(|j| j.natural) {
            return Ok(None);
        }
        let mut all_have_key = true;
        for join in &early.sel.joins {
            // These run once for each row anyway.
            if is_lateral(&join.right) {
                continue;
            }
            let Some((qual, right)) = self.plain_table(&join.right, ctes)? else {
                return Ok(None);
            };
            let names = column_bindings(&right, qual);
            let conditions = conditions(join, Some(early));
            let has_key = (equal_pairs(&left, &join.using, &conditions, &names).iter()).any(
                |&(t, l, r): &(usize, usize, usize)| {
                    starts_lookup_key(&right, r)
                        && same_kind(&left[t].1[l], &right.columns[r].data_type)
                },
            );
            if !has_key {
                all_have_key = false;
                if self.rough_rows(&right)? / STREAMED_ROWS_PER_LOOKUP > max_cost {
                    return Ok(None);
                }
            }
            left.push((names, types(&right), Vec::new()));
        }
        Ok(Some(all_have_key))
    }

    /// For `EXPLAIN`: how the first table is read, if only its first rows are joined.
    pub(super) fn explain_ordered_join(
        &self,
        sel: &SelectStmt,
        params: &[Value],
        order_by: &[OrderByExpr],
        limit: Option<usize>,
    ) -> SqlResult<Option<String>> {
        self.explain_ordered_join_inner(sel, params, order_by, limit, false)
    }

    pub(super) fn explain_rotated_ordered_join(
        &self,
        sel: &SelectStmt,
        params: &[Value],
        order_by: &[OrderByExpr],
        limit: Option<usize>,
    ) -> SqlResult<Option<String>> {
        self.explain_ordered_join_inner(sel, params, order_by, limit, true)
    }

    fn explain_ordered_join_inner(
        &self,
        sel: &SelectStmt,
        params: &[Value],
        order_by: &[OrderByExpr],
        limit: Option<usize>,
        is_rotated: bool,
    ) -> SqlResult<Option<String>> {
        let ctes = CteMap::new();
        // Only running the subquery can tell.
        if has_list(sel) {
            return Ok(None);
        }
        let Some((qual, table, known_rows)) =
            self.sorted_first_table(sel, &ctes, order_by, limit)?
        else {
            return Ok(None);
        };
        let sel = self.with_enum_order(sel, params, &ctes)?;
        let sel = &*sel;
        let first = (qual.as_str(), table);
        // The values are not known, but which conditions get one is.
        if (self.known_conditions(sel, &first, params, &ctes, false)?).is_none() {
            return Ok(None);
        }
        let table_name = first.1.name.clone();
        let join = self.plan_ordered_join(
            sel,
            first,
            known_rows,
            Vec::new(),
            params,
            &ctes,
            order_by,
            limit,
            is_rotated,
        )?;
        let Some(join) = join else {
            return Ok(None);
        };
        Ok(Some(match join.scan {
            Some(scan) => scan.describe(),
            None => format!("SeqScan on {table_name} (LIMIT pushdown={})", join.wanted),
        }))
    }
}

/// Does a query on one table have a condition `IN (SELECT ..)` or `= ANY (SELECT ..)`? That may tell
/// the keys of its rows.
fn has_list(sel: &SelectStmt) -> bool {
    let mut conjuncts = Vec::new();
    if let Some(wc) = sel.where_clause.as_ref().filter(|_| sel.joins.is_empty()) {
        split_and_conjuncts(wc, &mut conjuncts);
    }
    conjuncts.iter().any(|c| list_query(c).is_some())
}

fn alias_of(tf: &TableFactor) -> Option<&str> {
    match tf {
        TableFactor::Table { alias, .. } => alias.as_deref(),
        _ => None,
    }
}

#[cfg(test)]
#[derive(Default)]
struct Tries {
    /// How many rows of the first table each of them joined.
    joined: Vec<usize>,
    /// What was read, as in [`subquery::READS`], when the usual way took over.
    gave_up: (usize, Vec<u32>),
    /// How often a query ran again as it is written, because its changed form failed.
    as_written: usize,
}

#[cfg(test)]
pub(super) fn count_as_written() {
    TRIES.with_borrow_mut(|tries| tries.as_written += 1);
}

#[cfg(test)]
thread_local! {
    static TRIES: RefCell<Tries> = RefCell::default();
}

#[cfg(test)]
mod tests {
    use super::*;
    use kvist_store::{SimIo, StoreConfig, SystemClock};

    fn session(setup: &str) -> Session {
        let store = KvistStore::open_with_io(
            Arc::new(SimIo::new()),
            Arc::new(SimIo::new()),
            Arc::new(SystemClock),
            StoreConfig::default(),
        )
        .unwrap();
        let mut s = Session::new(store, "main");
        s.execute_sql(setup).unwrap();
        s
    }

    fn run(s: &mut Session, sql: &str) -> Tries {
        TRIES.take();
        subquery::READS.take();
        s.execute_sql(sql).unwrap_or_else(|e| panic!("{sql}: {e}"));
        TRIES.take()
    }

    #[test]
    fn only_a_few_rows_are_joined() {
        // The newest 50 orders have no user, and every 10th has a tag. Tag 7 is only on old orders.
        let mut s = session(
            "CREATE TABLE users (id INT PRIMARY KEY, name TEXT);
             CREATE TABLE orders (id INT8 PRIMARY KEY, user_id INT, org INT, at INT8);
             CREATE TABLE tags (order_id INT8, tag INT, PRIMARY KEY (order_id, tag));
             INSERT INTO users SELECT i, 'user ' || i FROM generate_series(1, 5000) i;
             INSERT INTO orders SELECT i, CASE WHEN i <= 19950 THEN 1 + i % 5000 END, i % 100, i
                 FROM generate_series(1, 20000) i;
             INSERT INTO tags SELECT i, 1 FROM generate_series(10, 20000, 10) i;
             CREATE INDEX ON orders (at); CREATE INDEX ON orders (org, at)",
        );
        for begin in ["", "BEGIN ISOLATION LEVEL SERIALIZABLE"] {
            s.execute_sql(begin).unwrap();
            for (sql, joined, reads) in [
                ("LEFT JOIN users u ON u.id = o.user_id", &[20][..], 60),
                (
                    "LEFT JOIN users u ON u.id = o.user_id WHERE o.org = 7",
                    &[20],
                    60,
                ),
                // More rows of the second table are no reason to go on.
                (
                    "LEFT JOIN orders p ON p.org = o.org AND p.id < 200",
                    &[20],
                    5_000,
                ),
                (
                    "LEFT JOIN LATERAL (SELECT count(*) FROM tags t WHERE t.order_id = o.id) l ON true",
                    &[20],
                    100,
                ),
                ("JOIN users u ON u.id = o.user_id", &[20, 160], 600),
                ("JOIN tags t ON t.order_id = o.id", &[20, 301], 1_500),
                (", tags t WHERE t.order_id = o.id", &[20, 301], 1_500),
                // The usual way reads nothing.
                ("LEFT JOIN users u ON u.id = o.user_id WHERE 1 = 0", &[], 0),
            ] {
                let sql = format!("SELECT * FROM orders o {sql} ORDER BY o.at DESC LIMIT 20");
                let keys = |s: &Session| s.tx.as_ref().map_or(0, |tx| tx.read_keys.take().len());
                keys(&s);
                assert_eq!(run(&mut s, &sql).joined, joined, "{sql}");
                let keys = keys(&s);
                assert!(keys <= reads, "{sql} read {keys} rows");
            }
        }
    }

    /// A view with joins only runs as it is written if its joins fail without it, but not after a
    /// timeout. Its joins then keep the order of the first table, but not those of a later query.
    #[test]
    fn a_view_runs_as_written_after_an_error() {
        let mut s = session(
            "CREATE TABLE users (id INT PRIMARY KEY, name TEXT);
             CREATE TABLE orders (id INT8 PRIMARY KEY, user_id INT, at INT8);
             INSERT INTO users SELECT i, 'user ' || i FROM generate_series(1, 500) i;
             INSERT INTO orders SELECT i, 1 + i % 500, i FROM generate_series(1, 5000) i;
             CREATE INDEX ON orders (at);
             CREATE VIEW list AS SELECT o.id, o.at, 10 / (o.id - 9) AS n, u.name
                 FROM orders o JOIN users u ON u.id = o.user_id;
             UPDATE orders SET user_id = NULL WHERE id = 13;
             CREATE VIEW joined AS SELECT o.id, o.at, u.name FROM orders o JOIN users u ON u.id = o.user_id;
             CREATE VIEW names AS SELECT id, at, name FROM joined WHERE id > 0",
        );
        let cross =
            "SELECT o.id, o.at, p.id AS other FROM orders o JOIN orders p ON p.at <> o.at + 1";
        for (sql, code, as_written) in [
            ("SELECT id FROM names ORDER BY at DESC LIMIT 20", "", 0),
            // These join all rows.
            (
                "SELECT id FROM names WHERE name = 'x' ORDER BY at LIMIT 20",
                "",
                0,
            ),
            ("SELECT id FROM names ORDER BY at LIMIT 4000", "", 0),
            // The order 13 has no user, so nothing divides by zero in the view as it is written.
            (
                "SELECT id FROM names WHERE 10 / (id - 13) >= 0 ORDER BY at LIMIT 4000",
                "",
                1,
            ),
            // The order 9 fails, inside of the view or in the condition on it.
            ("SELECT * FROM list ORDER BY at LIMIT 4000", "22012", 1),
            (
                "SELECT id FROM names WHERE 1 / (id - 7) = 5 ORDER BY at LIMIT 20",
                "22012",
                1,
            ),
            (
                &format!("SELECT id FROM ({cross}) x WHERE id + other < 0 ORDER BY at LIMIT 20"),
                "57014",
                0,
            ),
        ] {
            s.execute_sql("SET statement_timeout = '4s'").unwrap();
            TRIES.take();
            let done = s.execute_sql(sql);
            assert_eq!(TRIES.take().as_written, as_written, "{sql}");
            let found = done.as_ref().map_or_else(|e| e.sqlstate(), |_| "");
            assert_eq!(found, code, "{sql}");
            assert!(!s.keep_table_order.get(), "{sql}");
        }
    }

    /// The filter of another table finds the rows as well. With only a few of them, that is faster.
    #[test]
    fn the_index_is_used_if_the_filter_finds_many_rows() {
        let mut s = session(
            "CREATE TABLE users (id INT PRIMARY KEY, email TEXT UNIQUE);
             CREATE TABLE orders (id INT8 PRIMARY KEY, user_id INT, at INT8);
             INSERT INTO users SELECT i, 'u' || i FROM generate_series(1, 5000) i;
             INSERT INTO orders SELECT i, CASE WHEN i % 66 = 60 THEN 1 ELSE 2 + i % 4000 END, i
                 FROM generate_series(1, 20000) i;
             CREATE INDEX ON orders (at); CREATE INDEX ON orders (user_id)",
        );
        for (user, is_tried) in [(1, true), (7, false)] {
            let sql = format!(
                "SELECT * FROM orders o JOIN users u ON u.id = o.user_id WHERE u.email = 'u{user}'
                 ORDER BY o.at DESC LIMIT 1"
            );
            let tries = run(&mut s, &sql);
            assert_eq!(
                !tries.joined.is_empty(),
                is_tried,
                "{sql}: {:?}",
                tries.joined
            );
            if is_tried {
                assert_eq!(tries.gave_up.0, 0, "it gave up: {sql}");
            }
        }
    }

    /// Tries that do not find enough read only a small part of what the whole join reads.
    #[test]
    fn giving_up_is_cheap() {
        let mut s = session(
            "CREATE TABLE orders (id INT8 PRIMARY KEY, org INT, at INT8, n INT8);
             CREATE TABLE few (id INT8 PRIMARY KEY, org INT, at INT8);
             CREATE TABLE tags (order_id INT8, tag INT, PRIMARY KEY (order_id, tag));
             CREATE TABLE events (id INT8 PRIMARY KEY, org INT, kind TEXT);
             INSERT INTO orders SELECT i, i % 100, i, i % 9 FROM generate_series(1, 20000) i;
             INSERT INTO few SELECT i, i % 100, i FROM generate_series(1, 2000) i;
             INSERT INTO tags SELECT i, 1 FROM generate_series(1, 20000) i;
             INSERT INTO tags VALUES (19800, 8);
             INSERT INTO events SELECT i, i % 100, 'click' FROM generate_series(1, 20000) i;
             CREATE INDEX ON orders (at); CREATE INDEX ON orders (org, at); CREATE INDEX ON few (at);
             CREATE INDEX ON events (org)",
        );
        for (sql, joined, max_rows, scans) in [
            // Nothing matches.
            (
                "orders o JOIN tags t ON t.order_id = o.id WHERE t.tag = 7",
                &[20, 160][..],
                551,
                0,
            ),
            // A filter keeps one of 9 rows, and one of the first 160 of those has a match.
            (
                "orders o JOIN tags t ON t.order_id = o.id AND t.tag = 8 WHERE o.n = 0",
                &[20],
                214,
                0,
            ),
            // No row passes the filter.
            (
                "orders o LEFT JOIN tags t ON t.order_id = o.id WHERE o.n = 10",
                &[],
                192,
                0,
            ),
            // The usual way reads only the 200 rows of the organization.
            (
                "orders o JOIN tags t ON t.order_id = o.id AND t.tag = 7 WHERE o.org = 7",
                &[20],
                45,
                0,
            ),
            // Each organization has many events, so all of them would be read for each try.
            (
                "few o JOIN events e ON e.org = o.org WHERE e.kind = 'none'",
                &[20],
                20,
                0,
            ),
        ] {
            let sql = format!("SELECT * FROM {sql} ORDER BY o.at DESC LIMIT 20");
            let tries = run(&mut s, &sql);
            assert_eq!(tries.joined, joined, "{sql}");
            let (rows, tables) = tries.gave_up;
            assert!((1..=max_rows).contains(&rows), "{sql} read {rows} rows");
            assert_eq!(tables.len(), scans, "{sql} scanned {tables:?}");
        }
    }

    /// Rows that have to pass a subquery in `WHERE` are tried in the same way.
    #[test]
    fn a_subquery_runs_for_a_few_rows() {
        let mut s = session(
            "CREATE TABLE orders (id INT8 PRIMARY KEY, at INT8);
             CREATE TABLE tags (order_id INT8, tag INT, PRIMARY KEY (order_id, tag));
             CREATE TABLE notes (order_id INT8, kind INT);
             INSERT INTO orders SELECT i, i FROM generate_series(1, 20000) i;
             INSERT INTO tags SELECT i, 1 FROM generate_series(10, 20000, 10) i;
             INSERT INTO tags SELECT i, 7 FROM generate_series(1, 100) i;
             INSERT INTO notes SELECT i, i % 2 FROM generate_series(1, 20000) i;
             CREATE INDEX ON orders (at)",
        );
        let mut read = |filter: &str, limit: usize| {
            let sql =
                format!("SELECT * FROM orders o WHERE {filter} ORDER BY o.at DESC LIMIT {limit}");
            let tries = run(&mut s, &sql);
            let (rows, tables) = subquery::READS.take();
            let (tried_rows, tried_tables) = tries.gave_up;
            (
                tries.joined,
                rows + tried_rows,
                tables.len() + tried_tables.len(),
            )
        };
        let of_order = "WHERE t.order_id = o.id";
        for (filter, joined, max_rows) in [
            (
                format!("EXISTS (SELECT 1 FROM tags t {of_order})"),
                &[20, 301][..],
                1_000,
            ),
            (
                format!("NOT EXISTS (SELECT 1 FROM tags t {of_order} AND t.tag = 7)"),
                &[20],
                100,
            ),
            (
                format!("(SELECT count(*) FROM tags t {of_order}) = 0"),
                &[20, 34],
                200,
            ),
            // The value of the subquery is where the first try starts.
            (
                format!("o.at <= (SELECT 15000) AND EXISTS (SELECT 1 FROM tags t {of_order})"),
                &[20, 301],
                1_000,
            ),
            // The scan stops by itself.
            ("o.at <= (SELECT 10000)".into(), &[], 100),
            ("o.at <= (SELECT 10000) AND o.id > 5".into(), &[], 100),
            // None of the last ones has it.
            (
                format!("EXISTS (SELECT 1 FROM tags t {of_order} AND t.tag = 7)"),
                &[20, 160],
                usize::MAX,
            ),
        ] {
            let (tried, rows, _) = read(&filter, 20);
            assert_eq!(tried, joined, "{filter}");
            assert!(rows <= max_rows, "{filter} read {rows} rows");
        }
        // No index finds the notes. What the tries learned about them is not read again: with no note
        // of kind 3, there is no order to look for.
        for (kind, joined) in [(1, &[20, 61][..]), (3, &[20])] {
            let filter = format!(
                "EXISTS (SELECT 1 FROM notes n WHERE n.order_id = o.id AND n.kind = {kind})"
            );
            let (tried, _, scans) = read(&filter, 20);
            assert_eq!(tried, joined, "{filter}");
            let (tried, _, usual) = read(&filter, 1_000_000);
            assert!(tried.is_empty());
            // One is for the orders.
            assert!(scans <= usual, "{filter}: {scans} scans, not {usual}");
        }
        // The list of `IN` is made once, whoever needs it first.
        for (list, joined, max_scans) in [
            // It is short, so its values find the orders.
            ("order_id FROM notes WHERE order_id < 10", &[][..], 1),
            // It is too long for that, and the first try is enough.
            ("order_id FROM notes", &[20], 1),
            // Nothing matches, so the orders are scanned too.
            ("order_id + 100000 FROM notes", &[20, 160], 2),
        ] {
            let (tried, _, scans) = read(&format!("o.id IN (SELECT {list})"), 20);
            assert_eq!(tried, joined, "{list}");
            assert_eq!(scans, max_scans, "{list}");
        }
    }

    /// The keys of an `EXISTS` find the rows, unless the next try is cheaper.
    #[test]
    fn a_page_takes_the_cheaper_of_keys_and_tries() {
        let mut s = session(
            "CREATE TABLE orders (id INT8 PRIMARY KEY, at INT8, org INT8);
             INSERT INTO orders SELECT i, i, i % 10 FROM generate_series(1, 20000) i;
             CREATE INDEX ON orders (at); CREATE INDEX ON orders (org);
             CREATE TABLE members (org INT8, person INT8);
             INSERT INTO members VALUES (1, 7), (4, 7);
             CREATE TABLE marks (order_id INT8, kind INT);
             INSERT INTO marks SELECT i, i / 100 FROM generate_series(0, 9999) i;
             CREATE INDEX ON marks (kind); CREATE INDEX ON marks (order_id)",
        );
        for (subquery, joined, max_rows) in [
            // Two keys, but 4,000 orders.
            (
                "members m WHERE m.org = o.org AND m.person = 7",
                &[20, 151][..],
                400,
            ),
            // None of the last orders has it, but 100 others.
            (
                "marks m WHERE m.order_id = o.id AND m.kind = 7",
                &[20],
                1_000,
            ),
        ] {
            subquery::READS.take();
            let sql = format!(
                "SELECT * FROM orders o WHERE EXISTS (SELECT 1 FROM {subquery})
                 ORDER BY o.at DESC LIMIT 20"
            );
            let tries = run(&mut s, &sql);
            assert_eq!(tries.joined, joined, "{subquery}");
            let rows = subquery::READS.take().0 + tries.gave_up.0;
            assert!(rows <= max_rows, "{subquery}: read {rows} rows");
        }
    }

    #[test]
    fn ordered_join_respects_enum_order() {
        // Enum order: 'vip' < 'pro' < 'free' (opposite of lexicographical text order!).
        // Row 1 is 'vip', rows 2..=3000 are 'pro': text `o.t <= 'pro'` skips row 1 ('vip') and
        // returns 20 'pro' rows (ids 2..=21), which all pass enum `o.t <= 'pro'` in exec_select,
        // silently dropping row 1 if `with_enum_order` hasn't rewritten `o.t <= 'pro'` first!
        let mut s = session(
            "CREATE TYPE tier AS ENUM ('vip', 'pro', 'free');
             CREATE TABLE users (id INT PRIMARY KEY, t tier);
             INSERT INTO users SELECT i,
                 CASE WHEN i = 1 THEN 'vip'::tier ELSE 'pro'::tier END
             FROM generate_series(1, 300) i;
             CREATE TABLE orders (id INT PRIMARY KEY, user_id INT, t tier);
             INSERT INTO orders SELECT i, 1 + ((i - 1) % 300),
                 CASE WHEN i = 1 THEN 'vip'::tier ELSE 'pro'::tier END
             FROM generate_series(1, 3000) i;
             CREATE INDEX ON orders (t);
             CREATE INDEX ON orders (user_id);",
        );
        for sql in [
            "SELECT o.id, o.t FROM orders o JOIN users u ON u.id = o.user_id WHERE o.t <= 'pro' ORDER BY o.id LIMIT 20",
            "SELECT o.id, o.t FROM orders o JOIN users u ON u.id = o.user_id WHERE o.t < 'pro' ORDER BY o.id LIMIT 20",
            "SELECT o.id, o.t FROM orders o JOIN users u ON u.id = o.user_id WHERE o.t >= 'pro' ORDER BY o.id LIMIT 20",
            "SELECT o.id, o.t FROM orders o JOIN users u ON u.id = o.user_id WHERE o.t > 'vip' ORDER BY o.id LIMIT 20",
            "SELECT o.id, o.t FROM orders o LEFT JOIN users u ON u.id = o.user_id WHERE o.t <= 'pro' ORDER BY o.id LIMIT 20",
            "SELECT o.id, o.t FROM orders o WHERE o.t <= 'pro' AND EXISTS (SELECT 1 FROM users u WHERE u.id = o.user_id) ORDER BY o.id LIMIT 20",
            "SELECT o.id, o.t FROM orders o WHERE EXISTS (SELECT 1 FROM users u WHERE u.id = o.user_id AND u.t <= 'pro') ORDER BY o.id LIMIT 20",
            "SELECT o.id, o.t FROM orders o JOIN users u ON u.id = o.user_id WHERE o.t BETWEEN 'vip' AND 'pro' ORDER BY o.id LIMIT 20",
            "SELECT o.id, o.t FROM orders o JOIN users u ON u.id = o.user_id WHERE o.t IN ('vip', 'pro') ORDER BY o.id LIMIT 20",
            "SELECT o.id, u.t FROM orders o JOIN users u ON u.id = o.user_id WHERE u.t <= 'pro' ORDER BY o.id LIMIT 20",
            "SELECT o.id, u.t FROM orders o JOIN users u ON u.id = o.user_id WHERE u.t < 'pro' ORDER BY o.id LIMIT 20",
            "SELECT o.id, o.t FROM orders o JOIN users u ON u.id = o.user_id ORDER BY o.t, o.id LIMIT 20",
        ] {
            let got = s.execute_sql(sql).unwrap()[0].rows.clone();
            let full_sql = sql.strip_suffix(" LIMIT 20").unwrap();
            let full = s.execute_sql(full_sql).unwrap()[0].rows.clone();
            let want = full[..full.len().min(20)].to_vec();
            assert_eq!(got, want, "wrong rows for: {sql}");
        }
    }

    /// Unordered `LIMIT` on `INNER`/`LEFT` joins, two joins, and `EXISTS` reads only the first
    /// rows of the driving table, skips small tables and filterless `LEFT JOIN`, and bails out
    /// cheaply on 0-match / rare / end-of-table shapes.
    #[test]
    fn unordered_join_and_exists_limit_uses_first_rows_and_falls_back_cheaply() {
        let mut s = session(
            "CREATE TABLE shops (id INT PRIMARY KEY, name TEXT);
             INSERT INTO shops SELECT i, 'sh' || i FROM generate_series(1, 500) i;
             CREATE TABLE users (id INT PRIMARY KEY, name TEXT, tier TEXT);
             INSERT INTO users SELECT i, 'u' || i, CASE WHEN i % 10 = 0 THEN 'pro' ELSE 'free' END
             FROM generate_series(1, 2000) i;
             CREATE TABLE orders (id INT PRIMARY KEY, user_id INT, shop_id INT, status TEXT, v INT);
             INSERT INTO orders SELECT
                 i,
                 1 + (i % 2000),
                 1 + (i % 500),
                 CASE WHEN i % 2 = 0 THEN 'paid' ELSE 'open' END,
                 CASE WHEN i > 11950 THEN 999 ELSE i % 50 END
             FROM generate_series(1, 12000) i;
             CREATE INDEX ON orders (user_id);
             CREATE TABLE tiny_l (id INT PRIMARY KEY, k INT);
             INSERT INTO tiny_l SELECT i, 1 + (i % 100) FROM generate_series(1, 500) i;
             CREATE TABLE tiny_r (id INT PRIMARY KEY, v INT);
             INSERT INTO tiny_r SELECT i, i FROM generate_series(1, 100) i;",
        );
        let run_raw = |s: &mut Session, sql: &str| {
            TRIES.take();
            subquery::READS.take();
            let res = s.execute_sql(sql).unwrap().pop().unwrap();
            (res.rows, TRIES.take(), subquery::READS.take())
        };

        // Fast paths: INNER, INNER+OFFSET, INNER+WHERE drv/rhs, LEFT+WHERE rhs, two joins, EXISTS.
        for (sql, want_len, max_reads) in [
            (
                "SELECT o.id, u.name FROM orders o JOIN users u ON u.id = o.user_id LIMIT 20",
                20,
                300,
            ),
            (
                "SELECT o.id, u.name FROM orders o JOIN users u ON u.id = o.user_id LIMIT 20 OFFSET 200",
                20,
                1_000,
            ),
            (
                "SELECT o.id, u.name FROM orders o JOIN users u ON u.id = o.user_id WHERE o.status = 'paid' LIMIT 20",
                20,
                400,
            ),
            (
                "SELECT o.id, u.name FROM orders o JOIN users u ON u.id = o.user_id WHERE u.tier = 'pro' LIMIT 20",
                20,
                1_200,
            ),
            (
                "SELECT o.id, u.name FROM orders o LEFT JOIN users u ON u.id = o.user_id WHERE u.tier IS NULL OR u.tier = 'pro' LIMIT 20",
                20,
                1_200,
            ),
            (
                "SELECT o.id, u.name, sh.name FROM orders o JOIN users u ON u.id = o.user_id JOIN shops sh ON sh.id = o.shop_id LIMIT 20",
                20,
                400,
            ),
            (
                "SELECT o.id FROM orders o WHERE EXISTS (SELECT 1 FROM users u WHERE u.id = o.user_id AND u.tier = 'pro') LIMIT 20",
                20,
                1_500,
            ),
        ] {
            let (rows, tries, reads) = run_raw(&mut s, sql);
            assert_eq!(rows.len(), want_len, "{sql}");
            assert!(!tries.joined.is_empty(), "expected unordered tries: {sql}");
            assert!(
                reads.0 <= max_reads,
                "{sql}: read {} rows (max {max_reads})",
                reads.0
            );
        }

        // Filterless LEFT JOIN .. LIMIT and small tables (< 1,000 rows) skip `ordered_join`.
        for sql in [
            "SELECT o.id, u.name FROM orders o LEFT JOIN users u ON u.id = o.user_id LIMIT 20",
            "SELECT l.id, r.v FROM tiny_l l JOIN tiny_r r ON r.id = l.k LIMIT 20",
        ] {
            let (rows, tries, _) = run_raw(&mut s, sql);
            assert_eq!(rows.len(), 20, "{sql}");
            assert!(tries.joined.is_empty(), "should skip ordered_join: {sql}");
        }

        // Cheap fallback on 0 matches and matches only at the end of the table.
        for (sql, want_len, max_gave_up) in [
            (
                "SELECT o.id, u.name FROM orders o JOIN users u ON u.id = o.user_id WHERE u.tier = 'none' LIMIT 20",
                0,
                200,
            ),
            (
                "SELECT o.id, u.name FROM orders o JOIN users u ON u.id = o.user_id WHERE o.v = 999 LIMIT 20",
                20,
                2_200,
            ),
            (
                "SELECT o.id FROM orders o WHERE EXISTS (SELECT 1 FROM users u WHERE u.id = o.user_id AND u.tier = 'none') LIMIT 20",
                0,
                200,
            ),
        ] {
            let (rows, tries, _) = run_raw(&mut s, sql);
            assert_eq!(rows.len(), want_len, "{sql}");
            assert!(
                tries.gave_up.0 <= max_gave_up,
                "{sql}: threw away {} rows (max {max_gave_up})",
                tries.gave_up.0
            );
        }
    }

    /// Edge cases for unordered `LIMIT`: `LIMIT 0`/`NULL`/`$1` prepared, `FETCH FIRST .. WITH TIES`,
    /// `DISTINCT`/aggregates/windows/SRFs, volatile functions (`nextval`, `random`), `FOR UPDATE` /
    /// `SKIP LOCKED`, subquery/CTE/view/`LATERAL`/`INSERT .. SELECT`, and errors past the limit.
    #[test]
    fn unordered_limit_edge_cases_and_safety() {
        let mut s = session(
            "CREATE SEQUENCE s_seq;
             CREATE TABLE u (id INT PRIMARY KEY, name TEXT, tier TEXT);
             INSERT INTO u SELECT i, 'u' || i, CASE WHEN i % 10 = 0 THEN 'pro' ELSE 'free' END
             FROM generate_series(1, 2000) i;
             CREATE TABLE o (id INT PRIMARY KEY, user_id INT, v INT);
             INSERT INTO o SELECT i, 1 + (i % 2000), i % 100 FROM generate_series(1, 5000) i;
             CREATE VIEW v_join AS SELECT o.id, u.name FROM o JOIN u ON u.id = o.user_id;
             CREATE TABLE sink (id INT, name TEXT);",
        );

        // LIMIT 0 and LIMIT NULL.
        assert_eq!(
            s.execute_sql("SELECT o.id, u.name FROM o JOIN u ON u.id = o.user_id LIMIT 0")
                .unwrap()[0]
                .rows
                .len(),
            0
        );
        assert_eq!(
            s.execute_sql("SELECT o.id, u.name FROM o JOIN u ON u.id = o.user_id LIMIT NULL")
                .unwrap()[0]
                .rows
                .len(),
            5000
        );

        // Parameterized `LIMIT $1` reused across different parameter values (including 0 and NULL).
        let param_stmt = crate::parser::parse_one(
            "SELECT o.id, u.name FROM o JOIN u ON u.id = o.user_id LIMIT $1",
        )
        .unwrap();
        for (arg, want) in [
            (Value::Int64(5), 5),
            (Value::Int64(75), 75),
            (Value::Int64(0), 0),
            (Value::Null, 5000),
        ] {
            let res = s
                .execute_stmt(&param_stmt, std::slice::from_ref(&arg))
                .unwrap();
            assert_eq!(res.rows.len(), want, "LIMIT $1 = {arg:?}");
        }

        // FETCH FIRST .. ONLY works; FETCH FIRST .. WITH TIES must fail (never silently truncate).
        assert_eq!(
            s.execute_sql(
                "SELECT o.id, u.name FROM o JOIN u ON u.id = o.user_id FETCH FIRST 7 ROWS ONLY"
            )
            .unwrap()[0]
                .rows
                .len(),
            7
        );
        assert!(
            s.execute_sql(
                "SELECT o.id, u.name FROM o JOIN u ON u.id = o.user_id FETCH FIRST 7 ROWS WITH TIES"
            )
            .is_err()
        );

        // DISTINCT, aggregates, window functions, and SRFs must never take unordered first-rows.
        for sql in [
            "SELECT DISTINCT u.tier FROM o JOIN u ON u.id = o.user_id LIMIT 2",
            "SELECT u.tier, count(*) FROM o JOIN u ON u.id = o.user_id GROUP BY u.tier LIMIT 1",
            "SELECT o.id, row_number() OVER () FROM o JOIN u ON u.id = o.user_id LIMIT 10",
            "SELECT o.id, generate_series(1, 2) FROM o JOIN u ON u.id = o.user_id LIMIT 10",
        ] {
            TRIES.take();
            let rows = &s.execute_sql(sql).unwrap()[0].rows;
            assert!(TRIES.take().joined.is_empty(), "{sql}");
            assert!(!rows.is_empty(), "{sql}");
        }

        // Volatile functions (`nextval`, `random`) must not run through multi-try retries.
        for sql in [
            "SELECT nextval('s_seq'), o.id FROM o JOIN u ON u.id = o.user_id WHERE u.tier = 'pro' LIMIT 5",
            "SELECT o.id FROM o JOIN u ON u.id = o.user_id WHERE u.tier = 'pro' AND nextval('s_seq') > 0 LIMIT 5",
            "SELECT random(), o.id FROM o JOIN u ON u.id = o.user_id WHERE u.tier = 'pro' LIMIT 5",
        ] {
            TRIES.take();
            let rows = &s.execute_sql(sql).unwrap()[0].rows;
            assert!(TRIES.take().joined.is_empty(), "volatile must skip: {sql}");
            assert_eq!(rows.len(), 5, "{sql}");
        }

        // FOR UPDATE / SKIP LOCKED, subquery, CTE, view, LATERAL, and INSERT .. SELECT.
        for (sql, want) in [
            (
                "SELECT o.id, u.name FROM o JOIN u ON u.id = o.user_id LIMIT 10 FOR UPDATE",
                10,
            ),
            (
                "SELECT o.id, u.name FROM o JOIN u ON u.id = o.user_id LIMIT 10 FOR UPDATE SKIP LOCKED",
                10,
            ),
            (
                "SELECT * FROM (SELECT o.id, u.name FROM o JOIN u ON u.id = o.user_id LIMIT 12) sub",
                12,
            ),
            (
                "WITH c AS (SELECT o.id, u.name FROM o JOIN u ON u.id = o.user_id LIMIT 15) SELECT * FROM c",
                15,
            ),
            ("SELECT * FROM v_join LIMIT 11", 11),
            (
                "SELECT o.id, x.name FROM o CROSS JOIN LATERAL (SELECT u.name FROM u WHERE u.id = o.user_id) x LIMIT 13",
                13,
            ),
        ] {
            let rows = &s.execute_sql(sql).unwrap()[0].rows;
            assert_eq!(rows.len(), want, "{sql}");
        }
        s.execute_sql(
            "INSERT INTO sink SELECT o.id, u.name FROM o JOIN u ON u.id = o.user_id LIMIT 17",
        )
        .unwrap();
        assert_eq!(
            s.execute_sql("SELECT count(*) FROM sink").unwrap()[0].rows[0][0],
            Value::Int64(17)
        );

        // An error on a row filtered out by the join does not fail when the usual way skips it.
        let ok = s
            .execute_sql(
                "SELECT o.id, 1 / (o.id - 1) FROM o JOIN u ON u.id = o.user_id AND o.id > 1 LIMIT 5",
            )
            .unwrap();
        assert_eq!(ok[0].rows.len(), 5);
    }

    /// `SERIALIZABLE` and live queries skip unordered first-rows so concurrent writes conflict,
    /// and differential checks verify multiset containment across NULLs, duplicates, open-tx
    /// uncommitted writes, and row-level security.
    #[test]
    fn unordered_limit_serializable_conflicts_and_differential_with_rls_and_tx() {
        let mut a = session(
            "CREATE TABLE u (id INT PRIMARY KEY, k INT, name TEXT, tenant INT);
             INSERT INTO u SELECT i, CASE WHEN i % 13 = 0 THEN NULL ELSE i % 300 END, 'u' || i, i % 3
             FROM generate_series(1, 1500) i;
             CREATE INDEX ON u (k);
             CREATE TABLE o (id INT PRIMARY KEY, k INT, tenant INT, v INT);
             INSERT INTO o SELECT i, CASE WHEN i % 17 = 0 THEN NULL ELSE i % 300 END, i % 3, i % 50
             FROM generate_series(1, 4000) i;",
        );
        let mut b = Session::new(a.store().clone(), "main");

        // 1. Live query (`track_reads`) skips unordered tries.
        a.execute_sql("SET kvist.track_reads = on").unwrap();
        TRIES.take();
        let _ = a
            .execute_sql("SELECT o.id, u.name FROM o JOIN u ON u.k = o.k LIMIT 20")
            .unwrap();
        assert!(TRIES.take().joined.is_empty());
        a.execute_sql("SET kvist.track_reads = off").unwrap();

        // 2. `SERIALIZABLE` skips unordered tries and detects a concurrent write at the far end.
        let sql_ser = "SELECT o.id, u.name FROM o JOIN u ON u.id = o.k LIMIT 20";
        a.execute_sql("BEGIN ISOLATION LEVEL SERIALIZABLE").unwrap();
        b.execute_sql("BEGIN ISOLATION LEVEL SERIALIZABLE").unwrap();
        TRIES.take();
        let _ = a.execute_sql(sql_ser).unwrap();
        assert!(TRIES.take().joined.is_empty());
        let _ = b.execute_sql(sql_ser).unwrap();
        // Both write far past row 20 (ids 99991 / 99992): second commit must fail with 40001.
        a.execute_sql("INSERT INTO o VALUES (99991, 10, 0, 1); COMMIT")
            .unwrap();
        b.execute_sql("INSERT INTO o VALUES (99992, 10, 0, 2)")
            .unwrap();
        assert_eq!(b.execute_sql("COMMIT").unwrap_err().sqlstate(), "40001");
        b.execute_sql("ROLLBACK").unwrap();

        // 3. Differential multiset check: returned rows are a valid multiset subset of the full
        // query with exact expected length (with NULLs, duplicates, open-tx writes, and RLS).
        let check_subset = |s: &mut Session, base_sql: &str, lim: usize, off: usize| {
            let full = &s.execute_sql(base_sql).unwrap()[0].rows;
            let mut counts: HashMap<Vec<String>, usize> = HashMap::new();
            for r in full {
                let k: Vec<String> = r.iter().map(Value::to_pg_text).collect();
                *counts.entry(k).or_insert(0) += 1;
            }
            let limited_sql = if off > 0 {
                format!("{base_sql} LIMIT {lim} OFFSET {off}")
            } else {
                format!("{base_sql} LIMIT {lim}")
            };
            let got = &s.execute_sql(&limited_sql).unwrap()[0].rows;
            let want_len = full.len().saturating_sub(off).min(lim);
            assert_eq!(got.len(), want_len, "{limited_sql}");
            for r in got {
                let k: Vec<String> = r.iter().map(Value::to_pg_text).collect();
                let c = counts
                    .get_mut(&k)
                    .unwrap_or_else(|| panic!("row not in full result: {k:?} for {limited_sql}"));
                assert!(*c > 0, "duplicate row beyond full multiset: {k:?}");
                *c -= 1;
            }
        };

        let queries = [
            "SELECT o.id, u.id, u.name FROM o JOIN u ON u.k = o.k",
            "SELECT o.id, u.id, u.name FROM o LEFT JOIN u ON u.k = o.k WHERE u.tenant = 1 OR u.id IS NULL",
            "SELECT o.id, u.id FROM o JOIN u ON u.id = o.k WHERE o.v < 25 AND u.tenant = 0",
            "SELECT o.id, o.v FROM o WHERE EXISTS (SELECT 1 FROM u WHERE u.k = o.k AND u.tenant = 2)",
        ];
        for q in queries {
            check_subset(&mut a, q, 20, 0);
            check_subset(&mut a, q, 15, 30);
        }

        // Open transaction with uncommitted INSERT, UPDATE, and DELETE on both tables.
        a.execute_sql(
            "BEGIN;
             DELETE FROM o WHERE id <= 50;
             UPDATE o SET k = 1, v = 3 WHERE id BETWEEN 51 AND 80;
             INSERT INTO o VALUES (500001, 1, 1, 2);
             INSERT INTO u VALUES (500001, 1, 'tx_user', 1);",
        )
        .unwrap();
        for q in queries {
            check_subset(&mut a, q, 20, 0);
        }
        a.execute_sql("ROLLBACK").unwrap();

        // Row-level security: non-owner role sees only policy-visible rows.
        a.execute_sql(
            "ALTER TABLE o ENABLE ROW LEVEL SECURITY;
             ALTER TABLE u ENABLE ROW LEVEL SECURITY;
             CREATE POLICY p_o ON o FOR SELECT TO app_user USING (tenant = 1);
             CREATE POLICY p_u ON u FOR SELECT TO app_user USING (tenant = 1);
             SET ROLE app_user;",
        )
        .unwrap();
        for q in [
            "SELECT o.id, o.tenant, u.tenant FROM o JOIN u ON u.k = o.k",
            "SELECT o.id, o.tenant FROM o WHERE EXISTS (SELECT 1 FROM u WHERE u.k = o.k)",
        ] {
            check_subset(&mut a, q, 20, 0);
            let rows = &a.execute_sql(&format!("{q} LIMIT 20")).unwrap()[0].rows;
            assert!(!rows.is_empty());
            for r in rows {
                assert_eq!(r[1], Value::Int64(1), "RLS leaked row: {r:?}");
            }
        }
        a.execute_sql("RESET ROLE").unwrap();
    }

    /// Clustered/late matches (first match at id=60, 5%, and 50% of the table) on both `JOIN` and
    /// `EXISTS`, plus zero-double-read reuse of probed RHS/EXISTS keys and `ANALYZE` small-table
    /// fast skip.
    #[test]
    fn unordered_limit_clustered_late_matches_and_zero_double_read() {
        // 20,000 orders, 2,000 users:
        // - 'pro60':  200 users (10%), first order match at id = 60 (misses try 1 of 24 rows!)
        // - 'late5':  200 users (10%), orders only exist at id > 1,000 (5% mark, inside 6.7% budget)
        // - 'late50': 200 users (10%), orders only exist at id > 10,000 (50% mark, falls back)
        // - 'few':    2 users (0.1%), orders at id > 5,000 (few keys -> fallback reuses RHS)
        // - 'none':   0 users (0% -> fallback reuses empty RHS without scanning orders)
        let mut s = session(
            "CREATE TABLE users (id INT PRIMARY KEY, name TEXT, tier TEXT);
             INSERT INTO users SELECT i, 'u' || i,
                 CASE
                     WHEN i <= 50 THEN 'vip'
                     WHEN i BETWEEN 51 AND 250 THEN 'pro60'
                     WHEN i BETWEEN 251 AND 450 THEN 'late5'
                     WHEN i BETWEEN 451 AND 650 THEN 'late50'
                     WHEN i IN (651, 652) THEN 'few'
                     ELSE 'free'
                 END
             FROM generate_series(1, 2000) i;
             CREATE TABLE orders (id INT PRIMARY KEY, user_id INT, v INT);
             INSERT INTO orders SELECT i,
                 CASE
                     WHEN i <= 59 THEN 1 + (i % 50)
                     WHEN i <= 300 THEN 51 + (i % 200)
                     WHEN i <= 10000 THEN 251 + (i % 200)
                     WHEN i <= 10020 THEN 651 + (i % 2)
                     ELSE 451 + (i % 200)
                 END,
                 i
             FROM generate_series(1, 20000) i;
             CREATE INDEX ON orders (user_id);
             CREATE TABLE sm_u (id INT PRIMARY KEY, name TEXT);
             INSERT INTO sm_u SELECT i, 'u' || i FROM generate_series(1, 100) i;
             CREATE TABLE sm_o (id INT PRIMARY KEY, user_id INT);
             INSERT INTO sm_o SELECT i, 1 + (i % 100) FROM generate_series(1, 400) i;
             ANALYZE;",
        );

        let run_q = |s: &mut Session, sql: &str| {
            TRIES.take();
            subquery::READS.take();
            let res = s.execute_sql(sql).unwrap().pop().unwrap();
            (res.rows, TRIES.take(), subquery::READS.take())
        };

        // 1. First match at id=60 (JOIN & EXISTS): succeeds inside ordered_join without scanning
        // all 20,000 orders!
        for sql in [
            "SELECT o.id, u.name FROM orders o JOIN users u ON u.id = o.user_id WHERE u.tier = 'pro60' LIMIT 20",
            "SELECT o.id FROM orders o WHERE EXISTS (SELECT 1 FROM users u WHERE u.id = o.user_id AND u.tier = 'pro60') LIMIT 20",
        ] {
            let (rows, tries, reads) = run_q(&mut s, sql);
            assert_eq!(rows.len(), 20, "{sql}");
            assert!(
                tries.joined.len() >= 2,
                "expected try 1 + key-filter batch: {sql}"
            );
            assert!(
                reads.0 < 3_500,
                "{sql}: read {} rows (should stay well under 20k)",
                reads.0
            );
        }

        // 2. First match at 1.5% (id=301, JOIN & EXISTS): succeeds inside the 2.5% KeyFilter budget!
        for sql in [
            "SELECT o.id, u.name FROM orders o JOIN users u ON u.id = o.user_id WHERE u.tier = 'late5' LIMIT 20",
            "SELECT o.id FROM orders o WHERE EXISTS (SELECT 1 FROM users u WHERE u.id = o.user_id AND u.tier = 'late5') LIMIT 20",
        ] {
            let (rows, tries, reads) = run_q(&mut s, sql);
            assert_eq!(rows.len(), 20, "{sql}");
            assert!(
                tries.joined.len() >= 2,
                "expected key-filter batch win inside 2.5%: {sql}"
            );
            assert!(
                reads.0 < 3_500,
                "{sql}: read {} rows (should stop around 1.5%)",
                reads.0
            );
        }

        // 3. First match at 50% (id=10,021, JOIN & EXISTS): stops at ~2.5% scan budget, falls back
        // cleanly reusing probed RHS/EXISTS keys and KeyFilter, and returns 20 valid rows.
        for sql in [
            "SELECT o.id, u.name FROM orders o JOIN users u ON u.id = o.user_id WHERE u.tier = 'late50' LIMIT 20",
            "SELECT o.id FROM orders o WHERE EXISTS (SELECT 1 FROM users u WHERE u.id = o.user_id AND u.tier = 'late50') LIMIT 20",
        ] {
            let (rows, tries, _) = run_q(&mut s, sql);
            assert_eq!(rows.len(), 20, "{sql}");
            // Thrown-away work: ~24 (try 1) + 2,000 (users once) + ~500 (2.5% of 20k) < 3,500.
            assert!(
                tries.gave_up.0 < 3_500,
                "{sql}: gave_up read {} rows (too high)",
                tries.gave_up.0
            );
        }

        // 4. 0-match & few-key fallbacks reuse probed keys without scanning `users` twice!
        for (sql, want_len, max_total_reads) in [
            (
                "SELECT o.id, u.name FROM orders o JOIN users u ON u.id = o.user_id WHERE u.tier = 'none' LIMIT 20",
                0,
                2_300,
            ),
            (
                "SELECT o.id FROM orders o WHERE EXISTS (SELECT 1 FROM users u WHERE u.id = o.user_id AND u.tier = 'none') LIMIT 20",
                0,
                2_300,
            ),
            (
                "SELECT o.id, u.name FROM orders o JOIN users u ON u.id = o.user_id WHERE u.tier = 'few' LIMIT 20",
                20,
                2_600,
            ),
            (
                "SELECT o.id FROM orders o WHERE EXISTS (SELECT 1 FROM users u WHERE u.id = o.user_id AND u.tier = 'few') LIMIT 20",
                20,
                2_600,
            ),
        ] {
            let (rows, tries, reads) = run_q(&mut s, sql);
            assert_eq!(rows.len(), want_len, "{sql}");
            let total = tries.gave_up.0 + reads.0;
            assert!(
                total <= max_total_reads,
                "{sql}: total reads {total} (gave_up={} + fallback={}) exceeded {max_total_reads} (double-read?)",
                tries.gave_up.0,
                reads.0
            );
        }

        // 5. Analyzed small table skips via O(1) `fast_table_row_count`.
        let (rows, tries, _) = run_q(
            &mut s,
            "SELECT o.id, u.name FROM sm_o o JOIN sm_u u ON u.id = o.user_id LIMIT 20",
        );
        assert_eq!(rows.len(), 20);
        assert!(tries.joined.is_empty());
    }

    /// Review fixes:
    /// 1. Enum comparisons (`<`, `<=`, `>`, `>=`, `BETWEEN`, `IN`, `EXISTS`) follow enum order
    ///    even when `first_rows_of_join`, `probe_filtered_rhs`, or `stream_first_with_key_filter`
    ///    runs (e.g. `'vip' < 'pro' < 'free'`, opposite of lexicographical text order).
    /// 2. `SET kvist.as_of_commit` leaves the entire first-rows path so current-head RLS applies.
    /// 3. Joined tables without a lookup key do not re-scan per batch in
    ///    `stream_first_with_key_filter`, and `MemoryReservation` tracks streaming batches.
    #[test]
    fn unordered_limit_review_fixes_enum_as_of_rls_and_noidx() {
        // 1. Enum order: 'vip' < 'pro' < 'free' (reverse of text order!).
        let mut s = session(
            "CREATE TYPE tier AS ENUM ('vip', 'pro', 'free');
             CREATE TABLE users (id INT PRIMARY KEY, t tier);
             INSERT INTO users SELECT i,
                 CASE
                     WHEN i <= 50 THEN 'free'::tier
                     WHEN i <= 150 THEN 'vip'::tier
                     ELSE 'pro'::tier
                 END
             FROM generate_series(1, 500) i;
             CREATE TABLE orders (id INT PRIMARY KEY, user_id INT, t tier);
             INSERT INTO orders SELECT i,
                 CASE
                     WHEN i <= 59 THEN 1 + ((i - 1) % 50)
                     ELSE 51 + (i % 450)
                 END,
                 CASE WHEN i = 1 THEN 'vip'::tier ELSE 'pro'::tier END
             FROM generate_series(1, 3000) i;
             CREATE INDEX ON orders (user_id);
             CREATE INDEX ON orders (t);",
        );
        // Unordered RHS enum `< 'pro'` (must match ONLY 'vip', NEVER 'free', even though
        // 'free' < 'pro' in text order and first 59 orders are 'free' so try 1 gets 0 hits!).
        for sql in [
            "SELECT o.id, u.t FROM orders o JOIN users u ON u.id = o.user_id WHERE u.t < 'pro' LIMIT 20",
            "SELECT o.id, u.t FROM orders o JOIN users u ON u.id = o.user_id WHERE u.t < 'pro'::tier LIMIT 20",
            "SELECT o.id, u.t FROM orders o JOIN users u ON u.id = o.user_id WHERE u.t <= 'vip' LIMIT 20",
            "SELECT o.id, u.t FROM orders o JOIN users u ON u.id = o.user_id WHERE u.t BETWEEN 'vip' AND 'vip' LIMIT 20",
        ] {
            let rows = &s.execute_sql(sql).unwrap()[0].rows;
            assert_eq!(rows.len(), 20, "{sql}");
            for r in rows {
                assert_eq!(r[1], Value::Text("vip".into()), "text order leaked: {sql}");
            }
        }
        // Unordered first-table enum `o.t <= 'pro'` and ordered `ORDER BY o.id LIMIT 20` must keep
        // row 1 ('vip') and match full-query results.
        for sql in [
            "SELECT o.id, o.t FROM orders o JOIN users u ON u.id = o.user_id WHERE o.t <= 'pro' ORDER BY o.id LIMIT 20",
            "SELECT o.id, o.t FROM orders o WHERE o.t <= 'pro' AND EXISTS (SELECT 1 FROM users u WHERE u.id = o.user_id) ORDER BY o.id LIMIT 20",
            "SELECT o.id, o.t FROM orders o WHERE EXISTS (SELECT 1 FROM users u WHERE u.id = o.user_id AND u.t < 'pro') ORDER BY o.id LIMIT 20",
            "SELECT o.id, o.t FROM orders o JOIN users u ON u.id = o.user_id WHERE o.t IN ('vip', 'pro') ORDER BY o.id LIMIT 20",
            "SELECT o.id, o.t FROM orders o JOIN users u ON u.id = o.user_id ORDER BY o.t, o.id LIMIT 20",
        ] {
            let got = s.execute_sql(sql).unwrap()[0].rows.clone();
            let full_sql = sql.strip_suffix(" LIMIT 20").unwrap();
            let full = s.execute_sql(full_sql).unwrap()[0].rows.clone();
            assert_eq!(got, full[..full.len().min(20)], "enum mismatch: {sql}");
        }

        // 2. `SET kvist.as_of_commit` enforces current-head RLS via `resolve_table_cached`
        //    (without globally disabling `ordered_join` for non-RLS time-travel queries).
        let mut rls_s = session(
            "CREATE TABLE u2 (id INT PRIMARY KEY, name TEXT);
             INSERT INTO u2 SELECT i, 'u' || i FROM generate_series(1, 300) i;
             CREATE TABLE o2 (id INT PRIMARY KEY, user_id INT);
             INSERT INTO o2 SELECT i, 1 + (i % 300) FROM generate_series(1, 2000) i;",
        );
        let old_commit = rls_s.store().read_branch("main").unwrap().commit_id();
        rls_s
            .execute_sql(
                "ALTER TABLE o2 ENABLE ROW LEVEL SECURITY;
                 CREATE POLICY deny_all ON o2 FOR SELECT TO app_user USING (false);",
            )
            .unwrap();
        rls_s
            .execute_sql(&format!(
                "SET kvist.as_of_commit = '{}'; SET ROLE app_user;",
                old_commit.0
            ))
            .unwrap();
        for sql in [
            "SELECT o.id, u.name FROM o2 o JOIN u2 u ON u.id = o.user_id LIMIT 20",
            "SELECT o.id, u.name FROM o2 o JOIN u2 u ON u.id = o.user_id ORDER BY o.id LIMIT 20",
        ] {
            TRIES.take();
            let rows = &rls_s.execute_sql(sql).unwrap()[0].rows;
            assert!(
                TRIES.take().joined.is_empty(),
                "as_of with HEAD RLS must skip ordered_join: {sql}"
            );
            assert!(rows.is_empty(), "as_of HEAD RLS leaked rows: {sql}");
        }
        // Without RLS enforced (superuser), pinned time-travel `ORDER BY .. LIMIT` still uses
        // `ordered_join` instead of regressing to a full scan.
        rls_s.execute_sql("RESET ROLE;").unwrap();
        for sql in [
            "SELECT o.id, u.name FROM o2 o JOIN u2 u ON u.id = o.user_id ORDER BY o.id LIMIT 20",
            "SELECT o.id, u.name FROM o2 o JOIN u2 u ON u.id = o.user_id LIMIT 20",
        ] {
            TRIES.take();
            let rows = &rls_s.execute_sql(sql).unwrap()[0].rows;
            assert_eq!(rows.len(), 20, "as_of superuser rows: {sql}");
            assert!(
                !TRIES.take().joined.is_empty(),
                "as_of superuser should keep ordered_join fast path: {sql}"
            );
        }
        // At branch HEAD, RLS policy still hides all rows for `app_user` on unordered LIMIT too.
        rls_s
            .execute_sql("RESET kvist.as_of_commit; SET ROLE app_user;")
            .unwrap();
        for sql in [
            "SELECT o.id, u.name FROM o2 o JOIN u2 u ON u.id = o.user_id LIMIT 20",
            "SELECT o.id, u.name FROM o2 o JOIN u2 u ON u.id = o.user_id ORDER BY o.id LIMIT 20",
        ] {
            let rows = &rls_s.execute_sql(sql).unwrap()[0].rows;
            assert!(rows.is_empty(), "HEAD RLS leaked rows: {sql}");
        }
        rls_s.execute_sql("RESET ROLE;").unwrap();

        // 3. Joined table without a lookup key must not re-scan per batch in KeyFilter streaming.
        let mut noidx = session(
            "CREATE TABLE unidx (id INT PRIMARY KEY, k INT, tier TEXT);
             INSERT INTO unidx SELECT i, i,
                 CASE WHEN i <= 50 THEN 'vip' WHEN i <= 250 THEN 'pro' ELSE 'free' END
             FROM generate_series(1, 500) i;
             CREATE TABLE big (id INT PRIMARY KEY, k INT);
             INSERT INTO big SELECT i,
                 CASE WHEN i <= 59 THEN 1 + (i % 50) ELSE 51 + (i % 450) END
             FROM generate_series(1, 5000) i;",
        );
        TRIES.take();
        let rows = &noidx
            .execute_sql(
                "SELECT b.id, u.tier FROM big b JOIN unidx u ON u.k = b.k WHERE u.tier = 'pro' LIMIT 20",
            )
            .unwrap()[0]
            .rows;
        assert_eq!(rows.len(), 20);
        // Must not enter multi-batch streaming when joined table `unidx` lacks an index on `k`.
        assert!(
            TRIES.take().joined.len() <= 1,
            "unindexed joined table must not run multi-batch key-filter tries"
        );
    }

    #[test]
    fn rotate_join_for_order_by_later_table_and_safety_gates() {
        let mut s = session(
            "CREATE TYPE tier AS ENUM ('vip', 'pro', 'free');
             CREATE TABLE shops (id INT PRIMARY KEY, name TEXT, score INT);
             INSERT INTO shops SELECT i, 'sh' || i, (i * 37) % 100 FROM generate_series(1, 200) i;
             CREATE INDEX ON shops (score);
             CREATE TABLE users (
                 id INT PRIMARY KEY,
                 name TEXT,
                 created_at INT,
                 created_null INT,
                 dup_rank INT,
                 t tier
             );
             INSERT INTO users SELECT i, 'u' || i,
                 i,
                 CASE WHEN i % 10 = 0 THEN NULL ELSE i END,
                 i / 20,
                 CASE WHEN i % 3 = 0 THEN 'vip'::tier WHEN i % 3 = 1 THEN 'pro'::tier ELSE 'free'::tier END
             FROM generate_series(1, 2000) i;
             CREATE INDEX ON users (created_at);
             CREATE INDEX ON users (created_null);
             CREATE INDEX ON users (dup_rank);
             CREATE INDEX ON users (t);
             CREATE TABLE orders (id INT PRIMARY KEY, user_id INT, shop_id INT, status TEXT);
             INSERT INTO orders SELECT i,
                 1 + ((i * 79) % 2000),
                 1 + (i % 200),
                 CASE WHEN i <= 15 THEN 'rare' WHEN i % 10 = 0 THEN 'open' ELSE 'closed' END
             FROM generate_series(1, 20000) i;
             CREATE INDEX ON orders (user_id);
             CREATE INDEX ON orders (shop_id);
             CREATE INDEX ON orders (status);
             CREATE TABLE sm_u (id INT PRIMARY KEY, created_at INT);
             INSERT INTO sm_u SELECT i, i FROM generate_series(1, 50) i;
             CREATE INDEX ON sm_u (created_at);
             CREATE TABLE sm_o (id INT PRIMARY KEY, user_id INT);
             INSERT INTO sm_o SELECT i, 1 + (i % 50) FROM generate_series(1, 50) i;
             CREATE INDEX ON sm_o (user_id);
             ANALYZE;",
        );

        let check_ordered = |s: &mut Session, sql: &str, expect_early: bool| {
            TRIES.take();
            subquery::READS.take();
            let got = s.execute_sql(sql).unwrap().pop().unwrap();
            let tries = TRIES.take();
            let reads = subquery::READS.take().0;
            if expect_early {
                assert!(
                    !tries.joined.is_empty(),
                    "expected rotated ordered_join to trigger: {sql}"
                );
                assert!(
                    reads < 2_500,
                    "expected early stop (< 2,500 rows read), read {reads}: {sql}"
                );
            } else {
                assert!(
                    tries.joined.is_empty(),
                    "expected rotation to be skipped: {sql} (tries={:?})",
                    tries.joined
                );
            }
            // Compare against full un-rotated execution (using a volatile barrier `random() >= 0`).
            let full_sql = if let Some((head, tail)) = sql.split_once(" WHERE ") {
                format!("{head} WHERE random() >= 0 AND {tail}")
            } else {
                let (head, tail) = sql.split_once(" ORDER BY ").unwrap();
                format!("{head} WHERE random() >= 0 ORDER BY {tail}")
            };
            let want = s.execute_sql(&full_sql).unwrap().pop().unwrap();
            assert_eq!(got.columns.len(), want.columns.len(), "col count: {sql}");
            assert_eq!(got.rows.len(), want.rows.len(), "row count: {sql}");
            // Verify exact column names & values when tie-breaker `o.id` is deterministic.
            if sql.contains(", o.id") {
                assert_eq!(got.rows, want.rows, "exact rows mismatch: {sql}");
            } else {
                // Only ordering by listed ORDER BY key is promised on ties; check key column
                // sequence matches exactly and every returned row belongs to the full join.
                assert_eq!(
                    got.rows.iter().map(|r| &r[1]).collect::<Vec<_>>(),
                    want.rows.iter().map(|r| &r[1]).collect::<Vec<_>>(),
                    "ORDER BY key sequence mismatch: {sql}"
                );
            }
            got
        };

        // 1. Core 2-table & 3-table INNER JOIN + trailing LEFT JOIN, ASC/DESC, OFFSET, NULLS, dup keys.
        for sql in [
            "SELECT o.id, u.created_at, u.name FROM orders o JOIN users u ON u.id = o.user_id ORDER BY u.created_at DESC, o.id ASC LIMIT 20",
            "SELECT o.id, u.created_at, u.name FROM orders o JOIN users u ON u.id = o.user_id ORDER BY u.created_at ASC, o.id ASC LIMIT 20",
            "SELECT o.id, u.created_at, s.name FROM orders o JOIN users u ON u.id = o.user_id JOIN shops s ON s.id = o.shop_id ORDER BY u.created_at DESC, o.id ASC LIMIT 20",
            "SELECT o.id, u.created_at, s.name FROM orders o JOIN users u ON u.id = o.user_id LEFT JOIN shops s ON s.id = o.shop_id ORDER BY u.created_at DESC, o.id ASC LIMIT 20",
            "SELECT o.id, u.created_null FROM orders o JOIN users u ON u.id = o.user_id ORDER BY u.created_null DESC NULLS LAST, o.id ASC LIMIT 20",
            "SELECT o.id, u.created_null FROM orders o JOIN users u ON u.id = o.user_id ORDER BY u.created_null DESC NULLS FIRST, o.id ASC LIMIT 20",
            "SELECT o.id, u.created_null FROM orders o JOIN users u ON u.id = o.user_id ORDER BY u.created_null ASC NULLS FIRST, o.id ASC LIMIT 20",
            "SELECT o.id, u.created_null FROM orders o JOIN users u ON u.id = o.user_id ORDER BY u.created_null ASC NULLS LAST, o.id ASC LIMIT 20",
            "SELECT o.id, u.dup_rank FROM orders o JOIN users u ON u.id = o.user_id ORDER BY u.dup_rank DESC LIMIT 20",
            "SELECT o.id, u.dup_rank FROM orders o JOIN users u ON u.id = o.user_id ORDER BY u.dup_rank DESC, o.id ASC LIMIT 20",
            "SELECT o.id, u.created_at FROM orders o JOIN users u ON u.id = o.user_id ORDER BY u.created_at DESC, o.id ASC LIMIT 20 OFFSET 50",
        ] {
            check_ordered(&mut s, sql, true);
        }

        // 2. SELECT * restores original FROM column order (orders columns first, then users).
        let star_sql = "SELECT * FROM orders o JOIN users u ON u.id = o.user_id ORDER BY u.created_at DESC, o.id ASC LIMIT 10";
        let star_res = check_ordered(&mut s, star_sql, true);
        let col_names: Vec<&str> = star_res.columns.iter().map(|c| c.name.as_str()).collect();
        assert_eq!(
            col_names,
            vec![
                "id",
                "user_id",
                "shop_id",
                "status",
                "id",
                "name",
                "created_at",
                "created_null",
                "dup_rank",
                "t"
            ]
        );

        // 3. EXPLAIN reflects rotated ordered scan.
        let exp = s
            .execute_sql("EXPLAIN SELECT o.id, u.created_at FROM orders o JOIN users u ON u.id = o.user_id ORDER BY u.created_at DESC LIMIT 20")
            .unwrap()
            .pop()
            .unwrap();
        let plan_text: String = exp
            .rows
            .iter()
            .map(|r| r[0].to_string())
            .collect::<Vec<_>>()
            .join("\n");
        assert!(
            plan_text.contains("IndexRangeScan on users")
                && plan_text.contains("LIMIT pushdown=20"),
            "EXPLAIN should show rotated IndexRangeScan on users, got:\n{plan_text}"
        );

        // 4. Safety gates that MUST skip rotation (and still produce exact results):
        // - Very selective filter on old table 0 (`orders.status = 'rare'`, 15 rows out of 20k)
        // - Enum column ORDER BY (`u.t`: logical enum order != stored text index order)
        // - Outer join before target table (`LEFT JOIN users`)
        // - Small tables (< 1,000 rows)
        for sql in [
            "SELECT o.id, u.created_at FROM orders o JOIN users u ON u.id = o.user_id WHERE o.status = 'rare' ORDER BY u.created_at DESC, o.id ASC LIMIT 20",
            "SELECT o.id, u.t FROM orders o JOIN users u ON u.id = o.user_id ORDER BY u.t ASC, o.id ASC LIMIT 20",
            "SELECT o.id, u.t FROM orders o JOIN users u ON u.id = o.user_id ORDER BY u.t DESC, o.id ASC LIMIT 20",
            "SELECT o.id, u.created_at FROM orders o LEFT JOIN users u ON u.id = o.user_id ORDER BY u.created_at DESC, o.id ASC LIMIT 20",
            "SELECT o.id, u.created_at FROM sm_o o JOIN sm_u u ON u.id = o.user_id ORDER BY u.created_at DESC, o.id ASC LIMIT 20",
        ] {
            check_ordered(&mut s, sql, false);
        }

        // 5. EXPLAIN fault-injection check for rotated join (must propagate NeedsOffload).
        let exp_stmt = crate::parse_sql(
            "EXPLAIN SELECT o.id, u.created_at FROM orders o JOIN users u ON u.id = o.user_id ORDER BY u.created_at DESC LIMIT 20",
        )
        .unwrap()
        .pop()
        .unwrap();
        let mut bailed = false;
        for every in 1..=80u64 {
            let _fault = kvist_store::enter_thread_inline_fault_inject(every);
            let _guard = kvist_store::enter_inline_guard();
            let res = s.execute_stmt(&exp_stmt, &[]);
            drop(_guard);
            drop(_fault);
            match res {
                Ok(_) => {}
                Err(e) if e.is_needs_offload() => bailed = true,
                Err(e) => panic!("unexpected error under fault injection (every={every}): {e}"),
            }
        }
        assert!(
            bailed,
            "expected at least one NeedsOffload bail on rotated EXPLAIN"
        );

        // 6. Regression tests for review findings 1–4:
        // Finding 1: unqualified ON column that becomes ambiguous if a later table with the same
        // column is rotated ahead of it must NOT fail with 42702.
        let mut s1 = session(
            "CREATE TABLE no_val_a (id INT PRIMARY KEY);
             INSERT INTO no_val_a SELECT i FROM generate_series(1, 2000) i;
             CREATE TABLE b (id INT PRIMARY KEY, a_id INT, val INT);
             INSERT INTO b SELECT i, i, i % 10 FROM generate_series(1, 2000) i;
             CREATE INDEX ON b (a_id);
             CREATE TABLE c (id INT PRIMARY KEY, b_id INT, val INT, created_at INT);
             INSERT INTO c SELECT i, i, i % 10, i FROM generate_series(1, 2000) i;
             CREATE INDEX ON c (b_id);
             CREATE INDEX ON c (created_at);
             ANALYZE;",
        );
        let q1 = "SELECT no_val_a.id, c.created_at FROM no_val_a JOIN b ON b.a_id = no_val_a.id AND val > 5 JOIN c ON c.b_id = b.id ORDER BY c.created_at DESC LIMIT 10";
        TRIES.take();
        let r1 = s1.execute_sql(q1).unwrap().pop().unwrap().rows;
        assert_eq!(r1.len(), 10, "Finding 1 query must succeed, not 42702");
        assert!(
            TRIES.take().joined.is_empty(),
            "Finding 1 must skip rotation when unqualified ON name would collide"
        );

        // Finding 2: fallible WHERE expression (`100 / u.denom > 0`) on a row eliminated by
        // `o.status = 'empty'` must fall back to the un-rotated query instead of failing again!
        let mut s2 = session(
            "CREATE TABLE u_err (id INT PRIMARY KEY, denom INT, created_at INT);
             INSERT INTO u_err SELECT i, CASE WHEN i > 1950 THEN 0 ELSE 1 END, i FROM generate_series(1, 2000) i;
             CREATE INDEX ON u_err (created_at);
             CREATE TABLE o_err (id INT PRIMARY KEY, u_id INT, status TEXT);
             INSERT INTO o_err SELECT i, 1 + (i % 2000), 'full' FROM generate_series(1, 5000) i;
             CREATE INDEX ON o_err (u_id);
             ANALYZE;",
        );
        let q2 = "SELECT o.id, u.created_at FROM o_err o JOIN u_err u ON u.id = o.u_id WHERE o.status = 'empty' AND 100 / u.denom > 0 ORDER BY u.created_at DESC LIMIT 10";
        let r2 = s2.execute_sql(q2).unwrap().pop().unwrap().rows;
        assert!(
            r2.is_empty(),
            "Finding 2 must return 0 rows, not div-by-zero"
        );

        // Finding 3a: tiny UNFILTERED table (20 rows) joined with large target (5,000 rows) must
        // skip rotation (40 reads, not 5,000+).
        let mut s3 = session(
            "CREATE TABLE tiny_o (id INT PRIMARY KEY, u_id INT);
             INSERT INTO tiny_o SELECT i, i FROM generate_series(1, 20) i;
             CREATE INDEX ON tiny_o (u_id);
             CREATE TABLE big_u (id INT PRIMARY KEY, created_at INT);
             INSERT INTO big_u SELECT i, i FROM generate_series(1, 5000) i;
             CREATE INDEX ON big_u (created_at);
             CREATE TABLE unidx_o (id INT PRIMARY KEY, u_id INT, tag TEXT);
             INSERT INTO unidx_o SELECT i, 1 + (i % 5000), CASE WHEN i = 1 THEN 'one' ELSE 'many' END FROM generate_series(1, 5000) i;
             ANALYZE;",
        );
        TRIES.take();
        subquery::READS.take();
        let r3a = s3
            .execute_sql("SELECT o.id, u.created_at FROM tiny_o o JOIN big_u u ON u.id = o.u_id ORDER BY u.created_at DESC LIMIT 10")
            .unwrap()
            .pop()
            .unwrap()
            .rows;
        assert_eq!(r3a.len(), 10);
        assert!(
            TRIES.take().joined.is_empty(),
            "Finding 3a: tiny unfiltered orders must skip rotation"
        );
        assert!(
            subquery::READS.take().0 < 500,
            "Finding 3a: tiny unfiltered orders must stay cheap"
        );

        // Finding 3b: unindexed joined table (`unidx_o.u_id` has no index) must NOT trigger
        // rotated ordered_join (and fallback must drop rotation).
        TRIES.take();
        let r3b = s3
            .execute_sql("SELECT o.id, u.created_at FROM unidx_o o JOIN big_u u ON u.id = o.u_id ORDER BY u.created_at DESC LIMIT 10")
            .unwrap()
            .pop()
            .unwrap()
            .rows;
        assert_eq!(r3b.len(), 10);
        assert!(
            TRIES.take().joined.is_empty(),
            "Finding 3b: unindexed orders.u_id must skip rotated ordered_join"
        );

        // Finding 3c: large LIMIT/OFFSET (> ROTATED_MAX_WANTED) skips rotated tries upfront.
        TRIES.take();
        let r3c = s
            .execute_sql("SELECT o.id, u.created_at FROM orders o JOIN users u ON u.id = o.user_id ORDER BY u.created_at DESC LIMIT 20 OFFSET 600")
            .unwrap()
            .pop()
            .unwrap()
            .rows;
        assert_eq!(r3c.len(), 20);
        assert!(
            TRIES.take().joined.is_empty(),
            "Finding 3c: large OFFSET must skip rotated ordered_join upfront"
        );

        // Finding 3d: unanalyzed / correlated 0-match filter on orders bails out after 1 small try
        // and falls back to the un-rotated plan with tiny wasted reads; stale stats (100x growth)
        // still rotates via `rough_rows`; and a selective filter on `users` (`t = 'vip'`) rotates
        // and succeeds on try 1.
        let mut s_adv = session(
            "CREATE TABLE u_ns (id INT PRIMARY KEY, created_at INT, tier TEXT);
             INSERT INTO u_ns SELECT i, i, CASE WHEN i % 5 = 0 THEN 'pro' ELSE 'free' END FROM generate_series(1, 3000) i;
             CREATE INDEX ON u_ns (created_at);
             CREATE TABLE o_ns (id INT PRIMARY KEY, u_id INT, tag TEXT);
             INSERT INTO o_ns SELECT i, 1 + ((i * 79) % 3000), CASE WHEN i = 1 THEN 'one' ELSE 'many' END FROM generate_series(1, 15000) i;
             CREATE INDEX ON o_ns (u_id);
             CREATE TABLE u_stale (id INT PRIMARY KEY, created_at INT);
             INSERT INTO u_stale SELECT i, i FROM generate_series(1, 200) i;
             CREATE INDEX ON u_stale (created_at);
             CREATE TABLE o_stale (id INT PRIMARY KEY, u_id INT);
             INSERT INTO o_stale SELECT i, 1 + (i % 200) FROM generate_series(1, 200) i;
             CREATE INDEX ON o_stale (u_id);
             ANALYZE u_stale;
             ANALYZE o_stale;
             INSERT INTO u_stale SELECT i, i FROM generate_series(201, 2000) i;
             INSERT INTO o_stale SELECT i, 1 + ((i * 79) % 2000) FROM generate_series(201, 10000) i;",
        );
        // Unanalyzed rare unindexed filter: bails out after 1 try (tiny gave_up reads).
        TRIES.take();
        let r_ns = s_adv
            .execute_sql("SELECT o.id, u.created_at FROM o_ns o JOIN u_ns u ON u.id = o.u_id WHERE o.tag = 'none' ORDER BY u.created_at DESC LIMIT 20")
            .unwrap()
            .pop()
            .unwrap()
            .rows;
        assert!(r_ns.is_empty());
        let t_ns = TRIES.take();
        assert_eq!(
            t_ns.joined,
            vec![20],
            "unanalyzed 0-match filter must bail out after try 1"
        );
        assert!(
            t_ns.gave_up.0 < 500,
            "unanalyzed 0-match filter wasted too many reads before fallback: {}",
            t_ns.gave_up.0
        );

        // 5% filter on rotated target `users`: succeeds on try 1.
        TRIES.take();
        let r_pro = s_adv
            .execute_sql("SELECT o.id, u.created_at FROM o_ns o JOIN u_ns u ON u.id = o.u_id WHERE u.tier = 'pro' ORDER BY u.created_at DESC LIMIT 20")
            .unwrap()
            .pop()
            .unwrap()
            .rows;
        assert_eq!(r_pro.len(), 20);
        assert_eq!(
            TRIES.take().joined,
            vec![20],
            "5% filter on target table must succeed on try 1"
        );

        // Stale stats (analyzed at 200 rows, grew to 2k/10k): `rough_rows` guard lets it rotate.
        TRIES.take();
        let r_stale = s_adv
            .execute_sql("SELECT o.id, u.created_at FROM o_stale o JOIN u_stale u ON u.id = o.u_id ORDER BY u.created_at DESC LIMIT 20")
            .unwrap()
            .pop()
            .unwrap()
            .rows;
        assert_eq!(r_stale.len(), 20);
        assert_eq!(
            TRIES.take().joined,
            vec![20],
            "stale stats after 10x+ growth must still rotate and succeed on try 1"
        );

        // Finding 4: EXPLAIN with alias (`ORDER BY c DESC`) and ordinal (`ORDER BY 2 DESC`) must
        // match execution and show rotated `IndexRangeScan on users`.
        for exp_sql in [
            "EXPLAIN SELECT o.id, u.created_at AS c FROM orders o JOIN users u ON u.id = o.user_id ORDER BY c DESC LIMIT 20",
            "EXPLAIN SELECT o.id, u.created_at FROM orders o JOIN users u ON u.id = o.user_id ORDER BY 2 DESC LIMIT 20",
        ] {
            let exp = s.execute_sql(exp_sql).unwrap().pop().unwrap();
            let text: String = exp
                .rows
                .iter()
                .map(|r| r[0].to_string())
                .collect::<Vec<_>>()
                .join("\n");
            assert!(
                text.contains("IndexRangeScan on users") && text.contains("LIMIT pushdown=20"),
                "Finding 4 EXPLAIN mismatch for `{exp_sql}`:\n{text}"
            );
        }
    }

    #[test]
    fn explain_unordered_limit_propagates_needs_offload() {
        let mut s = session(
            "CREATE TABLE users (id INT PRIMARY KEY, tag TEXT);
             INSERT INTO users SELECT i, CASE WHEN i <= 200 THEN 'pro_many' ELSE 'free' END
             FROM generate_series(1, 500) i;
             CREATE TABLE orders (id INT PRIMARY KEY, u_id INT);
             INSERT INTO orders SELECT i, 1 + (i % 500) FROM generate_series(1, 3000) i;
             CREATE INDEX ON orders (u_id);
             CREATE VIEW v_orders AS SELECT id, u_id FROM orders;",
        );
        for sql in [
            "EXPLAIN SELECT o.id, u.tag FROM orders o JOIN users u ON u.id = o.u_id WHERE u.tag = 'pro_many' LIMIT 20",
            "EXPLAIN SELECT o.id, u.tag FROM v_orders o JOIN users u ON u.id = o.u_id WHERE u.tag = 'pro_many' LIMIT 20",
        ] {
            let stmt = crate::parse_sql(sql).unwrap().pop().unwrap();
            let _ = s.execute_stmt(&stmt, &[]).unwrap();
            let mut bailed = false;
            for every in 1..=80u64 {
                let _fault = kvist_store::enter_thread_inline_fault_inject(every);
                let _guard = kvist_store::enter_inline_guard();
                let res = s.execute_stmt(&stmt, &[]);
                drop(_guard);
                drop(_fault);
                match res {
                    Ok(_) => {}
                    Err(e) if e.is_needs_offload() => bailed = true,
                    Err(e) => panic!("unexpected error under fault injection (every={every}): {e}"),
                }
            }
            assert!(bailed, "expected at least one NeedsOffload bail for: {sql}");
        }
    }

    #[test]
    fn unordered_key_filter_stream_respects_inline_as_of() {
        let mut s = session(
            "CREATE TABLE big_a (id INT PRIMARY KEY, k INT NOT NULL, label TEXT NOT NULL);
             CREATE TABLE big_b (id INT PRIMARY KEY, k INT NOT NULL, active BOOL NOT NULL);
             CREATE INDEX idx_big_b_k ON big_b (k);
             INSERT INTO big_a SELECT g, g, 'old_' || g FROM generate_series(1, 3000) g;
             INSERT INTO big_b SELECT g, g, (g >= 100) FROM generate_series(1, 1000) g;",
        );
        std::thread::sleep(std::time::Duration::from_millis(5));
        let t1 = s.execute_sql("SELECT now()").unwrap()[0].rows[0][0].to_pg_text();
        std::thread::sleep(std::time::Duration::from_millis(5));
        s.execute_sql(
            "UPDATE big_a SET label = 'new_' || id WHERE id <= 250;
             UPDATE big_b SET active = false WHERE k <= 120;",
        )
        .unwrap();

        let expected: Vec<Vec<Value>> = (100..105)
            .map(|id| vec![Value::Int64(id), Value::Text(format!("old_{id}"))])
            .collect();
        let queries = [
            format!(
                "SELECT a.id, a.label FROM big_a AS OF '{t1}' a \
                 JOIN big_b AS OF '{t1}' b ON b.k = a.k WHERE b.active LIMIT 5"
            ),
            format!(
                "SELECT a.id, a.label FROM big_a AS OF '{t1}' a \
                 WHERE EXISTS (SELECT 1 FROM big_b AS OF '{t1}' b WHERE b.k = a.k AND b.active) \
                 LIMIT 5"
            ),
        ];

        for in_tx in [false, true] {
            if in_tx {
                s.execute_sql(
                    "BEGIN;
                     UPDATE big_a SET label = 'uncommitted_' || id WHERE id <= 200;",
                )
                .unwrap();
            }
            for sql in &queries {
                TRIES.take();
                let got = s.execute_sql(sql).unwrap()[0].rows.clone();
                let tries = TRIES.take();
                assert!(
                    tries.joined.len() >= 2,
                    "expected key-filter stream after 0-hit first try (in_tx={in_tx}): {:?}",
                    tries.joined
                );
                assert_eq!(got, expected, "in_tx={in_tx} sql={sql}");
            }
            if in_tx {
                s.execute_sql("ROLLBACK;").unwrap();
            }
        }
    }
}
