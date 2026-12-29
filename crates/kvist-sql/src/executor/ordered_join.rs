//! `ORDER BY` and `LIMIT` above a join, or above a subquery in `WHERE`: join or check only the first
//! rows of the first table.
//!
//! If `ORDER BY` starts with columns of the first table that an index has in order, its first rows
//! are joined alone. Those after them can only add rows to the end of the result. If too few rows are
//! left after the join, it starts over with more of them, and at last with all rows as usual.
//!
//! The rows of the first table go into the join in the order of the table, and joins keep that order.
//! So the sort that follows returns rows that tie in the same order as for the whole join.

use super::exists::EarlyCost;
use super::joined_table::{conditions, equal_pairs, same_kind};
use super::known_keys::list_query;
use super::ordered::OrderedScan;
use super::*;
use crate::ast::reads_if_repeatable;
use crate::key_lookup::starts_lookup_key;
use crate::parser::may_be_named;

/// All costs are in rows that are found by their key. The first tries together may cost this part of
/// what the usual way costs at least, and not more than a fixed number.
const TRIES_PART: usize = 10;
const MAX_TRIES_COST: usize = 10_000;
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

/// A join of which only the first rows are wanted.
struct OrderedJoin {
    /// How many.
    wanted: usize,
    /// How to find the first rows of the first table.
    scan: OrderedScan,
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
        self.wanted + (usual / TRIES_PART).min(self.max_tries_cost)
    }
}

/// What came of joining the first rows alone.
pub(super) enum Tried {
    /// The columns and the first rows of the result, or a few more. They are not sorted yet, but come
    /// in the same order as in the whole result.
    Done(Vec<ColumnInfo>, Vec<Vec<Value>>),
    /// There is no fast way. For another page of the same query there may be one, if it `is_sorted`
    /// by a column of the first table.
    Not { is_sorted: bool },
}

/// What is known of the first table before a `SELECT` with joins runs.
#[derive(Default)]
pub(super) struct FirstTable<'a> {
    /// See [`Tried::Not`].
    pub is_sorted: bool,
    pub rows: Option<FirstRows<'a>>,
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
        let Some(first) = self.sorted_first_table(sel, ctes, order_by, limit)? else {
            return Ok(Tried::Not { is_sorted: false });
        };
        // Rewrite enum comparisons to enum order before `first_rows` or `known_conditions`
        // evaluates predicates on the first table (otherwise `<=` / `<` / `BETWEEN` run as text).
        let sel = self.with_enum_order(sel, params, ctes)?;
        let sel = &*sel;
        let mut is_sorted = true;
        let mut run = || {
            let known = self.known_conditions(sel, &first, params, ctes, true)?;
            let Some(known) = known else {
                // No subquery is left, so the scan of the table can stop by itself.
                is_sorted = false;
                return Ok(None);
            };
            let plan =
                self.plan_ordered_join(sel, first.clone(), known, params, ctes, order_by, limit)?;
            let Some(join) = plan else {
                return Ok(None);
            };
            // About what the first try may cost.
            let few = join.wanted.saturating_mul(WASTE_PER_ROW);
            if self.list_is_cheap(sel, &first, (few, 0), params, ctes)? {
                return Ok(None);
            }
            self.try_first_rows(sel, &first, &join, params, ctes, order_by, limit)
        };
        // It may be an error of a row that a join leaves out in the usual way.
        let res = run().or_else(|e| match &e.sqlstate()[..2] {
            // Out of resources, or the statement has to run again.
            "53" | "40" => Err(e),
            _ => self.if_retry_may_help(e).map(|()| None),
        });
        #[cfg(test)]
        if matches!(res, Ok(None)) {
            TRIES.with_borrow_mut(|tries| tries.gave_up = subquery::READS.take());
        }
        Ok(match res? {
            Some((columns, rows)) => Tried::Done(columns, rows),
            None => Tried::Not { is_sorted },
        })
    }

    /// The first table of a join, or the only one if `WHERE` has a subquery, and how its columns are
    /// qualified. Only if `ORDER BY` starts with one of them and there is a limit.
    fn sorted_first_table<'a>(
        &self,
        sel: &'a SelectStmt,
        ctes: &CteMap,
        order_by: &[OrderByExpr],
        limit: Option<usize>,
    ) -> SqlResult<Option<(&'a str, Arc<TableSchema>)>> {
        let Some(key) = order_by.first() else {
            return Ok(None);
        };
        // Without either, the scan of the table can stop by itself.
        let drops_rows_later = !sel.joins.is_empty()
            || sel.from.len() == 1 && sel.where_clause.as_ref().is_some_and(has_real_subquery);
        if !drops_rows_later || rows_limit(sel, limit).is_none() {
            return Ok(None);
        }
        let alias = alias_of(&sel.from[0]);
        let first = self.plain_table(&sel.from[0], ctes)?;
        Ok(first.filter(|(_, t)| extract_col_for_scan(&key.expr, t, alias).is_some()))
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
    ) -> SqlResult<Option<(Vec<ColumnInfo>, Vec<Vec<Value>>)>> {
        let mut n = join.wanted;
        let mut max_waste = match join.condition {
            Some(_) => (join.max_cost(0.0) - n + n.saturating_mul(WASTE_PER_ROW))
                .min(join.found / TRIES_PART),
            None => join.found / TRIES_PART,
        };
        let mut spent = 0;
        loop {
            let Some(rows) = self.first_rows(sel, join, params, ctes, order_by, n, max_waste)?
            else {
                return Ok(None);
            };
            let is_first = n == join.wanted;
            let read = rows.2.len();
            #[cfg(test)]
            TRIES.with_borrow_mut(|tries| tries.joined.push(read));
            let seen = self.first_rows_read.get().max(read);
            spent += seen;
            let max_cost = join.max_cost(read as f64 / seen.max(1) as f64);
            // The first try is small in any case.
            let few = join.wanted.saturating_mul(sel.joins.len());
            let left = max_cost
                .saturating_sub(spent)
                .max(if is_first { few } else { 0 });
            let budget = ReadBudget(Cell::new(left));
            let first = FirstTable {
                is_sorted: true,
                rows: Some(FirstRows {
                    rows,
                    budget: (!join.keeps_rows).then_some(&budget),
                }),
            };
            let res = self.exec_select(sel, params, ctes, order_by, limit, None, first)?;
            let found = res.1.len();
            if read < n || found >= join.wanted {
                return Ok(Some(res));
            }
            spent += left - budget.0.get();
            n = match found {
                0 => read.saturating_mul(GROWTH),
                // A few more than what should be enough.
                _ => (read.saturating_mul(join.wanted) / found).saturating_mul(3) / 2 + 1,
            };
            let left = max_cost.saturating_sub(spent);
            let next = n.saturating_mul(seen) / read;
            if next > left {
                return Ok(None);
            }
            // The subquery may hold for a few keys only. If no row was left, the next try may be lost
            // as well.
            let max_rows = if found == 0 { left } else { next };
            if self.list_is_cheap(sel, table, (max_rows, left), params, ctes)? {
                return Ok(None);
            }
            max_waste = left - n;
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
        let asked = Asked {
            offer: None,
            where_done: Cell::new(false),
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
        known: Vec<Expr>,
        params: &[Value],
        ctes: &CteMap,
        order_by: &[OrderByExpr],
        limit: Option<usize>,
    ) -> SqlResult<Option<OrderedJoin>> {
        let Some(wanted) = rows_limit(sel, limit).filter(|n| *n > 0) else {
            return Ok(None);
        };
        // RIGHT and FULL joins make up rows for those that are missing on the left.
        let makes_rows = |j: &Join| matches!(j.join_type, JoinType::Right | JoinType::Full);
        if sel.joins.iter().any(makes_rows)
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
        let keeps_rows = on_first.len() == conjuncts.len()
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
            );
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

        if !self.is_repeatable(sel)? {
            return Ok(None);
        }
        // The usual way reads nothing then.
        if self.is_always_false(&early, ctes)? {
            return Ok(None);
        }
        let table_rows = self.rough_rows(&table)? as usize;
        // Or it finds the rows of the first table by the filter of another one.
        let mut max_tries_cost = MAX_TRIES_COST;
        if !keeps_rows
            && let Some(cost) = self.cost_of_filtered_first(&early, MIN_FOUND as u64, ctes)?
        {
            let cost = cost as usize;
            if cost < MIN_FOUND {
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

        let join = OrderedJoin {
            wanted,
            scan,
            table_rows,
            found,
            max_tries_cost,
            condition,
            keeps_rows,
        };
        let may_repeat =
            keeps_rows || self.is_cheap_to_repeat(&early, (&table, names), ctes, &join)?;
        Ok(may_repeat.then_some(join))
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

    /// Do the joins read only a few rows for a few rows of the first `table`?
    fn is_cheap_to_repeat(
        &self,
        early: &EarlyWhere<'_>,
        (table, names): (&TableSchema, Vec<(Option<String>, String)>),
        ctes: &CteMap,
        first: &OrderedJoin,
    ) -> SqlResult<bool> {
        let max_cost = first.max_cost(1.0) as u64;
        let types = |t: &TableSchema| t.columns.iter().map(|c| c.data_type.clone()).collect();
        let mut left: Vec<Relation> = vec![(names, types(table), Vec::new())];
        if early.sel.joins.iter().any(|j| j.natural) {
            return Ok(false);
        }
        for join in &early.sel.joins {
            // These run once for each row anyway.
            if is_lateral(&join.right) {
                continue;
            }
            let Some((qual, right)) = self.plain_table(&join.right, ctes)? else {
                return Ok(false);
            };
            let names = column_bindings(&right, qual);
            let conditions = conditions(join, Some(early));
            let has_key = (equal_pairs(&left, &join.using, &conditions, &names).iter()).any(
                |&(t, l, r): &(usize, usize, usize)| {
                    starts_lookup_key(&right, r)
                        && same_kind(&left[t].1[l], &right.columns[r].data_type)
                },
            );
            if !has_key && self.rough_rows(&right)? / STREAMED_ROWS_PER_LOOKUP > max_cost {
                return Ok(false);
            }
            left.push((names, types(&right), Vec::new()));
        }
        Ok(true)
    }

    /// For `EXPLAIN`: how the first table is read, if only its first rows are joined.
    pub(super) fn explain_ordered_join(
        &self,
        sel: &SelectStmt,
        params: &[Value],
        order_by: &[OrderByExpr],
        limit: Option<usize>,
    ) -> SqlResult<Option<String>> {
        let ctes = CteMap::new();
        // Only running the subquery can tell.
        if has_list(sel) {
            return Ok(None);
        }
        let Some(first) = self.sorted_first_table(sel, &ctes, order_by, limit)? else {
            return Ok(None);
        };
        let sel = self.with_enum_order(sel, params, &ctes)?;
        let sel = &*sel;
        // The values are not known, but which conditions get one is.
        if (self.known_conditions(sel, &first, params, &ctes, false)?).is_none() {
            return Ok(None);
        }
        let join =
            self.plan_ordered_join(sel, first, Vec::new(), params, &ctes, order_by, limit)?;
        let Some(join) = join else {
            return Ok(None);
        };
        Ok(Some(join.scan.describe()))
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
}
