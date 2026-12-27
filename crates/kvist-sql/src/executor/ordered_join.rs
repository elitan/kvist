//! `ORDER BY` and `LIMIT` above a join: join only the first rows of the first table.
//!
//! If `ORDER BY` starts with columns of the first table that an index has in order, its first rows
//! are joined alone. Those after them can only add rows to the end of the result. If too few rows are
//! left after the join, it starts over with more of them, and at last with all rows as usual.
//!
//! The rows of the first table go into the join in the order of the table, and joins keep that order.
//! So the sort that follows returns rows that tie in the same order as for the whole join.

use super::joined_table::{conditions, equal_pairs, same_kind};
use super::*;
use crate::key_lookup::starts_lookup_key;
use crate::parser::may_be_named;

/// Rows of the first table to join at most before the usual way takes over, which reads all of them:
/// this many, and this part of the table.
const MAX_JOINED: usize = 10_000;
const MAX_JOINED_PART: u64 = 10;
/// How many times as many rows to try if none was left after the join.
const GROWTH: usize = 8;
/// Reading a table of this size again for each try is fine.
const SMALL_TABLE: u64 = 1_000;

/// A join of which only the first rows are wanted.
struct OrderedJoin {
    /// How many.
    wanted: usize,
    /// The first table, and how its columns are qualified.
    table: Arc<TableSchema>,
    qual: String,
    /// The part of `WHERE` that needs no other table.
    condition: Option<Expr>,
    /// Is there a row in the result for each one of the first table that meets `condition`?
    keeps_rows: bool,
}

impl Session {
    /// The columns and the first `limit` rows, or a few more, of a `SELECT` with joins. They are not
    /// sorted yet, but come in the same order as in the whole result. `None` if there is no fast way.
    ///
    /// Not a part of `exec_select`, which needs a small stack frame for nested views.
    #[allow(clippy::type_complexity)]
    #[inline(never)]
    pub(super) fn first_rows_of_join(
        &self,
        sel: &SelectStmt,
        params: &[Value],
        ctes: &CteMap,
        order_by: &[OrderByExpr],
        limit: Option<usize>,
    ) -> SqlResult<Option<(Vec<ColumnInfo>, Vec<Vec<Value>>)>> {
        if sel.joins.is_empty() || order_by.is_empty() || limit.is_none() {
            return Ok(None);
        }
        let run = || -> SqlResult<_> {
            let Some(join) = self.plan_ordered_join(sel, params, ctes, order_by, limit)? else {
                return Ok(None);
            };
            let max = match join.keeps_rows {
                true => usize::MAX,
                false => (self.rough_rows(&join.table)? / MAX_JOINED_PART) as usize,
            };
            let mut left = max.min(MAX_JOINED).max(join.wanted);
            let mut n = join.wanted;
            loop {
                let Some(first) = self.first_rows(sel, &join, params, ctes, order_by, n)? else {
                    return Ok(None);
                };
                let read = first.2.len();
                #[cfg(test)]
                JOINED.with_borrow_mut(|joined| joined.push(read));
                let res =
                    self.exec_select(sel, params, ctes, order_by, limit, None, Some(first))?;
                let found = res.1.len();
                if read < n || found >= join.wanted {
                    return Ok(Some(res));
                }
                left = left.saturating_sub(read);
                n = match found {
                    0 => read.saturating_mul(GROWTH),
                    // A few more than what should be enough.
                    _ => (read.saturating_mul(join.wanted) / found).saturating_mul(3) / 2 + 1,
                };
                if n > left {
                    #[cfg(test)]
                    JOINED.with_borrow_mut(|joined| joined.push(usize::MAX));
                    return Ok(None);
                }
            }
        };
        // It may be an error of a row that a join leaves out in the usual way.
        run().or_else(|e| match &e.sqlstate()[..2] {
            // Out of resources, or the statement has to run again.
            "53" | "40" => Err(e),
            _ => self.if_retry_may_help(e).map(|()| None),
        })
    }

    /// The first `n` rows of the first table that meet the condition, or a few more, in the order of
    /// the table. Fewer only if there are no others.
    fn first_rows(
        &self,
        sel: &SelectStmt,
        join: &OrderedJoin,
        params: &[Value],
        ctes: &CteMap,
        order_by: &[OrderByExpr],
        n: usize,
    ) -> SqlResult<Option<Relation>> {
        let used = (!self.read_all_columns.get()).then(|| UsedNames::of(sel, order_by, &[]));
        #[cfg(test)]
        let used = used.map(|u| u.without(self.forget_column.as_deref()));
        self.where_done.set(false);
        let rows = self.scan_in_mode(ScanMode::FirstRows, || {
            self.scan_table_factor(
                &sel.from[0],
                used.as_ref(),
                join.condition.as_ref(),
                order_by,
                Some(n),
                params,
                ctes,
                None,
            )
        })?;
        Ok(self.where_done.take().then_some(rows))
    }

    fn plan_ordered_join(
        &self,
        sel: &SelectStmt,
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
        let Some((qual, table)) = self.plain_table(&sel.from[0], ctes)? else {
            return Ok(None);
        };
        let alias = alias_of(&sel.from[0]);
        if extract_col_for_scan(&order_by[0].expr, &table, alias).is_none()
            // Then a name could mean either of them.
            || sel.joins.iter().any(|j| may_be_named(&j.right, qual))
            || !self.take_outer_aggregates(Cow::Borrowed(sel), ctes)?.1.is_empty()
            || !sel.may_run_again()
        {
            return Ok(None);
        }

        let mut conjuncts = Vec::new();
        if let Some(wc) = &sel.where_clause {
            split_and_conjuncts(wc, &mut conjuncts);
        }
        let used = vec![false; conjuncts.len()];
        let early = self.early_where(sel, &conjuncts, &self.outer(), params, ctes);
        // The usual way reads nothing if a condition is false for all rows.
        let constant = self.early_filter(&early, (&[], &[]), 0, &used, ctes);
        let mut any_row = vec![Vec::new()];
        constant.keep_own(&mut any_row, &self.interrupt)?;
        constant.outer_reads.not_used();
        if any_row.is_empty() {
            return Ok(None);
        }

        let names = column_bindings(&table, qual);
        let on_first: Vec<&Expr> = early.on_last(&names, names.len(), &used).collect();
        let keeps_rows = on_first.len() == conjuncts.len()
            && sel.joins.iter().all(|j| j.join_type == JoinType::Left);
        if !keeps_rows && !self.is_cheap_to_repeat(&early, (&table, names), ctes)? {
            return Ok(None);
        }
        let condition = on_first.into_iter().cloned().fold(None, first_table::and);
        Ok(Some(OrderedJoin {
            wanted,
            qual: qual.to_string(),
            table,
            condition,
            keeps_rows,
        }))
    }

    /// Do the joins read only a few rows for a few rows of the first `table`?
    fn is_cheap_to_repeat(
        &self,
        early: &EarlyWhere<'_>,
        (table, names): (&TableSchema, Vec<(Option<String>, String)>),
        ctes: &CteMap,
    ) -> SqlResult<bool> {
        let types = |t: &TableSchema| t.columns.iter().map(|c| c.data_type.clone()).collect();
        let mut left: Vec<Relation> = vec![(names, types(table), Vec::new())];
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
            let has_key = (equal_pairs(&left, join, &conditions, &names).iter()).any(
                |&(t, l, r): &(usize, usize, usize)| {
                    starts_lookup_key(&right, r)
                        && same_kind(&left[t].1[l], &right.columns[r].data_type)
                },
            );
            if !has_key && self.rough_rows(&right)? > SMALL_TABLE {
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
        if sel.joins.is_empty() || order_by.is_empty() {
            return Ok(None);
        }
        let ctes = CteMap::new();
        let Some(join) = self.plan_ordered_join(sel, params, &ctes, order_by, limit)? else {
            return Ok(None);
        };
        let (table, qual) = (&*join.table, join.qual.as_str());
        let (names, types) = (column_bindings(table, qual), column_types(table));
        let condition = match &join.condition {
            Some(c) => Some(self.resolve_condition(c, "WHERE", &names, &types, &ctes)?),
            None => None,
        };
        let condition =
            (condition.as_deref()).map(|c| self.condition_for_indexes((table, qual), c, params));
        let condition = condition.as_deref();
        let (alias, wanted) = (alias_of(&sel.from[0]), Some(join.wanted));
        self.with_view(|view| {
            let env = RowEnv::empty(params, &self.branch);
            let planning = Planning {
                view,
                env: &env,
                interrupt: &self.interrupt,
                max_lookup_cost: u64::MAX,
            };
            let base = plan_table_scan(&planning, table, alias, condition, order_by, wanted)?;
            let scan = plan_ordered_scan(table, alias, condition, order_by, wanted, &base);
            let Some(mut scan) = scan else {
                return Ok(None);
            };
            scan.may_give_up();
            Ok(scan
                .may_pay_off(view, table, &env)?
                .then(|| scan.describe()))
        })
    }
}

fn alias_of(tf: &TableFactor) -> Option<&str> {
    match tf {
        TableFactor::Table { alias, .. } => alias.as_deref(),
        _ => None,
    }
}

#[cfg(test)]
thread_local! {
    /// How many rows of the first table were joined, for each time that it started over. Ends with
    /// `usize::MAX` if it gave up.
    static JOINED: RefCell<Vec<usize>> = const { RefCell::new(Vec::new()) };
}

#[cfg(test)]
mod tests {
    use super::*;
    use kvist_store::{SimIo, StoreConfig, SystemClock};

    const ALL: usize = usize::MAX;

    #[test]
    fn only_a_few_rows_are_joined() {
        let store = KvistStore::open_with_io(
            Arc::new(SimIo::new()),
            Arc::new(SimIo::new()),
            Arc::new(SystemClock),
            StoreConfig::default(),
        )
        .unwrap();
        let mut s = Session::new(store, "main");
        // The newest 50 orders have no user, and every 10th has a tag. Tag 7 is only on old orders.
        s.execute_sql(
            "CREATE TABLE users (id INT PRIMARY KEY, name TEXT);
             CREATE TABLE orders (id INT8 PRIMARY KEY, user_id INT, org INT, at INT8);
             CREATE TABLE tags (order_id INT8, tag INT, PRIMARY KEY (order_id, tag));
             CREATE TABLE big (id INT PRIMARY KEY, other INT);
             INSERT INTO users SELECT i, 'user ' || i FROM generate_series(1, 5000) i;
             INSERT INTO big SELECT i, i FROM generate_series(1, 3000) i;
             INSERT INTO orders SELECT i, CASE WHEN i <= 19950 THEN 1 + i % 5000 END, i % 100, i
                 FROM generate_series(1, 20000) i;
             INSERT INTO tags SELECT i, 1 FROM generate_series(10, 20000, 10) i;
             INSERT INTO tags SELECT i, 7 FROM generate_series(1, 100) i;
             CREATE INDEX ON orders (at); CREATE INDEX ON orders (org, at)",
        )
        .unwrap();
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
                (
                    "LEFT JOIN users u ON u.id = o.user_id WHERE u.name = 'none'",
                    &[20, 160, 1280, ALL],
                    ALL,
                ),
                (
                    "JOIN tags t ON t.order_id = o.id WHERE t.tag = 7",
                    &[20, 160, 1280, ALL],
                    ALL,
                ),
                // Nothing is left to read after 200 rows.
                (
                    "JOIN tags t ON t.order_id = o.id AND t.tag = 7 WHERE o.org = 7",
                    &[20, 160, 200],
                    1_500,
                ),
                // These would read the other side again and again.
                ("JOIN big b ON b.other = o.id", &[], ALL),
                ("LEFT JOIN big b ON b.other = o.id", &[20], ALL),
                ("JOIN (SELECT * FROM users) u ON u.id = o.user_id", &[], ALL),
                (
                    "LEFT JOIN users u ON u.id = o.user_id WHERE 1 = 0",
                    &[],
                    ALL,
                ),
            ] {
                let sql = format!("SELECT * FROM orders o {sql} ORDER BY o.at DESC LIMIT 20");
                let keys = |s: &Session| s.tx.as_ref().map_or(0, |tx| tx.read_keys.take().len());
                keys(&s);
                JOINED.take();
                s.execute_sql(&sql).unwrap();
                assert_eq!(JOINED.take(), joined, "{sql}");
                let keys = keys(&s);
                assert!(keys <= reads, "{sql} read {keys} rows");
            }
        }
    }
}
