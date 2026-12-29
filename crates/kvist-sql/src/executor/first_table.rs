//! Applying `WHERE` to the first table of `FROM` before it is joined.

use super::parallel_filter::needs_table_check;
use super::*;
use crate::key_lookup::{KnownRows, estimate_cost, has_single_unique_lookup};

/// Up to which cost looking up rows of a table of this size is faster than reading it on all cores.
pub(super) fn max_lookup_cost(rows: u64) -> u64 {
    (rows / STREAMED_ROWS_PER_LOOKUP).max(FEW_LOOKUPS)
}

#[cfg(test)]
thread_local! {
    /// How often [`Session::plan_early_scan`] ran.
    pub(super) static EARLY_PLANS: Cell<usize> = const { Cell::new(0) };
}

impl Session {
    /// Read the first table of the query, without the rows that fail a condition on that table alone.
    /// Conditions that need no further check are marked in `used`.
    pub(super) fn scan_first_table(
        &self,
        early: &EarlyWhere<'_>,
        columns: Option<&UsedNames<'_>>,
        used: &mut [bool],
        // If any rows will do, this many are enough.
        limit: Option<usize>,
        ctes: &CteMap,
    ) -> SqlResult<Relation> {
        let (sel, params) = (early.sel, early.params);
        let first = &sel.from[0];
        if limit.is_some() {
            return self.scan_table_factor(
                first,
                columns,
                None,
                &[],
                limit,
                params,
                ctes,
                None,
                &[],
            );
        }
        let use_outer = self.may_use_outer(&early.outer);
        // Drop the rows that `early` leaves out without other tables.
        let filter = |rows: &mut Vec<Vec<Value>>, names: &[_], types: &[_], used: &[bool]| {
            let filter = self.early_filter(early, (names, types), names.len(), used, ctes)?;
            filter.keep_own(rows, &self.interrupt)?;
            if use_outer {
                filter.keep_by_outer(rows, &self.interrupt)
            } else {
                filter.outer_reads.not_used();
                Ok(())
            }
        };
        let all_inner = sel.joins.iter().all(|j| j.join_type == JoinType::Inner);
        let mut condition: Option<Expr> = None;
        let mut mode = ScanMode::Any;
        if let Some((qual, table)) = self.plain_table(first, ctes)? {
            mode = early.scan_mode();
            let names = column_bindings(&table, qual);
            // Conditions that are the same for all rows go first: a key may only be valid if they
            // hold.
            let mut any_row = vec![Vec::new()];
            filter(&mut any_row, &[], &[], used)?;
            if any_row.is_empty() {
                let types = table.columns.iter().map(|c| c.data_type.clone());
                return Ok((names, types.collect(), Vec::new()));
            }
            for c in early.on_last(&names, names.len(), used) {
                condition = and(condition, c.clone());
            }
            // Many rows are faster to read from the table than through an index. For lateral joins,
            // reading them is the smaller part.
            let has_lateral = sel.joins.iter().any(|j| is_lateral(&j.right));
            let has_filter = || {
                condition.is_some()
                    || (early.all().zip(early.used_of_all(used)))
                        .any(|(c, used)| !used && needs_table_check(c, &names, params))
            };
            if !has_lateral && (all_inner || has_filter()) {
                let reads = OuterReads::default();
                let bound = (condition.as_ref().filter(|_| use_outer))
                    .map(|c| bind_outer_refs(c, &table, Some(qual), &early.outer, &reads));
                let bound = bound.as_ref().or(condition.as_ref());
                let single_unique = bound.is_some_and(|c| {
                    has_single_unique_lookup(
                        &table,
                        Some(qual),
                        c,
                        &RowEnv::empty(params, &self.branch),
                    )
                });
                let max_cost = if single_unique {
                    FEW_LOOKUPS
                } else {
                    max_lookup_cost(self.rough_rows(&table)?)
                };
                let plan = match self.plan_early_scan(&table, qual, bound, params, max_cost, &[]) {
                    Ok(plan) => {
                        // Each way to read the table notes itself what it uses the values for.
                        reads.not_used();
                        Some(plan)
                    }
                    // A key could not be computed. That may be due to the outer values.
                    Err(e) => self.if_retry_may_help(e).map(|()| None)?,
                };
                if !matches!(plan, Some((_, true))) {
                    let conjuncts: Vec<&Expr> = early.all().collect();
                    let mut used_of_all = early.used_of_all(used);
                    let scan = |conjuncts: &[&Expr], used: &mut [bool]| {
                        let table = (qual, &*table);
                        self.try_streaming_filtered_scan(
                            table,
                            columns,
                            conjuncts,
                            used,
                            &[],
                            params,
                            ctes,
                        )
                    };
                    let rows = match scan(&conjuncts, &mut used_of_all) {
                        // Maybe for a row that `ON` is not checked for, which must not fail.
                        Err(e) if !early.of_joins.is_empty() => {
                            self.if_retry_may_help(e)?;
                            used_of_all = early.used_of_all(used);
                            scan(&conjuncts[..used.len()], &mut used_of_all[..used.len()])
                        }
                        rows => rows,
                    };
                    match rows {
                        Ok(None) => {}
                        Ok(Some((names, types, mut rows))) => {
                            filter(&mut rows, &names, &types, &used_of_all)?;
                            used.copy_from_slice(&used_of_all[..used.len()]);
                            return Ok((names, types, rows));
                        }
                        // Maybe for a row without a match, which must not fail.
                        Err(e) if !all_inner => self.if_retry_may_help(e)?,
                        Err(e) => return Err(e),
                    }
                }
                if matches!(
                    plan,
                    None | Some((ScanPlan::IndexRangeScan { index: Some(_), .. }, false))
                ) {
                    condition = None;
                }
            }
        } else if let Some(condition) = self.conditions_on_derived(first, early, used, ctes)? {
            // This runs again without them if it has to.
            let condition = Some(&condition);
            let (names, types, mut rows) = self.scan_table_factor(
                first,
                columns,
                condition,
                &[],
                None,
                params,
                ctes,
                None,
                &[],
            )?;
            filter(&mut rows, &names, &types, used)?;
            return Ok((names, types, rows));
        }
        let scan = |c| {
            self.scan_in_mode(mode, || {
                self.scan_table_factor(first, columns, c, &[], None, params, ctes, None, &[])
            })
        };
        let (names, types, mut rows) = match scan(condition.as_ref()) {
            // Maybe only the key is invalid, and other conditions leave out all rows. An outer value
            // in it still counts as read.
            Err(e) if condition.is_some() => {
                self.if_retry_may_help(e)?;
                scan(None)?
            }
            res => res?,
        };
        filter(&mut rows, &names, &types, used)?;
        Ok((names, types, rows))
    }

    /// May the scan that failed with `e` work without the condition? Not if the statement was stopped
    /// or has to run again.
    pub(super) fn if_retry_may_help(&self, e: SqlError) -> SqlResult<()> {
        if matches!(
            e,
            SqlError::ColumnNotRead { .. } | SqlError::Store(_) | SqlError::OutOfMemory(_)
        ) {
            return Err(e);
        }
        self.interrupt.check()
    }

    /// Call `scan` for a plain table.
    pub(super) fn scan_in_mode<T>(&self, mode: ScanMode, scan: impl FnOnce() -> T) -> T {
        let _mode = CellGuard::set(&self.scan_mode, mode);
        scan()
    }

    /// Call `run` for a query whose result becomes a set. If this only selects columns of a table, all
    /// cores take them out of the rows. The result is the same as without this.
    pub(super) fn for_a_set<T>(&self, run: impl FnOnce() -> T) -> T {
        let _makes_set = CellGuard::set(&self.makes_set, true);
        run()
    }

    /// Roughly how many rows `table` has.
    pub(super) fn rough_rows(&self, table: &TableSchema) -> SqlResult<u64> {
        let start = row_prefix(table.id);
        let end = next_prefix(&start);
        let few = FEW_PENDING_WRITES;
        self.with_view(|v| rough_size(v, Some(&start), end.as_deref(), few))
    }

    /// How to find the rows of `table` that meet `condition`, and whether that is faster than
    /// reading the table on all cores.
    #[allow(clippy::too_many_arguments)]
    pub(super) fn plan_early_scan(
        &self,
        table: &TableSchema,
        qual: &str,
        condition: Option<&Expr>,
        params: &[Value],
        max_lookup_cost: u64,
        known_rows: &[KnownRows],
    ) -> SqlResult<(ScanPlan, bool)> {
        #[cfg(test)]
        EARLY_PLANS.set(EARLY_PLANS.get() + 1);
        let condition = condition.map(|c| self.condition_for_indexes((table, qual), c, params));
        let condition = condition.as_deref();
        self.with_view(|view| {
            let stats_lookup = self.stats_lookup();
            let planning = Planning {
                view,
                env: &RowEnv::empty(params, &self.branch),
                interrupt: &self.interrupt,
                max_lookup_cost,
                known_rows,
                stats: Some(&stats_lookup),
            };
            let plan = plan_table_scan(&planning, table, Some(qual), condition, &[], None)?;
            let finds_few_rows = match &plan {
                ScanPlan::PkLookup { .. } | ScanPlan::KeyLookup(_) => true,
                ScanPlan::IndexScan { .. }
                | ScanPlan::IndexRangeScan { .. }
                | ScanPlan::AnyOf(_) => {
                    estimate_cost(&planning, table, &plan, false)? <= max_lookup_cost
                }
                _ => false,
            };
            Ok((plan, finds_few_rows))
        })
    }

    /// What a `plan` that finds a few rows costs, as a number of rows found by their key.
    pub(super) fn lookup_cost(
        &self,
        table: &TableSchema,
        plan: &ScanPlan,
        params: &[Value],
    ) -> SqlResult<u64> {
        if let ScanPlan::KeyLookup(lookup) = plan {
            return Ok(lookup.cost);
        }
        self.with_view(|view| {
            let stats_lookup = self.stats_lookup();
            let planning = Planning {
                view,
                env: &RowEnv::empty(params, &self.branch),
                interrupt: &self.interrupt,
                max_lookup_cost: u64::MAX,
                known_rows: &[],
                stats: Some(&stats_lookup),
            };
            estimate_cost(&planning, table, plan, false)
        })
    }

    /// The table that `tf` names, if it is a plain table as of now, and the qualifier of its columns.
    pub(super) fn plain_table<'a>(
        &self,
        tf: &'a TableFactor,
        ctes: &CteMap,
    ) -> SqlResult<Option<(&'a str, Arc<TableSchema>)>> {
        let TableFactor::Table {
            schema,
            name,
            as_of: None,
            alias,
        } = tf
        else {
            return Ok(None);
        };
        let schema = schema.as_deref();
        let is_system = is_system_name(schema, name)
            || schema.is_none() && ctes.contains_key(&name.to_ascii_lowercase());
        // Views hide tables.
        if is_system || self.is_view(schema, name)? {
            return Ok(None);
        }
        let table = self.resolve_table_cached(schema, name)?;
        if let Some(t) = &table {
            if self.rls_enforced(t)? {
                return Ok(None);
            }
            if self.is_as_of_pinned() {
                let head_snap = self.store.read_branch(&self.branch)?;
                let head_view = DbScopedView {
                    inner: &head_snap,
                    prefix: &self.db_prefix,
                };
                if let Some(head_tbl) = load_table_in_schema(&head_view, &t.schema, &t.name)?
                    && head_tbl.row_security_enabled
                    && self.rls_enforced(&head_tbl)?
                {
                    return Ok(None);
                }
            }
        }
        let table = table.filter(|t| !t.is_unpopulated_matview());
        Ok(table.map(|t| (alias.as_deref().unwrap_or(name), t)))
    }

    pub(super) fn is_view(&self, schema: Option<&str>, name: &str) -> SqlResult<bool> {
        let path = schema.map_or_else(|| self.search_path(), |s| vec![s.to_string()]);
        for s in &path {
            if self.with_view(|v| Ok(load_view_in_schema(v, s, name)?.is_some()))? {
                return Ok(true);
            }
        }
        Ok(false)
    }
}

pub(crate) fn and(a: Option<Expr>, b: Expr) -> Option<Expr> {
    Some(match a {
        None => b,
        Some(a) => Expr::Binary {
            left: Box::new(a),
            op: BinaryOp::And,
            right: Box::new(b),
        },
    })
}
