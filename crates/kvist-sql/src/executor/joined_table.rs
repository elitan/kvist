//! Reading only the rows of a table in a join that can match, by key.

use std::iter::repeat;

use super::computed_keys::equal_sides;
use super::first_table::{and, max_lookup_cost};
use super::known_keys::OtherRows;
use super::select::{Bindings, column_of, for_each_child};
use super::*;
use crate::key_filter::KeyColumn;
use crate::key_lookup::{KnownRows, has_one_key, has_one_key_per_value};
use crate::partial_index::has_entries_for_all;
use crate::planner::{KeySlot, matches_key_slot};
use crate::typing::static_type;

/// Can equal values of these types be compared by key? Others may need a conversion first.
pub(super) fn same_kind(a: &DataType, b: &DataType) -> bool {
    let is_exact_number = |t: &DataType| {
        matches!(
            t,
            DataType::Int2 | DataType::Int4 | DataType::Oid | DataType::Int8 | DataType::Numeric
        )
    };
    a == b || is_exact_number(a) && is_exact_number(b)
}

/// The conditions that a row on the right side of `join` has to meet together with one on the left.
pub(super) fn conditions<'a>(join: &'a Join, early: Option<&'a EarlyWhere<'_>>) -> Vec<&'a Expr> {
    let mut conjuncts = Vec::new();
    if let Some(on) = &join.on {
        split_and_conjuncts(on, &mut conjuncts);
    }
    // After a LEFT join, `WHERE` also applies to the rows without a match.
    if let Some(early) = early
        && matches!(join.join_type, JoinType::Inner | JoinType::Cross)
        && !join.has_using()
    {
        let own = conjuncts.len();
        for c in early.all() {
            if !conjuncts[..own].iter().any(|o| std::ptr::eq(*o, c)) {
                conjuncts.push(c);
            }
        }
    }
    conjuncts
}

/// True if `expr` references a column that is not in `names` (e.g. an outer query column).
fn uses_outer_refs(expr: &Expr, names: &Bindings) -> bool {
    !has_names(expr, names)
}

/// Does `expr` use a column of the tables in `left`?
pub(super) fn uses_left(expr: &Expr, left: &[Relation]) -> bool {
    let mut found = left.iter().any(|rel| column_of(expr, &rel.0).is_some());
    for_each_child(expr, &mut |e| found = found || uses_left(e, left));
    found
}

/// Table in `left`, its column, and the column on the right side of the join that has to be equal: those
/// of `USING`, and those in `conjuncts`. A name that several tables have means the first of them, as
/// everywhere.
pub(super) fn equal_pairs(
    left: &[Relation],
    using: &[String],
    conjuncts: &[&Expr],
    names: &[(Option<String>, String)],
) -> Vec<(usize, usize, usize)> {
    let mut pairs = Vec::new();
    for name in using {
        let position = |of: &[(Option<String>, String)]| {
            of.iter().position(|(_, c)| c.eq_ignore_ascii_case(name))
        };
        for (t, rel) in left.iter().enumerate() {
            pairs.extend(
                position(&rel.0)
                    .zip(position(names))
                    .map(|(l, r)| (t, l, r)),
            );
        }
    }
    for c in conjuncts {
        if let Expr::Binary {
            left: a,
            op: BinaryOp::Eq,
            right: b,
        } = c
        {
            let on_left = |e| {
                let mut tables = left.iter().enumerate();
                tables.find_map(|(t, rel)| Some((t, column_of(e, &rel.0)?)))
            };
            let ((t, l), other) = match (on_left(a), on_left(b)) {
                (Some(place), None) => (place, b),
                (None, Some(place)) => (place, a),
                _ => continue,
            };
            pairs.extend(column_of(other, names).map(|r| (t, l, r)));
        }
    }
    pairs
}

/// True when `pairs` binds all columns of `table`'s primary key or of a unique, non-partial,
/// non-deferrable B-Tree index to a single non-NULL tuple across all rows in `left`, so at most
/// one row of `table` can match.
fn has_single_unique_join_key(
    left: &[Relation],
    table: &TableSchema,
    pairs: &[(usize, usize, usize)],
) -> bool {
    let key_is_single = |cols: &[usize]| -> bool {
        !cols.is_empty()
            && cols.iter().all(|&r| {
                let r_ty = &table.columns[r].data_type;
                if !has_one_key_per_value(r_ty) {
                    return false;
                }
                pairs.iter().any(|&(t, l, pr)| {
                    if pr != r || t >= left.len() || !same_kind(&left[t].1[l], r_ty) {
                        return false;
                    }
                    let rows = &left[t].2;
                    let Some(first_row) = rows.first() else {
                        return false;
                    };
                    let first = &first_row[l];
                    !matches!(first, Value::Null | Value::NotLoaded { .. })
                        && !first.has_other_keys()
                        && rows[1..].iter().all(|row| {
                            !matches!(row[l], Value::NotLoaded { .. }) && row[l] == *first
                        })
                })
            })
    };
    if table.has_pk_row_key() && key_is_single(&table.primary_key) {
        return true;
    }
    table
        .indexes
        .iter()
        .any(|idx| idx.is_unique_key() && !idx.deferrable && key_is_single(&idx.columns))
}

/// The table on the right side of a join.
pub(super) struct RightTable<'a> {
    pub factor: &'a TableFactor,
    pub qual: &'a str,
    pub table: &'a TableSchema,
    pub names: &'a Bindings,
    /// Roughly how many it has, once estimated. `None` while the unique-key join path runs without
    /// calling `rough_rows`.
    pub rows: Option<u64>,
    /// See [`conditions`].
    pub conjuncts: Vec<&'a Expr>,
    /// See [`equal_pairs`].
    pub pairs: Vec<(usize, usize, usize)>,
    /// More tables on the left side for `pairs`, see [`Session::computed_values`].
    pub computed: Vec<Relation>,
    /// Right-side expression-index predicates derived from `left` (e.g. `lower(u2.email) IN (...)`).
    pub expr_conditions: Vec<Expr>,
}

/// How to find the rows of a table that can match those of other tables.
pub(super) struct JoinedKeys {
    condition: Expr,
    known_rows: Vec<KnownRows>,
    pub plan: ScanPlan,
}

impl Session {
    /// Read the right side of `join`, or only the rows of it that can match those of the tables in
    /// `left`. `filter` has the conditions of `WHERE`, and which of them were applied, if those on the
    /// right side can be applied now.
    #[allow(clippy::too_many_arguments)]
    pub(super) fn scan_joined_table(
        &self,
        left: &[Relation],
        join: &Join,
        early: Option<&EarlyWhere<'_>>,
        columns: Option<&UsedNames<'_>>,
        filter: Option<(&[&Expr], &mut [bool])>,
        // If any rows will do, this many are enough.
        limit: Option<usize>,
        params: &[Value],
        ctes: &CteMap,
    ) -> SqlResult<Relation> {
        let right = &join.right;
        if limit.is_none()
            && let Some(early) = early
            && let Some(rel) = self.scan_joined_query(left, join, early, columns, ctes)?
        {
            return Ok(rel);
        }
        // With a primary key, `ctid` is the position in a full scan.
        if limit.is_none()
            && !self.needs_ctid.get()
            && let Some((qual, table)) = self.plain_table(right, ctes)?
        {
            let names = column_bindings(&table, qual);
            let conjuncts = conditions(join, early);
            let mut pairs = equal_pairs(left, &join.using, &conjuncts, &names);
            let mut cached_rows: Option<u64> = None;
            let mut computed = Vec::new();
            let mut expr_conditions = Vec::new();
            if !matches!(join.join_type, JoinType::Right | JoinType::Full) {
                let columns = (&names[..], &column_types(&table)[..]);
                for (column, values) in self.computed_values(
                    left,
                    &conjuncts,
                    columns,
                    || {
                        let rows = match cached_rows {
                            Some(rows) => rows,
                            None => {
                                let rows = self.rough_rows(&table)?;
                                cached_rows = Some(rows);
                                rows
                            }
                        };
                        // As for the key filters: with more rows, most of the table has a match.
                        Ok(rows / 2)
                    },
                    params,
                    ctes,
                )? {
                    pairs.push((left.len() + computed.len(), 0, column));
                    computed.push(values);
                }
                if table
                    .indexes
                    .iter()
                    .any(|i| i.method == IndexMethod::BTree && i.is_expression_index())
                {
                    expr_conditions = self.expr_join_conditions(
                        left,
                        &conjuncts,
                        (&table, qual, &names, columns.1),
                        || {
                            let rows = match cached_rows {
                                Some(rows) => rows,
                                None => {
                                    let rows = self.rough_rows(&table)?;
                                    cached_rows = Some(rows);
                                    rows
                                }
                            };
                            Ok(max_lookup_cost(rows).max(FEW_LOOKUPS))
                        },
                        params,
                        ctes,
                    )?;
                }
            }
            let single_unique =
                cached_rows.is_none() && has_single_unique_join_key(left, &table, &pairs);
            let max_cost = if single_unique {
                FEW_LOOKUPS
            } else {
                let rows = match cached_rows {
                    Some(rows) => rows,
                    None => {
                        let rows = self.rough_rows(&table)?;
                        cached_rows = Some(rows);
                        rows
                    }
                };
                max_lookup_cost(rows)
            };
            let mut table = RightTable {
                factor: right,
                qual,
                table: &table,
                rows: cached_rows,
                pairs,
                computed,
                expr_conditions,
                names: &names,
                conjuncts,
            };
            if let Some(early) = early
                && let Some(keys) = self.plan_joined_keys(left, &table, early, max_cost)?
                && let Some(rel) = self.scan_joined_keys(&table, keys, early, columns, ctes)?
            {
                return Ok(rel);
            }
            let rows = match table.rows {
                Some(rows) => rows,
                None => {
                    let rows = self.rough_rows(table.table)?;
                    table.rows = Some(rows);
                    rows
                }
            };
            if let Some(budget) = early.and_then(|e| e.budget) {
                budget.spend(rows / STREAMED_ROWS_PER_LOOKUP)?;
            }
            if !self.is_tracking_reads() {
                let keys = match join.join_type {
                    JoinType::Right | JoinType::Full => Vec::new(),
                    _ => self.key_filters(left, &table)?,
                };
                let of_joins = early.filter(|_| filter.is_some()).map(|e| &e.of_joins);
                let of_joins = of_joins.into_iter().flatten().map(|c| &**c);
                let (conjuncts, used) = filter.unwrap_or_default();
                let all: Vec<&Expr> = conjuncts.iter().copied().chain(of_joins).collect();
                // `join_commas` checks those that are compiled: there they must not fail.
                let is_comma = join.join_type == JoinType::Cross;
                let is_later = |c: &Expr| {
                    is_comma && compile_expr(c, &names, params).is_some() || uses_left(c, left)
                };
                let of_left: Vec<bool> = all.iter().map(|c| is_later(c)).collect();
                let scan = |all: &[&Expr], used: &mut [bool]| {
                    let mut skip: Vec<bool> = (used.iter().chain(repeat(&false)))
                        .zip(&of_left[..all.len()])
                        .map(|(u, l)| *u || *l)
                        .collect();
                    let rel = self.try_streaming_filtered_scan(
                        (qual, table.table),
                        columns,
                        all,
                        &mut skip,
                        &keys,
                        params,
                        ctes,
                    )?;
                    for ((used, done), of_left) in used.iter_mut().zip(skip).zip(&of_left) {
                        *used |= rel.is_some() && done && !of_left;
                    }
                    Ok(rel)
                };
                let rel = match scan(&all, used) {
                    // Maybe for a row that `ON` is not checked for, which must not fail.
                    Err(e) if all.len() > conjuncts.len() => {
                        self.if_retry_may_help(e)?;
                        scan(conjuncts, used)?
                    }
                    res => res?,
                };
                if let Some(rel) = rel {
                    return Ok(rel);
                }
            }
        }
        self.scan_table_factor(right, columns, None, &[], limit, params, ctes, None, &[])
    }

    /// What tells for a row of the table `right` that it has no match in `left`. Empty if a lookup for
    /// each row is not worth it.
    pub(super) fn key_filters(
        &self,
        left: &[Relation],
        right: &RightTable<'_>,
    ) -> SqlResult<Vec<KeyFilter>> {
        debug_assert!(right.rows.is_some());
        let Some(right_rows) = right.rows else {
            return Ok(Vec::new());
        };
        let mut filters = Vec::new();
        for (t, (_, types, rows)) in left.iter().chain(&right.computed).enumerate() {
            let columns: Vec<KeyColumn> = (right.pairs.iter())
                .filter(|(of, _, _)| *of == t)
                .filter_map(|&(_, l, r)| {
                    KeyColumn::new((l, &types[l]), (r, &right.table.columns[r].data_type))
                })
                .collect();
            // With more rows on the left, few of the table are without a match.
            if !columns.is_empty() && rows.len() as u64 <= right_rows / 2 {
                filters.push(KeyFilter::new(columns, rows, &self.interrupt)?);
            }
        }
        Ok(filters)
    }

    /// How to find only the rows of the table `right` that can match those of the tables in `left`.
    /// `None` if finding them by key is not faster than reading the table, or if it costs more than
    /// `max_cost`.
    pub(super) fn plan_joined_keys(
        &self,
        left: &[Relation],
        right: &RightTable<'_>,
        early: &EarlyWhere<'_>,
        mut max_cost: u64,
    ) -> SqlResult<Option<JoinedKeys>> {
        let (qual, table) = (right.qual, right.table);
        if let Some(budget) = early.budget {
            max_cost = max_cost.min(budget.left());
        }
        let condition = self.joined_rows_condition(left, right, early, max_cost)?;
        let Some((condition, known_rows)) = condition else {
            return Ok(None);
        };
        let params = early.params;
        let reads = OuterReads::default();
        let bound = bind_outer_refs(&condition, table, Some(qual), &early.outer, &reads);
        let plan =
            match self.plan_early_scan(table, qual, Some(&bound), params, max_cost, &known_rows) {
                Ok((plan, finds_few_rows)) => {
                    // The scan notes itself what it uses the values for.
                    reads.not_used();
                    if !finds_few_rows {
                        return Ok(None);
                    }
                    plan
                }
                // A key could not be computed. That may be due to the values.
                Err(e) => {
                    drop(reads);
                    return self.if_retry_may_help(e).map(|()| None);
                }
            };
        if let Some(budget) = early.budget {
            budget.spend(self.lookup_cost(table, &plan, params)?)?;
        }
        let has_one_key = self.has_one_key(table, &plan, params);
        Ok(has_one_key.then_some(JoinedKeys {
            condition,
            known_rows,
            plan,
        }))
    }

    /// Read the rows of the table `right` by `keys`. `None` if that does not work.
    pub(super) fn scan_joined_keys(
        &self,
        right: &RightTable<'_>,
        JoinedKeys {
            condition,
            known_rows,
            ..
        }: JoinedKeys,
        early: &EarlyWhere<'_>,
        columns: Option<&UsedNames<'_>>,
        ctes: &CteMap,
    ) -> SqlResult<Option<Relation>> {
        let (factor, params) = (right.factor, early.params);
        let scan = self.scan_in_mode(early.scan_mode(), || {
            self.scan_table_factor(
                factor,
                columns,
                Some(&condition),
                &[],
                None,
                params,
                ctes,
                None,
                &known_rows,
            )
        });
        let (names, types, mut rows) = match scan {
            Ok(rel) => rel,
            // A key could not be computed.
            Err(e) => return self.if_retry_may_help(e).map(|()| None),
        };
        // The scan may find more rows, and leaves out large columns of those.
        let Ok(condition) = self.resolve_condition(&condition, "WHERE", &names, &types, ctes)
        else {
            return Ok(None);
        };
        let mut conjuncts = Vec::new();
        split_and_conjuncts(&condition, &mut conjuncts);
        let mut filter = EarlyFilter::default();
        let mut uncompiled = Vec::new();
        for c in conjuncts {
            if !filter.add(early, c, &names) {
                // Expression-index join filters (e.g. `lower(u2.email) IN (...)`) only reference
                // `right` columns and are evaluated directly on the live candidate rows.
                if !right.expr_conditions.is_empty() && !uses_outer_refs(c, &names) {
                    uncompiled.push(c);
                } else {
                    return Ok(None);
                }
            }
        }
        filter.keep_own(&mut rows, &self.interrupt)?;
        filter.keep_by_outer(&mut rows, &self.interrupt)?;
        if !uncompiled.is_empty() && !rows.is_empty() {
            let mut kept = Vec::with_capacity(rows.len());
            for row in rows {
                self.interrupt.tick()?;
                let env = RowEnv {
                    col_names: &names,
                    values: &row,
                    types: &types,
                    params,
                    active_branch: &self.branch,
                    outer: &[],
                };
                let mut ok = true;
                for c in &uncompiled {
                    match self.eval_expr_full(c, &env, ctes).and_then(|v| v.as_bool()) {
                        Ok(Some(true)) => {}
                        Ok(_) => {
                            ok = false;
                            break;
                        }
                        Err(e) => {
                            self.if_retry_may_help(e)?;
                            // Keep the row so the real join condition decides whether it fails.
                            break;
                        }
                    }
                }
                if ok {
                    kept.push(row);
                }
            }
            rows = kept;
        }
        Ok(Some((names, types, rows)))
    }

    /// Is there only one key for a value that `plan` looks up? For others it reads the whole table.
    pub(super) fn has_one_key(
        &self,
        table: &TableSchema,
        plan: &ScanPlan,
        params: &[Value],
    ) -> bool {
        let (data_type, value) = match plan {
            ScanPlan::PkLookup { pk_expr, .. } => {
                (&table.columns[table.primary_key[0]].data_type, pk_expr)
            }
            ScanPlan::IndexScan {
                index_id, key_expr, ..
            } => {
                let index = table.indexes.iter().find(|i| i.id == *index_id);
                let Some(dt) = index.and_then(|i| i.leading_type(table)) else {
                    return false;
                };
                (dt, key_expr)
            }
            _ => return true,
        };
        let env = RowEnv::empty(params, &self.branch);
        has_one_key(value, data_type, &env)
    }

    /// Build right-side lookup predicates (`right_expr = val` / `right_expr IN (...)` / `false`)
    /// from join equalities whose right side matches an expression B-Tree index slot on `table`.
    #[allow(clippy::too_many_arguments)]
    fn expr_join_conditions(
        &self,
        left: &[Relation],
        conjuncts: &[&Expr],
        (table, qual, names, types): (&TableSchema, &str, &Bindings, &[DataType]),
        mut max_rows: impl FnMut() -> SqlResult<u64>,
        params: &[Value],
        ctes: &CteMap,
    ) -> SqlResult<Vec<Expr>> {
        let raw_right_filter = conjuncts
            .iter()
            .copied()
            .filter(|c| !uses_left(c, left) && !uses_outer_refs(c, names))
            .fold(None, |acc, c| and(acc, c.clone()));
        let right_filter = raw_right_filter
            .as_ref()
            .map(|c| self.condition_for_indexes((table, qual), c, params));
        let env = RowEnv::empty(params, &self.branch);
        let expr_slots: Vec<KeySlot> = table
            .indexes
            .iter()
            .filter(|i| {
                i.method == IndexMethod::BTree
                    && i.is_expression_index()
                    && has_entries_for_all(i, table, Some(qual), right_filter.as_deref(), &env)
            })
            .filter_map(|i| KeySlot::of_index(Some(i), table))
            .flatten()
            .filter(|s| matches!(s, KeySlot::Expr { .. }))
            .collect();
        if expr_slots.is_empty() {
            return Ok(Vec::new());
        }
        let mut out = Vec::new();
        let tables: Vec<&Bindings> = (left.iter()).map(|t| &t.0[..]).chain([names]).collect();
        for cond in conjuncts {
            let Some([a, b]) = equal_sides(cond, &tables) else {
                continue;
            };
            if b.0 != left.len() || column_of(b.1, names).is_some() {
                continue;
            }
            let (left_names, left_types, rows) = &left[a.0];
            let max_left = max_rows()?;
            if rows.len() as u64 > max_left && !rows.is_empty() {
                continue;
            }
            let both = [&left_names[..], names].concat();
            let both_types = [&left_types[..], types].concat();
            let resolved = match self.resolve_condition(cond, "WHERE", &both, &both_types, ctes) {
                Ok(c) => c,
                Err(e) if e.is_needs_offload() => return Err(e),
                Err(_) => continue,
            };
            let Some([(_, left_expr), (_, right_expr)]) =
                equal_sides(&resolved, &[left_names, names])
            else {
                continue;
            };
            let Some(slot) = expr_slots
                .iter()
                .copied()
                .find(|&s| matches_key_slot(right_expr, s, table, Some(qual), false))
            else {
                continue;
            };
            let Some(slot_ty) = slot.data_type(table) else {
                continue;
            };
            if !has_one_key_per_value(slot_ty) {
                continue;
            }
            let Some(left_ty) = self.with_types(left_names, left_types, ctes, |env| {
                static_type(left_expr, env)
            }) else {
                continue;
            };
            if !same_kind(&left_ty, slot_ty) {
                continue;
            }
            let from = (&left_names[..], &left_types[..], &rows[..]);
            let Ok(values) = self.key_values(left_expr, from, &[], params, ctes)? else {
                continue;
            };
            let max_vals = max_left.max(FEW_LOOKUPS);
            let mut distinct = BTreeMap::new();
            let mut key = Vec::new();
            let mut too_many = false;
            for v in values {
                self.interrupt.tick()?;
                if v.loaded()?.is_null() {
                    continue;
                }
                key.clear();
                encode_sort_key(std::slice::from_ref(&v), &mut key);
                if !distinct.contains_key(&key) {
                    if distinct.len() as u64 >= max_vals {
                        too_many = true;
                        break;
                    }
                    distinct.insert(key.clone(), v);
                }
            }
            if too_many {
                continue;
            }
            let list: Vec<Expr> = distinct.into_values().map(Expr::Literal).collect();
            let pred = match list.len() {
                0 => Expr::Literal(Value::Bool(false)),
                1 => Expr::Binary {
                    left: Box::new(right_expr.clone()),
                    op: BinaryOp::Eq,
                    right: Box::new(list.into_iter().next().unwrap()),
                },
                _ => Expr::InList {
                    expr: Box::new(right_expr.clone()),
                    list,
                    negated: false,
                },
            };
            out.push(pred);
        }
        Ok(out)
    }

    /// A condition on the right side of `join` alone that holds for all rows that can match those in
    /// `left`. Columns that no lookup can use do not count, nor do those with more than `max_values`
    /// different values on the left. The second part is what is known about several columns together, for
    /// finding the rows only.
    fn joined_rows_condition(
        &self,
        left: &[Relation],
        right: &RightTable<'_>,
        early: &EarlyWhere<'_>,
        max_values: u64,
    ) -> SqlResult<Option<(Expr, Vec<KnownRows>)>> {
        let table = right.table;
        let mut condition: Option<Expr> = None;
        for &c in &right.conjuncts {
            if uses_left(c, left) {
                continue;
            }
            let reads = OuterReads::default();
            let is_early = early.compile(c, right.names, &reads).is_some()
                && (reads.is_empty() || self.may_use_outer(&early.outer));
            // This only looks at the names.
            reads.not_used();
            if is_early {
                condition = and(condition, c.clone());
            }
        }
        for c in &right.expr_conditions {
            condition = and(condition, c.clone());
        }
        // Collecting them and planning with them takes about as long as the lookups, and all of that
        // runs on one core.
        let max_rows = (max_values / 4).max(FEW_LOOKUPS);
        let mut known_rows = Vec::new();
        for (t, (_, types, rows)) in left.iter().chain(&right.computed).enumerate() {
            let equal: Vec<(usize, usize)> = (right.pairs.iter())
                .filter(|(of, _, _)| *of == t)
                .map(|&(_, l, r)| (r, l))
                .collect();
            let others = OtherRows {
                types,
                rows,
                equal: &equal,
            };
            let known = self.known_values((table, right.qual), &others, max_values, max_rows)?;
            condition = known.lists.into_iter().fold(condition, and);
            known_rows.extend(known.rows);
        }
        for extra in self.non_equi_join_conditions(left, right, early, max_values)? {
            condition = and(condition, extra);
        }
        Ok(condition.map(|condition| (condition, known_rows)))
    }
}
