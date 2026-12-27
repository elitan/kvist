//! Reading only the rows of a table in a join that can match, by key.

use std::iter::repeat;

use super::catalog_tables::ReadBefore;
use super::first_table::{and, max_lookup_cost};
use super::known_keys::OtherRows;
use super::select::{column_of, for_each_child};
use super::*;
use crate::key_filter::KeyColumn;
use crate::key_lookup::{KnownRows, has_one_key};
use crate::parser::may_be_named;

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
        && join.using.is_empty()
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

/// Does `expr` use a column of the tables in `left`? The names of columns do not have the schema of
/// their table, so with tables of the same name in two schemas, a column can seem to be on the right
/// side as well. It means the first table, unless it is written with `schema`, that of the right one.
pub(super) fn uses_left(expr: &Expr, left: &[Relation], schema: &str) -> bool {
    let is_on_right = matches!(expr, Expr::CompoundIdent(parts)
        if parts.len() > 2 && parts[parts.len() - 3].eq_ignore_ascii_case(schema));
    let mut found = !is_on_right && left.iter().any(|rel| column_of(expr, &rel.0).is_some());
    for_each_child(expr, &mut |e| found = found || uses_left(e, left, schema));
    found
}

/// Table in `left`, its column, and the column on the right side of `join` that has to be equal. A
/// name that several tables have means the first of them, as everywhere.
pub(super) fn equal_pairs(
    left: &[Relation],
    join: &Join,
    conjuncts: &[&Expr],
    names: &[(Option<String>, String)],
) -> Vec<(usize, usize, usize)> {
    let mut pairs = Vec::new();
    for name in &join.using {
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

/// The table on the right side of a join.
struct RightTable<'a> {
    factor: &'a TableFactor,
    qual: &'a str,
    table: &'a TableSchema,
    names: Vec<(Option<String>, String)>,
    /// Roughly how many it has.
    rows: u64,
    /// See [`conditions`].
    conjuncts: Vec<&'a Expr>,
    /// See [`equal_pairs`].
    pairs: Vec<(usize, usize, usize)>,
    /// More tables on the left side for `pairs`, see [`Session::computed_values`].
    computed: Vec<Relation>,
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
            let mut pairs = equal_pairs(left, join, &conjuncts, &names);
            let rows = self.rough_rows(&table)?;
            let mut computed = Vec::new();
            if !matches!(join.join_type, JoinType::Right | JoinType::Full) {
                let columns = (&names[..], &column_types(&table)[..]);
                // As for the key filters: with more rows, most of the table has a match.
                let max = rows / 2;
                for (column, values) in
                    self.computed_values(left, &conjuncts, columns, max, params, ctes)?
                {
                    pairs.push((left.len() + computed.len(), 0, column));
                    computed.push(values);
                }
            }
            let table = RightTable {
                factor: right,
                qual,
                table: &table,
                rows,
                pairs,
                computed,
                names,
                conjuncts,
            };
            if let Some(early) = early
                && let Some(rel) = self.scan_joined_keys(left, &table, early, columns, ctes)?
            {
                return Ok(rel);
            }
            if let Some(budget) = early.and_then(|e| e.budget) {
                budget.spend(table.rows / STREAMED_ROWS_PER_LOOKUP)?;
            }
            if !self.is_tracking_reads() {
                let keys = self.key_filters(left, join, &table)?;
                let of_joins = early.filter(|_| filter.is_some()).map(|e| &e.of_joins);
                let of_joins = of_joins.into_iter().flatten().map(|c| &**c);
                let (conjuncts, used) = filter.unwrap_or_default();
                let all: Vec<&Expr> = conjuncts.iter().copied().chain(of_joins).collect();
                let of_left: Vec<bool> = (all.iter())
                    .map(|c| uses_left(c, left, &table.table.schema))
                    .collect();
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

    /// What tells for a row of `table`, the right side of `join`, that it has no match in `left`.
    /// Empty if the join keeps such rows, or if a lookup for each row is not worth it.
    fn key_filters(
        &self,
        left: &[Relation],
        join: &Join,
        right: &RightTable<'_>,
    ) -> SqlResult<Vec<KeyFilter>> {
        if matches!(join.join_type, JoinType::Right | JoinType::Full) {
            return Ok(Vec::new());
        }
        let mut filters = Vec::new();
        for (t, (_, types, rows)) in left.iter().chain(&right.computed).enumerate() {
            let columns: Vec<KeyColumn> = (right.pairs.iter())
                .filter(|(of, _, _)| *of == t)
                .filter_map(|&(_, l, r)| {
                    KeyColumn::new((l, &types[l]), (r, &right.table.columns[r].data_type))
                })
                .collect();
            // With more rows on the left, few of the table are without a match.
            if !columns.is_empty() && rows.len() as u64 <= right.rows / 2 {
                filters.push(KeyFilter::new(columns, rows, &self.interrupt)?);
            }
        }
        Ok(filters)
    }

    /// Read the first table of the query by the keys that a table of `WITH` in a later join has, like
    /// the last level of a recursive query. The rows of that are in memory already, and go to `read`.
    /// `None` if there is no such table, or if this is not faster than reading the first table.
    pub(super) fn scan_first_by_cte(
        &self,
        early: &EarlyWhere<'_>,
        columns: Option<&UsedNames<'_>>,
        read: &mut ReadBefore,
        ctes: &CteMap,
    ) -> SqlResult<Option<Relation>> {
        let (sel, params) = (early.sel, early.params);
        let first = &sel.from[0];
        let mut plain = None;
        for (i, join) in sel.joins.iter().enumerate() {
            // An outer join also keeps rows without a match.
            if !matches!(join.join_type, JoinType::Inner | JoinType::Cross) {
                continue;
            }
            let TableFactor::Table {
                schema: None,
                name,
                as_of: None,
                alias,
            } = &join.right
            else {
                continue;
            };
            let Some(cte) = ctes.get(&name.to_ascii_lowercase()) else {
                continue;
            };
            if plain.is_none() {
                let Some((qual, table)) = self.plain_table(first, ctes)? else {
                    return Ok(None);
                };
                let rows = self.rough_rows(&table)?;
                plain = Some((qual, table, rows));
            }
            let (qual, table, rows) = plain.as_ref().expect("was set");
            if cte.rows.len() as u64 > max_lookup_cost(*rows) {
                continue;
            }
            // With two tables of one name, it is not clear which of them a condition is on. The same
            // goes for `USING` after another join.
            let is_only = |name: &str| {
                let tables = (sel.from.iter()).chain(sel.joins.iter().map(|j| &j.right));
                tables.filter(|t| may_be_named(t, name)).count() == 1
            };
            if !is_only(qual)
                || !is_only(alias.as_ref().unwrap_or(name))
                || i > 0 && !join.using.is_empty()
            {
                continue;
            }

            let right = &join.right;
            let cte =
                self.scan_table_factor(right, columns, None, &[], None, params, ctes, None, &[])?;
            let names = column_bindings(table, qual);
            // A name without a table can be of any of them.
            let is_clear = |e: &Expr| match e {
                Expr::Identifier(_) => {
                    let is_on_both =
                        column_of(e, &names).is_some() && column_of(e, &cte.0).is_some();
                    sel.joins.len() == 1 && !is_on_both
                }
                _ => true,
            };
            let conjuncts = conditions(join, Some(early));
            let clear: Vec<&Expr> = (conjuncts.iter().copied())
                .filter(|c| match c {
                    Expr::Binary { left, right, .. } => is_clear(left) && is_clear(right),
                    _ => false,
                })
                .collect();
            let left = [cte];
            let table = RightTable {
                factor: first,
                qual,
                table,
                rows: *rows,
                pairs: equal_pairs(&left, join, &clear, &names),
                computed: Vec::new(),
                names,
                conjuncts,
            };
            let found = match table.pairs.is_empty() {
                true => None,
                false => self.scan_joined_keys(&left, &table, early, columns, ctes)?,
            };
            let [cte] = left;
            read.insert(i + 1, cte);
            if found.is_some() {
                return Ok(found);
            }
        }
        Ok(None)
    }

    /// Read only the rows of the table `right` that can match those of the tables in `left`.
    /// `None` if finding them by key is not faster than reading the table.
    fn scan_joined_keys(
        &self,
        left: &[Relation],
        right: &RightTable<'_>,
        early: &EarlyWhere<'_>,
        columns: Option<&UsedNames<'_>>,
        ctes: &CteMap,
    ) -> SqlResult<Option<Relation>> {
        let (qual, table) = (right.qual, right.table);
        let mut max_lookup_cost = max_lookup_cost(right.rows);
        if let Some(budget) = early.budget {
            max_lookup_cost = max_lookup_cost.min(budget.left());
        }
        let condition = self.joined_rows_condition(left, right, early, max_lookup_cost)?;
        let Some((condition, known_rows)) = condition else {
            return Ok(None);
        };
        let params = early.params;
        let reads = OuterReads::default();
        let bound = bind_outer_refs(&condition, table, Some(qual), &early.outer, &reads);
        let plan = self.plan_early_scan(
            table,
            qual,
            Some(&bound),
            params,
            max_lookup_cost,
            &known_rows,
        );
        match &plan {
            // The scan notes itself what it uses the values for.
            Ok(_) => reads.not_used(),
            // That may be due to the values.
            Err(_) => drop(reads),
        }
        if let (Some(budget), Ok((plan, true))) = (early.budget, &plan) {
            budget.spend(self.lookup_cost(table, plan, params)?)?;
        }
        let scan = match plan {
            Ok((plan, true)) if !self.has_one_key(table, &plan, params) => return Ok(None),
            Ok((_, true)) => self.scan_in_mode(early.scan_mode(), || {
                self.scan_table_factor(
                    right.factor,
                    columns,
                    Some(&condition),
                    &[],
                    None,
                    params,
                    ctes,
                    None,
                    &known_rows,
                )
            }),
            Ok((_, false)) => return Ok(None),
            Err(e) => Err(e),
        };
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
        for c in conjuncts {
            if !filter.add(early, c, &names) {
                return Ok(None);
            }
        }
        filter.keep_own(&mut rows, &self.interrupt)?;
        filter.keep_by_outer(&mut rows, &self.interrupt)?;
        Ok(Some((names, types, rows)))
    }

    /// Is there only one key for a value that `plan` looks up? For others it reads the whole table.
    pub(super) fn has_one_key(
        &self,
        table: &TableSchema,
        plan: &ScanPlan,
        params: &[Value],
    ) -> bool {
        let (column, value) = match plan {
            ScanPlan::PkLookup { pk_expr, .. } => (table.primary_key[0], pk_expr),
            ScanPlan::IndexScan {
                index_id, key_expr, ..
            } => {
                let index = table.indexes.iter().find(|i| i.id == *index_id);
                // None if it is on an expression.
                let Some(&column) = index.and_then(|i| i.columns.first()) else {
                    return false;
                };
                (column, key_expr)
            }
            _ => return true,
        };
        let env = RowEnv::empty(params, &self.branch);
        has_one_key(value, &table.columns[column].data_type, &env)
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
            if uses_left(c, left, &table.schema) {
                continue;
            }
            let reads = OuterReads::default();
            let is_early = early.compile(c, &right.names, &reads).is_some()
                && (reads.is_empty() || self.may_use_outer(&early.outer));
            // This only looks at the names.
            reads.not_used();
            if is_early {
                condition = and(condition, c.clone());
            }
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
        Ok(condition.map(|condition| (condition, known_rows)))
    }
}
