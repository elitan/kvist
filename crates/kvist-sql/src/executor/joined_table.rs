//! Reading only the rows of a joined table that can match, by key.

use super::first_table::{and, max_lookup_cost};
use super::select::{column_of, for_each_child};
use super::*;
use crate::key_filter::KeyColumn;
use crate::key_lookup::{has_one_key, is_in_lookup_key};

/// Can equal values of these types be compared by key? Others may need a conversion first.
fn same_kind(a: &DataType, b: &DataType) -> bool {
    let is_exact_number = |t: &DataType| {
        matches!(
            t,
            DataType::Int2 | DataType::Int4 | DataType::Int8 | DataType::Numeric
        )
    };
    a == b || is_exact_number(a) && is_exact_number(b)
}

/// The conditions that a row on the right side of `join` has to meet together with one on the left.
fn conditions<'a>(join: &'a Join, early: Option<&'a EarlyWhere<'_>>) -> Vec<&'a Expr> {
    let mut conjuncts = Vec::new();
    if let Some(on) = &join.on {
        split_and_conjuncts(on, &mut conjuncts);
    }
    // After a LEFT join, `WHERE` also applies to the rows without a match.
    if let Some(early) = early
        && matches!(join.join_type, JoinType::Inner | JoinType::Cross)
        && join.using.is_empty()
    {
        conjuncts.extend(early.conjuncts.iter().map(|c| &**c));
    }
    conjuncts
}

/// Does `expr` use a column of the tables in `left`? The names of columns do not have the schema of
/// their table, so with tables of the same name in two schemas, a column can seem to be on the right
/// side as well. It means the first table, unless it is written with `schema`, that of the right one.
fn uses_left(expr: &Expr, left: &[Relation], schema: &str) -> bool {
    let is_on_right = matches!(expr, Expr::CompoundIdent(parts)
        if parts.len() > 2 && parts[parts.len() - 3].eq_ignore_ascii_case(schema));
    let mut found = !is_on_right && left.iter().any(|rel| column_of(expr, &rel.0).is_some());
    for_each_child(expr, &mut |e| found = found || uses_left(e, left, schema));
    found
}

/// Table in `left`, its column, and the column on the right side of `join` that has to be equal. A
/// name that several tables have means the first of them, as everywhere.
fn equal_pairs(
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
    qual: &'a str,
    table: &'a TableSchema,
    names: Vec<(Option<String>, String)>,
    /// Roughly how many it has.
    rows: u64,
    /// See [`conditions`].
    conjuncts: Vec<&'a Expr>,
    /// See [`equal_pairs`].
    pairs: Vec<(usize, usize, usize)>,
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
        // With a primary key, `ctid` is the position in a full scan.
        if limit.is_none()
            && !self.needs_ctid.get()
            && let Some((qual, table)) = self.plain_table(right, ctes)?
        {
            let names = column_bindings(&table, qual);
            let conjuncts = conditions(join, early);
            let table = RightTable {
                qual,
                table: &table,
                rows: self.rough_rows(&table)?,
                pairs: equal_pairs(left, join, &conjuncts, &names),
                names,
                conjuncts,
            };
            if let Some(early) = early
                && let Some(rel) =
                    self.scan_joined_keys(left, join, &table, early, columns, ctes)?
            {
                return Ok(rel);
            }
            if !self.is_tracking_reads() {
                let keys = self.key_filters(left, join, &table)?;
                let (conjuncts, used) = filter.unwrap_or_default();
                let of_left: Vec<bool> = (conjuncts.iter())
                    .map(|c| uses_left(c, left, &table.table.schema))
                    .collect();
                let mut skip: Vec<bool> =
                    (used.iter().zip(&of_left)).map(|(u, l)| *u || *l).collect();
                if let Some(rel) = self.try_streaming_filtered_scan(
                    (qual, table.table),
                    columns,
                    conjuncts,
                    &mut skip,
                    &keys,
                    params,
                    ctes,
                )? {
                    for ((used, done), of_left) in used.iter_mut().zip(skip).zip(of_left) {
                        *used |= done && !of_left;
                    }
                    return Ok(rel);
                }
            }
        }
        self.scan_table_factor(right, columns, None, &[], limit, params, ctes, None)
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
        for (t, (_, types, rows)) in left.iter().enumerate() {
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

    /// Read only the rows on the right side of `join` that can match those of the tables in `left`.
    /// `None` if finding them by key is not faster than reading the table.
    fn scan_joined_keys(
        &self,
        left: &[Relation],
        join: &Join,
        right: &RightTable<'_>,
        early: &EarlyWhere<'_>,
        columns: Option<&UsedNames<'_>>,
        ctes: &CteMap,
    ) -> SqlResult<Option<Relation>> {
        let (qual, table) = (right.qual, right.table);
        let max_lookup_cost = max_lookup_cost(right.rows);
        let condition = self.joined_rows_condition(left, right, early, max_lookup_cost)?;
        let Some(condition) = condition else {
            return Ok(None);
        };
        let params = early.params;
        let reads = OuterReads::default();
        let bound = bind_outer_refs(&condition, table, Some(qual), &early.outer, &reads);
        let plan = self.plan_early_scan(table, qual, Some(&bound), params, max_lookup_cost);
        match &plan {
            // The scan notes itself what it uses the values for.
            Ok(_) => reads.not_used(),
            // That may be due to the values.
            Err(_) => drop(reads),
        }
        let scan = match plan {
            Ok((plan, true)) if !self.has_one_key(table, &plan, params) => return Ok(None),
            Ok((_, true)) => self.scan_table_factor(
                &join.right,
                columns,
                Some(&condition),
                &[],
                None,
                params,
                ctes,
                None,
            ),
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
    fn has_one_key(&self, table: &TableSchema, plan: &ScanPlan, params: &[Value]) -> bool {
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
    /// different values on the left.
    fn joined_rows_condition(
        &self,
        left: &[Relation],
        right: &RightTable<'_>,
        early: &EarlyWhere<'_>,
        max_values: u64,
    ) -> SqlResult<Option<Expr>> {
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
        for &(t, l, r) in &right.pairs {
            let (_, types, rows) = &left[t];
            if !is_in_lookup_key(table, r) || !same_kind(&types[l], &table.columns[r].data_type) {
                continue;
            }
            let mut values = BTreeMap::new();
            let mut key = Vec::new();
            for row in rows {
                self.interrupt.tick()?;
                if row[l].loaded()?.is_null() {
                    continue;
                }
                key.clear();
                encode_sort_key(&row[l..=l], &mut key);
                if !values.contains_key(&key) {
                    values.insert(key.clone(), &row[l]);
                }
                if values.len() as u64 > max_values {
                    break;
                }
            }
            if values.len() as u64 <= max_values {
                let is_known = Expr::InList {
                    expr: Box::new(Expr::CompoundIdent(vec![
                        right.qual.to_string(),
                        table.columns[r].name.clone(),
                    ])),
                    list: values.into_values().cloned().map(Expr::Literal).collect(),
                    negated: false,
                };
                condition = and(condition, is_known);
            }
        }
        Ok(condition)
    }
}
