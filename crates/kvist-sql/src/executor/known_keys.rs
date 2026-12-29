//! Finding the rows of `UPDATE`, `DELETE` and single-table queries by the values that other tables or
//! subqueries have for their keys.

use super::exists::EarlyCost;
use super::first_table::{and, max_lookup_cost};
use super::in_lookup::positive_in_subquery;
use super::joined_table::{same_kind, uses_left};
use super::*;
use crate::key_lookup::{KnownRows, MAX_COMBINATIONS, columns_of_one_key, is_in_lookup_key};
use crate::typing::row_items;

/// A subquery with joins may go through one row for this many of the target, before it is known if
/// that finds the rows of the target.
const ROWS_PER_UNKNOWN_STEP: u64 = 10;

/// A subquery that may tell the values of columns of the target.
enum Source<'a> {
    /// `(columns) IN (query)`, with `None` for what is not a column that a key can use.
    List(&'a Expr, Vec<Option<usize>>, &'a Query, bool),
    /// `EXISTS (query)`
    Exists(&'a Query),
}

/// The query in `= ANY (query)` or `= ANY (ARRAY(query))`.
fn any_query(op: BinaryOp, all: bool, right: &Expr) -> Option<&Query> {
    match right {
        _ if op != BinaryOp::Eq || all => None,
        Expr::Subquery(query) => Some(query),
        _ => array_query(right),
    }
}

/// `x` and the query in `x IN (query)` and `x = ANY (query)`.
pub(super) fn list_query(condition: &Expr) -> Option<(&Expr, &Query)> {
    match condition {
        Expr::InSubquery {
            expr,
            subquery,
            negated: false,
        } => Some((expr, subquery)),
        Expr::AnyAll {
            expr,
            op,
            all,
            right,
        } => any_query(*op, *all, right).map(|query| (&**expr, query)),
        _ => None,
    }
}

/// Rows of other tables, like those of `FROM` or `USING`.
pub(super) struct OtherRows<'a> {
    pub types: &'a [DataType],
    pub rows: &'a [Vec<Value>],
    /// A column of the target, and the one in `rows` that has to be equal.
    pub equal: &'a [(usize, usize)],
}

/// What [`OtherRows`] tell about the columns of a table that help to find its rows by key.
#[derive(Default)]
pub(super) struct KnownValues {
    /// A condition for each column.
    pub lists: Vec<Expr>,
    /// The values that several columns of a key have together. Few of all combinations may be there.
    pub rows: Vec<KnownRows>,
}

impl Session {
    /// Read `FROM` or `USING`, without the rows that fail a condition in `conjuncts` on them alone.
    /// They keep their order: the first match counts. Fails if a condition has a column name that
    /// several tables share. `target` has the names of the table to change.
    pub(super) fn scan_other_tables(
        &self,
        target: &select::Bindings,
        (from, joins): (&[TableFactor], &[Join]),
        conjuncts: &[&Expr],
        params: &[Value],
        ctes: &CteMap,
    ) -> SqlResult<Relation> {
        let check = |others: &select::Bindings| {
            let names = [target, others].concat();
            (conjuncts.iter()).try_for_each(|c| select::check_unambiguous(c, &names))
        };
        let sel = SelectStmt {
            distinct: false,
            distinct_on: Vec::new(),
            projection: Vec::new(),
            from: from.to_vec(),
            joins: Vec::new(),
            where_clause: None,
            group_by: Vec::new(),
            group_by_distinct: false,
            having: None,
        };
        // With a primary key, `ctid` is the position in a full scan.
        let plain = match joins.is_empty() && !conjuncts.is_empty() && !self.needs_ctid.get() {
            true => self.plain_table(&from[0], ctes)?,
            false => None,
        };
        let left = [(target.to_vec(), Vec::new(), Vec::new())];
        let conjuncts_on_source: Vec<&Expr> = (conjuncts.iter().copied())
            .filter(|c| !uses_left(c, &left))
            .collect();
        let early = self.early_where(&sel, &conjuncts_on_source, &Arc::default(), params, ctes);
        let mut used = vec![false; conjuncts_on_source.len()];
        let mut found = None;
        if let Some((qual, table)) = &plain {
            check(&column_bindings(table, qual))?;
            let mut read = || match self.scan_source_by_key((table, qual), &early)? {
                Some(rows) => Ok(Some(rows)),
                None => self.try_streaming_filtered_scan(
                    (qual, table),
                    None,
                    &conjuncts_on_source,
                    &mut used,
                    &[],
                    params,
                    ctes,
                ),
            };
            found = match read() {
                Ok(rows) => rows,
                // Maybe for a row that no row of the target matches.
                Err(e) => {
                    self.if_retry_may_help(e)?;
                    used.fill(false);
                    None
                }
            };
        }
        let (names, types, mut rows) = match found {
            Some(rows) => rows,
            None => {
                let all = self.scan_from_and_joins(from, joins, params, ctes)?;
                check(&all.0)?;
                all
            }
        };
        self.early_filter(&early, (&names, &types), names.len(), &used, ctes)?
            .keep_own(&mut rows, &self.interrupt)?;
        Ok((names, types, rows))
    }

    /// The rows of `table` that can meet the conditions of `early` on it, in the order of the table.
    /// `None` if finding them by key is not faster than reading the table.
    fn scan_source_by_key(
        &self,
        (table, qual): (&TableSchema, &str),
        early: &EarlyWhere<'_>,
    ) -> SqlResult<Option<Relation>> {
        let names = column_bindings(table, qual);
        let used = vec![false; early.conjuncts.len()];
        let condition =
            (early.on_last(&names, names.len(), &used)).fold(None, |all, c| and(all, c.clone()));
        if condition.is_none() {
            return Ok(None);
        }
        let (condition, params) = (condition.as_ref(), early.params);
        let max_cost = max_lookup_cost(self.rough_rows(table)?);
        let (plan, is_faster) =
            self.plan_early_scan(table, qual, condition, params, max_cost, &[])?;
        if !is_faster || !self.has_one_key(table, &plan, params) {
            return Ok(None);
        }
        let rows = self.with_scan_view(|view| {
            self.rows_by_key(plan, view, (table, qual), condition, params)
        })?;
        let rows = rows.into_iter().map(|(_, row)| row).collect();
        Ok(Some((names, column_types(table), rows)))
    }

    /// The rows that `plan` finds for `condition`, with their keys, in the order of the table.
    pub(super) fn rows_by_key(
        &self,
        plan: ScanPlan,
        view: &dyn KvView,
        (table, qual): (&TableSchema, &str),
        condition: Option<&Expr>,
        params: &[Value],
    ) -> SqlResult<Vec<(Vec<u8>, Vec<Value>)>> {
        let mut rows = run_table_scan(
            plan,
            view,
            table,
            Some(qual),
            condition,
            &[],
            params,
            &self.branch,
            &self.interrupt,
            &mut false,
        )?;
        rows.sort_unstable_by(|(a, _), (b, _)| a.cmp(b));
        Ok(rows)
    }

    /// How to find by key all rows of `table` that can meet `condition`, which has no wrong or
    /// ambiguous names, and an expression that explains the plan. `None` if reading the whole table
    /// is not slower, or if this can't tell.
    ///
    /// The rows still have to be checked. `own` is the plan without all this, by the constants in
    /// `condition`. If that finds the rows by an index, it has to be much slower. `max_exists` is what
    /// an `EXISTS` may cost, if not as much as usual.
    #[allow(clippy::too_many_arguments)]
    pub(super) fn plan_known_keys(
        &self,
        target: (&TableSchema, &str),
        own: Option<&ScanPlan>,
        condition: Option<&Expr>,
        others: Option<OtherRows<'_>>,
        max_exists: Option<EarlyCost>,
        params: &[Value],
        ctes: &CteMap,
    ) -> SqlResult<Option<(ScanPlan, Expr)>> {
        self.plan_known_keys_inner(
            target, own, condition, others, max_exists, None, params, ctes,
        )
    }

    /// Like [`Self::plan_known_keys`], with tighter cost caps `(max_pk, max_secondary)` for
    /// streaming aggregation where a parallel scan does not materialize matching rows.
    #[allow(clippy::too_many_arguments)]
    pub(super) fn plan_known_keys_capped(
        &self,
        target: (&TableSchema, &str),
        own: Option<&ScanPlan>,
        condition: Option<&Expr>,
        caps: (u64, u64),
        params: &[Value],
        ctes: &CteMap,
    ) -> SqlResult<Option<(ScanPlan, Expr)>> {
        self.plan_known_keys_inner(target, own, condition, None, None, Some(caps), params, ctes)
    }

    #[allow(clippy::too_many_arguments)]
    fn plan_known_keys_inner(
        &self,
        (table, qual): (&TableSchema, &str),
        own: Option<&ScanPlan>,
        condition: Option<&Expr>,
        others: Option<OtherRows<'_>>,
        max_exists: Option<EarlyCost>,
        caps: Option<(u64, u64)>,
        params: &[Value],
        ctes: &CteMap,
    ) -> SqlResult<Option<(ScanPlan, Expr)>> {
        let mut conjuncts = Vec::new();
        if let Some(condition) = condition {
            split_and_conjuncts(condition, &mut conjuncts);
        }
        let names = column_bindings(table, qual);
        // The columns that a key can use. `ctid` follows them.
        let key_column = |expr: &Expr| {
            select::column_of(expr, &names).filter(|column| is_in_lookup_key(table, *column))
        };
        // With other tables, an `EXISTS` may need their columns.
        let may_have_exists = others.is_none() && self.outer().is_empty();
        let subqueries: Vec<Source<'_>> = (conjuncts.iter())
            .filter_map(|c| match c {
                Expr::Exists {
                    subquery,
                    negated: false,
                } if may_have_exists => Some(Source::Exists(subquery)),
                _ => {
                    let (expr, query) = list_query(c)?;
                    let columns: Vec<_> = row_items(expr).iter().map(key_column).collect();
                    let helps = columns.iter().any(Option::is_some);
                    let is_in = positive_in_subquery(c).is_some();
                    helps.then_some(Source::List(expr, columns, query, is_in))
                }
            })
            .collect();
        if others.is_none() && subqueries.is_empty() {
            return Ok(None);
        }

        // As for a list that is written out. All other ways to read the table use one thread, too.
        let rows = self.rough_rows(table)?;
        if rows == 0 {
            return Ok(None);
        }
        let mut max_cost = (rows / SCANNED_ROWS_PER_LOOKUP).max(FEW_LOOKUPS);
        if let Some((max_pk, _)) = caps {
            max_cost = max_cost.min(max_pk.max(FEW_LOOKUPS));
        }
        // On a large table, a single-threaded secondary-index KeyLookup over thousands of keys
        // loses to parallel_filter / streaming_agg with a typed foldhash set. Keep SERIALIZABLE
        // on narrow index lookups to avoid widening SSI conflict ranges.
        let is_serializable =
            (self.tx.as_ref()).is_some_and(|tx| tx.isolation == IsolationLevel::Serializable);
        let secondary_cap = if let Some((_, max_sec)) = caps {
            Some(max_sec.max(FEW_LOOKUPS))
        } else if others.is_none()
            && rows >= super::parallel_filter::MIN_ROWS
            && !self.is_tracking_reads()
            && !is_serializable
            && matches!(
                own,
                Some(ScanPlan::SeqScan {
                    limit_pushdown: None,
                    ..
                })
            )
        {
            Some((rows / 64).max(128))
        } else {
            None
        };
        let mut max_early = EarlyCost {
            known: max_cost,
            unknown: rows / ROWS_PER_UNKNOWN_STEP,
        };
        let mut max_list = None;
        match own {
            None
            | Some(ScanPlan::SeqScan {
                limit_pushdown: None,
                ..
            }) => {}
            Some(
                plan @ (ScanPlan::KeyLookup(_)
                | ScanPlan::IndexScan { .. }
                | ScanPlan::AnyOf(_)
                | ScanPlan::IndexRangeScan {
                    limit_pushdown: None,
                    ..
                }),
            ) => {
                let cost = self.lookup_cost(table, plan, params)?;
                // These are estimates, so not for a small difference.
                max_cost = max_cost.min(cost / 2);
                if max_cost < FEW_LOOKUPS {
                    return Ok(None);
                }
                let scanned = cost.saturating_mul(SCANNED_ROWS_PER_LOOKUP).min(rows);
                max_early = EarlyCost {
                    known: max_cost,
                    unknown: scanned / ROWS_PER_UNKNOWN_STEP,
                };
                // The other conditions may leave no row that needs it.
                max_list = Some(max_early);
            }
            _ => return Ok(None),
        }
        let max_exists = max_exists.unwrap_or(max_early);
        let find = |lists: &Option<Expr>, known_rows: &[KnownRows], limit: u64| {
            // An index may need more columns.
            let own = (conjuncts.iter()).filter(|c| compile_expr(c, &names, params).is_some());
            let known = own.fold(lists.clone(), |all, c| and(all, (*c).clone()));
            let Some(known) = known else {
                return Ok(None);
            };
            let plan = self.plan_early_scan(table, qual, Some(&known), params, limit, known_rows);
            match plan {
                Ok((plan, is_faster)) => {
                    let fits_sec = match (&plan, secondary_cap) {
                        (ScanPlan::KeyLookup(lookup), Some(sec)) if lookup.index.is_some() => {
                            lookup.cost <= sec
                        }
                        (
                            ScanPlan::IndexScan { .. }
                            | ScanPlan::IndexRangeScan { index: Some(_), .. },
                            Some(sec),
                        ) => match self.lookup_cost(table, &plan, params) {
                            Ok(c) => c <= sec,
                            Err(e) => return self.if_retry_may_help(e).map(|()| None),
                        },
                        _ => true,
                    };
                    let finds_all = is_faster && fits_sec && self.has_one_key(table, &plan, params);
                    Ok(finds_all.then_some((plan, known)))
                }
                // A key could not be computed. Maybe there is no row that needs it.
                Err(e) => self.if_retry_may_help(e).map(|()| None),
            }
        };

        let mut lists = None;
        let mut known_rows = Vec::new();
        if let Some(others) = &others {
            let known = self.known_values((table, qual), others, max_cost, max_cost)?;
            lists = known.lists.into_iter().fold(None, and);
            known_rows.extend(known.rows);
            let found = find(&lists, &known_rows, max_cost)?;
            if found.is_some() {
                return Ok(found);
            }
        }
        // They can take long, so only if nothing else finds the rows.
        let mut all_names = names.clone();
        all_names.push((Some(qual.to_string()), "ctid".into()));
        let mut all_types = column_types(table);
        all_types.push(DataType::Text);
        let mut is_known = false;
        let mut any_pk_col = false;
        for subquery in subqueries {
            let (result, columns) = match subquery {
                Source::List(expr, columns, query, is_in) => {
                    if max_list.is_none()
                        && is_in
                        && self
                            .prefers_in_lookup(
                                expr,
                                query,
                                (&all_names, &all_types),
                                rows,
                                params,
                                ctes,
                            )?
                            .is_some()
                    {
                        continue;
                    }
                    let result = match max_list {
                        None => self.run_subquery_early(query, params, ctes)?,
                        Some(max) => self.run_subquery_within(query, max, params, ctes)?,
                    };
                    let Some(result) = result else {
                        continue;
                    };
                    (result, columns)
                }
                Source::Exists(query) => {
                    let helps = |keys: &[Expr]| keys.iter().any(|key| key_column(key).is_some());
                    let target = (&all_names[..], &all_types[..]);
                    let exists =
                        self.exists_early(query, target, max_exists, helps, params, ctes)?;
                    let Some(exists) = exists else {
                        continue;
                    };
                    let columns = exists.keys.iter().map(key_column).collect();
                    (Arc::clone(&exists.found), columns)
                }
            };
            // For a list, that is an error, even if no row is left to check.
            if result.columns.len() != columns.len() {
                continue;
            }
            let types: Vec<DataType> =
                (result.columns.iter().map(|c| c.data_type.clone())).collect();
            let equal: Vec<(usize, usize)> = (columns.iter().enumerate())
                .filter_map(|(i, column)| Some(((*column)?, i)))
                .collect();
            let uses_pk = table.has_pk_row_key()
                && equal.iter().any(|(col, _)| table.primary_key.contains(col));
            any_pk_col |= uses_pk;
            let list_cap = match (uses_pk, secondary_cap) {
                (false, Some(sec)) => (sec / 2).max(FEW_LOOKUPS).min(max_cost),
                _ => max_cost,
            };
            let others = OtherRows {
                types: &types,
                rows: &result.rows,
                equal: &equal,
            };
            // Reading the table is faster then.
            if columns.len() > 1 && self.has_many_rows(table, &others, list_cap)? {
                continue;
            }
            let known = self.known_values((table, qual), &others, list_cap, list_cap)?;
            is_known |= !known.lists.is_empty();
            lists = known.lists.into_iter().fold(lists, and);
            known_rows.extend(known.rows);
        }
        if is_known {
            let plan_limit = match (any_pk_col, secondary_cap) {
                (false, Some(sec)) => sec.min(max_cost),
                _ => max_cost,
            };
            find(&lists, &known_rows, plan_limit)
        } else {
            Ok(None)
        }
    }

    /// The values that `others` have for the keys of `table`, as far as there are at most `max` for a
    /// column and `max_rows` for several together.
    pub(super) fn known_values(
        &self,
        (table, qual): (&TableSchema, &str),
        others: &OtherRows<'_>,
        max: u64,
        max_rows: u64,
    ) -> SqlResult<KnownValues> {
        let mut known = KnownValues::default();
        let mut equal: Vec<(usize, usize)> = (others.equal.iter().copied())
            // `ctid` follows the columns.
            .filter(|&(column, other)| {
                column < table.columns.len()
                    && is_in_lookup_key(table, column)
                    && same_kind(&others.types[other], &table.columns[column].data_type)
            })
            .collect();
        equal.sort_unstable();
        // How many values a column has.
        let mut counts = HashMap::new();
        for &(column, other) in &equal {
            if self.has_many_column_values(others.rows, other, max)? {
                continue;
            }
            let values = others.rows.iter().map(|r| &r[other]);
            let list = self.value_list((table, qual), column, values, max)?;
            if let Some(Expr::InList { list, .. }) = &list {
                counts.entry(column).or_insert(list.len() as u64);
            }
            known.lists.extend(list);
        }
        equal.dedup_by_key(|(column, _)| *column);
        // A column with too many values has too many together with others, too.
        equal.retain(|(column, _)| counts.contains_key(column));
        let columns: Vec<usize> = equal.iter().map(|(column, _)| *column).collect();
        for columns in columns_of_one_key(table, &columns) {
            let combinations = (columns.iter()).fold(1, |n: u64, c| n.saturating_mul(counts[c]));
            // The lists are enough if every combination is there.
            let max_rows = match combinations <= MAX_COMBINATIONS as u64 {
                true => max_rows.min(combinations.saturating_sub(1)),
                false => max_rows,
            };
            // A part of the rows tells whether that is likely. If not, the lists still give at most one
            // lookup for each row.
            let may_have_all = combinations
                <= (others.rows.len() as u64)
                    .min(max)
                    .min(MAX_COMBINATIONS as u64);
            let sample = may_have_all.then(|| (combinations / 8).max(FEW_LOOKUPS) as usize);
            let mut equal = equal.clone();
            equal.retain(|(column, _)| columns.contains(column));
            let rows = self.value_rows(table, others.rows, &equal, max_rows, sample)?;
            known.rows.extend(rows);
        }
        Ok(known)
    }

    /// Do `rows` most likely have more than `max` different non-NULL values in column `other`?
    /// Sampling avoids building a `max`-entry map when a large source is mostly distinct.
    fn has_many_column_values(
        &self,
        rows: &[Vec<Value>],
        other: usize,
        max: u64,
    ) -> SqlResult<bool> {
        if rows.len() as u64 <= max {
            return Ok(false);
        }
        // If they are any of `2 * max` values, about 16 of these came before.
        let sample = 8 * max.isqrt() as usize;
        if sample >= max as usize {
            return Ok(false);
        }
        let (mut seen, mut non_null, mut again) = (HashSet::with_capacity(sample), 0usize, 0usize);
        let mut key = Vec::new();
        for row in rows {
            self.interrupt.tick()?;
            let v = row[other].loaded()?;
            if v.is_null() {
                continue;
            }
            key.clear();
            encode_sort_key(std::slice::from_ref(v), &mut key);
            again += usize::from(!seen.insert(key.clone()));
            non_null += 1;
            if non_null >= sample {
                return Ok(again < 16);
            }
        }
        Ok(false)
    }

    /// Do `others` most likely have more different rows than lookups of that cost may find? A few of them
    /// tell, as collecting all takes long.
    fn has_many_rows(
        &self,
        table: &TableSchema,
        others: &OtherRows<'_>,
        max_cost: u64,
    ) -> SqlResult<bool> {
        let equal: Vec<_> = (others.equal.iter())
            .filter(|(column, _)| is_in_lookup_key(table, *column))
            .collect();
        let is_row_key = |c: usize| table.has_pk_row_key() && table.primary_key.contains(&c);
        // An index only leads to the row, which is another lookup.
        let max = match equal.iter().any(|(column, _)| is_row_key(*column)) {
            true => max_cost,
            false => max_cost / 2,
        };
        if others.rows.len() as u64 <= max {
            return Ok(false);
        }
        // If they are any of `2 * max` rows, about 16 of these came before.
        let sample = 8 * max.isqrt() as usize;
        let (mut seen, mut again) = (HashSet::new(), 0);
        for row in others.rows.iter().take(sample) {
            self.interrupt.tick()?;
            let mut key = Vec::new();
            for &&(_, other) in &equal {
                encode_sort_key(std::slice::from_ref(row[other].loaded()?), &mut key);
            }
            again += usize::from(!seen.insert(key));
        }
        Ok(again < 16)
    }

    /// The different values that `rows` have for the columns of `table` in `equal`. `None` if there
    /// are more than `max`, or if almost all of the first `sample` rows differ.
    fn value_rows(
        &self,
        table: &TableSchema,
        rows: &[Vec<Value>],
        equal: &[(usize, usize)],
        max: u64,
        sample: Option<usize>,
    ) -> SqlResult<Option<KnownRows>> {
        let mut found = BTreeMap::new();
        let mut key = Vec::new();
        'rows: for (i, row) in rows.iter().enumerate() {
            self.interrupt.tick()?;
            if sample == Some(i) && found.len() * 10 >= i * 9 {
                return Ok(None);
            }
            key.clear();
            for &(_, other) in equal {
                if row[other].loaded()?.is_null() {
                    continue 'rows;
                }
                encode_sort_key(&row[other..=other], &mut key);
            }
            if !found.contains_key(&key) {
                if found.len() as u64 >= max {
                    return Ok(None);
                }
                found.insert(key.clone(), row);
            }
        }
        let columns = equal.iter().map(|(column, _)| *column).collect();
        let values = |row: &Vec<Value>| equal.iter().map(|(_, o)| row[*o].clone()).collect();
        let rows = found.into_values().map(values);
        KnownRows::new(table, columns, rows, &self.interrupt)
    }

    /// `column IN (values)`. `None` if there are more than `max` different ones.
    pub(super) fn value_list<'v>(
        &self,
        (table, qual): (&TableSchema, &str),
        column: usize,
        values: impl Iterator<Item = &'v Value>,
        max: u64,
    ) -> SqlResult<Option<Expr>> {
        let mut list = BTreeMap::new();
        let mut key = Vec::new();
        for value in values {
            self.interrupt.tick()?;
            if value.loaded()?.is_null() {
                continue;
            }
            key.clear();
            encode_sort_key(std::slice::from_ref(value), &mut key);
            if !list.contains_key(&key) {
                if list.len() as u64 >= max {
                    return Ok(None);
                }
                list.insert(key.clone(), value);
            }
        }
        Ok(Some(Expr::InList {
            expr: Box::new(Expr::CompoundIdent(vec![
                qual.to_string(),
                table.columns[column].name.clone(),
            ])),
            list: list.into_values().cloned().map(Expr::Literal).collect(),
            negated: false,
        }))
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use kvist_store::{SimIo, StoreConfig, SystemClock};

    fn session() -> Session {
        let store = KvistStore::open_with_io(
            Arc::new(SimIo::new()),
            Arc::new(SimIo::new()),
            Arc::new(SystemClock),
            StoreConfig::default(),
        )
        .unwrap();
        Session::new(store, "main")
    }

    /// If every combination is there, it takes only some of the rows to see that.
    #[test]
    fn pairs_are_not_collected_if_every_combination_is_there() {
        let mut s = session();
        s.execute_sql("CREATE TABLE p (a INT8, b INT8, PRIMARY KEY (a, b))")
            .unwrap();
        let table = s.load_table_cached("p").unwrap().unwrap();
        let known = |rows: Vec<Vec<Value>>| {
            let others = OtherRows {
                types: &[DataType::Int8, DataType::Int8],
                rows: &rows,
                equal: &[(0, 0), (1, 1)],
            };
            let known = s.known_values((&table, "p"), &others, 50_000, 50_000);
            known.unwrap().rows.len()
        };
        let row = |a: i64, b: i64| vec![Value::Int64(a), Value::Int64(b)];
        assert_eq!(
            known((0..10_000).map(|i| row(i % 100, i / 100)).collect()),
            0
        );
        // 1,000 pairs, ten times, that have all values.
        let some = (0..10_000).map(|i| i % 1000);
        assert_eq!(
            known(some.map(|i| row(i % 100, (i / 100 + i) % 100)).collect()),
            1
        );
    }

    #[test]
    fn a_long_list_of_different_rows_is_not_collected() {
        let mut s = session();
        s.execute_sql(
            "CREATE TABLE p (a INT8, b INT8, v INT8, w INT8, PRIMARY KEY (a, b)); CREATE INDEX ON p (v, w)",
        )
        .unwrap();
        let table = s.load_table_cached("p").unwrap().unwrap();
        let has_many = |columns: [usize; 2], count: i64, row: fn(i64) -> i64| {
            let rows: Vec<Vec<Value>> = (0..count)
                .map(|i| vec![Value::Int64(row(i) % 10), Value::Int64(row(i) / 10)])
                .collect();
            let others = OtherRows {
                types: &[DataType::Int8, DataType::Int8],
                rows: &rows,
                equal: &[(columns[0], 0), (columns[1], 1)],
            };
            s.has_many_rows(&table, &others, 10_000).unwrap()
        };
        assert!(has_many([0, 1], 12_000, |i| i));
        assert!(!has_many([0, 1], 10_000, |i| i));
        // Two lookups for each row.
        assert!(has_many([2, 3], 6_000, |i| i));
        assert!(!has_many([2, 3], 5_000, |i| i));
        // The same rows again and again, next to each other or not.
        assert!(!has_many([0, 1], 100_000, |i| i / 20));
        assert!(!has_many([0, 1], 100_000, |i| (i * i * 31 + i * 17) % 4_999));
        assert!(!has_many([0, 1], 100_000, |i| i % 500));
    }

    /// Whatever the first rows of a list tell, the result is the same, and each table is read once.
    #[test]
    fn repeated_rows_of_a_list_only_change_how_the_table_is_read() {
        let mut s = session();
        s.execute_sql(
            "CREATE TABLE p (a INT8, b INT8, PRIMARY KEY (a, b)); CREATE TABLE s (k INT8, n INT8);
             INSERT INTO p SELECT i % 10, i / 10 FROM generate_series(0, 3999) i",
        )
        .unwrap();
        let [p, list] = ["p", "s"].map(|t| s.load_table_cached(t).unwrap().unwrap().id);
        for (rows, looks_up) in [
            // All of them differ.
            ("i", false),
            // Sorted or grouped: each row comes 20 times in a row.
            ("i / 20", true),
            // All repeated rows are at the start, then too many others follow.
            ("greatest(i, 1500)", false),
            // They only come later. This could look up the keys, but does not know that.
            ("least(i, 900)", false),
        ] {
            let fill = format!("INSERT INTO s SELECT i, {rows} FROM generate_series(0, 2999) i");
            s.execute_sql(&format!("DELETE FROM s; {fill}")).unwrap();
            let sql = |row: &str| {
                format!(
                    "SELECT a, b FROM p WHERE ({row}) IN (SELECT n % 10, n / 10 FROM s ORDER BY k)
                     ORDER BY a, b"
                )
            };
            let mut run = |sql: &str| {
                subquery::READS.take();
                let rows = s.execute_sql(sql).unwrap().pop().unwrap().rows;
                (format!("{rows:?}"), rows.len(), subquery::READS.take().1)
            };
            let (want, count, _) = run(&sql("a + 0, b + 0"));
            assert!(count > 100, "{rows}: {count}");
            let (got, _, scanned) = run(&sql("a, b"));
            assert_eq!(got, want, "{rows}");
            let scans = |id: u32| scanned.iter().filter(|t| **t == id).count();
            assert_eq!(
                (scans(list), scans(p)),
                (1, usize::from(!looks_up)),
                "{rows}"
            );
        }
    }

    /// If a range of an index finds few rows, a long search for the keys of an `EXISTS` does not pay off.
    #[test]
    fn a_narrow_range_does_not_wait_for_a_long_exists() {
        let mut s = session();
        s.execute_sql(
            "CREATE TABLE p (id INT8 PRIMARY KEY, at INT8); CREATE INDEX ON p (at);
             INSERT INTO p SELECT i, i FROM generate_series(1, 200000) i;
             CREATE TABLE a (id INT8 PRIMARY KEY, p INT8); CREATE INDEX ON a (p);
             CREATE TABLE b (id INT8 PRIMARY KEY);
             INSERT INTO a SELECT i, i * 4 FROM generate_series(1, 20000) i;
             INSERT INTO b SELECT i FROM generate_series(1, 20000) i",
        )
        .unwrap();
        let sql = "SELECT id FROM p WHERE at <= 60
            AND EXISTS (SELECT 1 FROM a JOIN b ON b.id = a.id WHERE a.p = p.id)";
        let before = crate::interrupt::ticks();
        assert_eq!(s.execute_sql(sql).unwrap()[0].rows.len(), 15);
        let steps = crate::interrupt::ticks() - before;
        assert!(steps < 4_000, "{steps} steps");
    }

    /// More pairs than a lookup may have combinations of separate lists.
    #[test]
    fn many_pairs_are_looked_up() {
        let mut s = session();
        let sql = "CREATE TABLE p (a INT8, b INT8, PRIMARY KEY (a, b));
            INSERT INTO p SELECT i % 4, i / 4 FROM generate_series(0, 599999) i";
        s.execute_sql(sql).unwrap();
        let table = s.load_table_cached("p").unwrap().unwrap();
        // The second one has every combination of its values.
        let pairs: [fn(i64) -> [i64; 2]; 2] = [|i| [i % 4, i], |i| [i % 4, i / 4]];
        for pair in pairs {
            let rows: Vec<Vec<Value>> = (0..110_000)
                .map(|i| pair(i).map(Value::Int64).to_vec())
                .collect();
            let others = OtherRows {
                types: &[DataType::Int8, DataType::Int8],
                rows: &rows,
                equal: &[(0, 0), (1, 1)],
            };
            let found = s.plan_known_keys(
                (&table, "p"),
                None,
                None,
                Some(others),
                None,
                &[],
                &CteMap::new(),
            );
            let Some((ScanPlan::KeyLookup(lookup), _)) = found.unwrap() else {
                panic!("not looked up");
            };
            let want = "KeyLookup on p using PRIMARY KEY (a, b; keys=110000)";
            assert_eq!(lookup.describe(), want);
        }
    }
}
