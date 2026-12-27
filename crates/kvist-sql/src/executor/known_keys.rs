//! Finding the rows of `UPDATE`, `DELETE` and single-table queries by the values that other tables or
//! subqueries have for their keys.

use super::first_table::{and, max_lookup_cost};
use super::joined_table::{same_kind, uses_left};
use super::*;
use crate::key_lookup::{
    KnownRows, MAX_COMBINATIONS, SCANNED_ROWS_PER_LOOKUP, columns_of_one_key, is_in_lookup_key,
};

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
            having: None,
        };
        // With a primary key, `ctid` is the position in a full scan.
        let plain = match joins.is_empty() && !conjuncts.is_empty() && !self.needs_ctid.get() {
            true => self.plain_table(&from[0], ctes)?,
            false => None,
        };
        // A table in another schema can have the same name as the target.
        let schema = plain.as_ref().map_or("", |(_, table)| &table.schema);
        let left = [(target.to_vec(), Vec::new(), Vec::new())];
        let conjuncts_on_source: Vec<&Expr> = (conjuncts.iter().copied())
            .filter(|c| !uses_left(c, &left, schema))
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
        self.early_filter(&early, (&names, &types), names.len(), &used, ctes)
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
    /// The rows still have to be checked. Without `others`, this is only for a condition that has no
    /// constants to look up.
    pub(super) fn plan_known_keys(
        &self,
        (table, qual): (&TableSchema, &str),
        condition: Option<&Expr>,
        others: Option<OtherRows<'_>>,
        params: &[Value],
        ctes: &CteMap,
    ) -> SqlResult<Option<(ScanPlan, Expr)>> {
        let mut conjuncts = Vec::new();
        if let Some(condition) = condition {
            split_and_conjuncts(condition, &mut conjuncts);
        }
        let names = column_bindings(table, qual);
        let subqueries: Vec<(usize, &Query)> = (conjuncts.iter())
            .filter_map(|c| match c {
                Expr::InSubquery {
                    expr,
                    subquery,
                    negated: false,
                } => select::column_of(expr, &names).map(|column| (column, &**subquery)),
                _ => None,
            })
            .filter(|(column, _)| is_in_lookup_key(table, *column))
            .collect();
        if others.is_none() && subqueries.is_empty() {
            return Ok(None);
        }

        // As for a list that is written out. All other ways to read the table use one thread, too.
        let rows = self.rough_rows(table)?;
        if rows == 0 {
            return Ok(None);
        }
        let max_cost = (rows / SCANNED_ROWS_PER_LOOKUP).max(FEW_LOOKUPS);
        let find = |lists: &Option<Expr>, known_rows: &[KnownRows]| {
            // An index may need more columns.
            let own = (conjuncts.iter()).filter(|c| compile_expr(c, &names, params).is_some());
            let known = own.fold(lists.clone(), |all, c| and(all, (*c).clone()));
            let Some(known) = known else {
                return Ok(None);
            };
            let plan =
                self.plan_early_scan(table, qual, Some(&known), params, max_cost, known_rows);
            match plan {
                Ok((plan, is_faster)) => {
                    let finds_all = is_faster && self.has_one_key(table, &plan, params);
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
            let found = find(&lists, &known_rows)?;
            if found.is_some() {
                return Ok(found);
            }
        }
        // They can take long, so only if nothing else finds the rows.
        let mut is_known = false;
        for (column, subquery) in subqueries {
            let Some(result) = self.run_subquery_early(subquery, params, ctes)? else {
                continue;
            };
            let [only] = &result.columns[..] else {
                continue;
            };
            if same_kind(&only.data_type, &table.columns[column].data_type) {
                let values = result.rows.iter().map(|r| &r[0]);
                if let Some(list) = self.value_list((table, qual), column, values, max_cost)? {
                    lists = and(lists, list);
                    is_known = true;
                }
            }
        }
        if is_known {
            find(&lists, &known_rows)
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
            let found = s.plan_known_keys((&table, "p"), None, Some(others), &[], &CteMap::new());
            let Some((ScanPlan::KeyLookup(lookup), _)) = found.unwrap() else {
                panic!("not looked up");
            };
            let want = "KeyLookup on p using PRIMARY KEY (a, b; keys=110000)";
            assert_eq!(lookup.describe(), want);
        }
    }
}
