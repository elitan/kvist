//! Finding the rows for `a = 1 OR b = 2` with a plan of its own for each side.

use super::ordered::{alternatives, is_or, plan_ordered_scan};
use super::*;
use crate::key_lookup::{SCANNED_ROWS_PER_LOOKUP, estimate_cost, is_one_column};
use crate::old_keys::{odd_entries, odd_keys};
use crate::planner::plan_one_way;

/// A scan has to read this many rows for each lookup. As many lookups take about a quarter of its time.
const SCANNED_ROWS_PER_SIDE_LOOKUP: u64 = 16;
/// A scan of fewer rows takes less time than a plan for each side. If the rows are wide, that is only
/// true for up to about 50, but their size is not known here.
const FEW_ROWS: u64 = 200;
/// All rows that the sides find are in memory together.
const MAX_COST: u64 = 100_000;
/// Planning takes time for each side, even if the last one shows that it was for nothing.
const MAX_SIDES: usize = 100;

/// The rows that at least one of several plans finds.
#[derive(Debug, Clone)]
pub struct AnyOf {
    pub table: String,
    pub sides: Vec<ScanPlan>,
    /// Estimated cost, as a number of rows found by their key.
    pub cost: u64,
    /// `other` is better if the sides turn out to cost more than this.
    max_cost: u64,
    other: Box<ScanPlan>,
}

impl AnyOf {
    pub fn describe(&self) -> String {
        let sides: Vec<String> = self.sides.iter().map(ScanPlan::describe).collect();
        format!("AnyOf on {} ({})", self.table, sides.join(" OR "))
    }
}

/// Find a plan for each side of an `OR` in `filter`. `None` if `other`, a plan for all of `filter`,
/// is better. `limit` is how many rows are wanted, if any will do.
pub(crate) fn find_any_of(
    planning: &Planning<'_>,
    schema: &TableSchema,
    alias: Option<&str>,
    filter: &Expr,
    (order_by, limit): (&[OrderByExpr], Option<usize>),
    other: &ScanPlan,
) -> SqlResult<Option<AnyOf>> {
    let is_scan = matches!(other, ScanPlan::SeqScan { .. });
    let is_index = matches!(
        other,
        ScanPlan::IndexScan { .. } | ScanPlan::KeyLookup(_) | ScanPlan::IndexRangeScan { .. }
    );
    if !is_scan && !is_index {
        return Ok(None);
    }
    let mut conjuncts = Vec::new();
    split_and_conjuncts(filter, &mut conjuncts);
    // `OR` on one column is a list of values, which `other` uses if that helps.
    let is_useful = |e: &Expr| is_or(e) && !is_one_column(e, schema, alias);
    let ors: Vec<(usize, Vec<&Expr>)> = (conjuncts.iter().enumerate())
        .filter(|(_, e)| is_useful(e))
        .map(|(i, e)| (i, alternatives(e)))
        .filter(|(_, sides)| {
            let mut sides = sides.iter();
            sides.len() <= MAX_SIDES && sides.all(|e| names_a_key(e, schema, alias))
        })
        .collect();
    if ors.is_empty() {
        return Ok(None);
    }
    // The page after a row, `a > 5 OR a = 5 AND id > 7`: the index has the rows in order from there on,
    // so nobody has to sort them, or keep all of them in memory.
    if is_index && !order_by.is_empty() {
        let all = Some(usize::MAX);
        let walk = plan_ordered_scan(
            Some(planning),
            schema,
            alias,
            Some(filter),
            order_by,
            all,
            other,
        )?;
        if walk.is_some_and(|w| w.starts_after_a_row()) {
            return Ok(None);
        }
    }

    let rows = row_prefix(schema.id);
    let end = next_prefix(&rows);
    let find = |count_all: bool| -> SqlResult<Option<AnyOf>> {
        // If this fails, `other` reports why.
        let Ok(cost) = cost_of(planning, schema, other, count_all) else {
            return planning.interrupt.check().map(|()| None);
        };
        if is_scan && cost <= FEW_ROWS / SCANNED_ROWS_PER_LOOKUP {
            return Ok(None);
        }
        let mut max_cost = match is_scan {
            true => cost / (SCANNED_ROWS_PER_SIDE_LOOKUP / SCANNED_ROWS_PER_LOOKUP),
            // These are estimates, so not for a small difference.
            false => cost / 2,
        };
        if let Some(limit) = limit {
            // If the sides find one of n rows, `other` finds enough after about `limit` times n.
            max_cost = max_cost.min(cost.saturating_mul(limit as u64).isqrt());
        }
        if is_scan {
            max_cost = max_cost.max(FEW_LOOKUPS);
        }
        let max_cost = max_cost.min(planning.max_lookup_cost).min(MAX_COST);
        let mut best: Option<AnyOf> = None;
        for (at, sides) in &ors {
            let max = best
                .as_ref()
                .map_or(Some(max_cost), |b| b.cost.checked_sub(1));
            let Some(max) = max else { break };
            // The other conditions hold for every row, so they can help to find those of a side.
            let rest = (conjuncts.iter().enumerate())
                .filter(|(i, _)| i != at)
                .fold(None, |all, (_, e)| and(all, (*e).clone()));
            if let Some((plans, cost)) =
                plan_sides(planning, schema, alias, (rest, sides), max, count_all)?
            {
                best = Some(AnyOf {
                    table: schema.name.clone(),
                    sides: plans,
                    cost,
                    max_cost: max_cost.max(cost.saturating_mul(2)),
                    other: Box::new(other.clone()),
                });
            }
        }
        Ok(best)
    };
    let found = find(false)?;
    let few = FEW_PENDING_WRITES;
    if found.is_some() || (planning.view).kv_pending_writes(Some(&rows), end.as_deref(), few) < few
    {
        return Ok(found);
    }
    // Pending writes made `other` look cheaper than it is. It reads all of them, so counting them first
    // costs little.
    find(true)
}

/// A plan for each of `sides`, alone or together with `rest`, and what they cost. `None` if one has to read the
/// whole table, or if it is more than `max`.
fn plan_sides(
    planning: &Planning<'_>,
    schema: &TableSchema,
    alias: Option<&str>,
    (rest, sides): (Option<Expr>, &[&Expr]),
    max: u64,
    count_all: bool,
) -> SqlResult<Option<(Vec<ScanPlan>, u64)>> {
    let (mut plans, mut total) = (Vec::with_capacity(sides.len()), 0u64);
    for side in sides {
        // The planner prefers some indexes without comparing them, so `rest` can also do harm.
        let mut best: Option<(ScanPlan, u64)> = None;
        let ways = [None].into_iter().chain(rest.iter().map(Some));
        for rest in ways {
            planning.interrupt.tick()?;
            let filter = and(rest.cloned(), (*side).clone());
            let plan = plan_one_way(planning, schema, alias, filter.as_ref(), &[], None)?;
            let is_lookup = matches!(
                plan,
                ScanPlan::PkLookup { .. }
                    | ScanPlan::IndexScan { .. }
                    | ScanPlan::KeyLookup(_)
                    | ScanPlan::IndexRangeScan { .. }
                    | ScanPlan::NoRows { .. }
            );
            if !is_lookup {
                continue;
            }
            // A value that is no valid key. Maybe there is no row that needs it.
            let Ok(cost) = cost_of(planning, schema, &plan, count_all) else {
                return planning.interrupt.check().map(|()| None);
            };
            if best.as_ref().is_none_or(|(_, other)| cost < *other) {
                best = Some((plan, cost));
            }
        }
        let Some((plan, cost)) = best else {
            return Ok(None);
        };
        total = total.saturating_add(cost);
        if total > max {
            return Ok(None);
        }
        plans.push(plan);
    }
    Ok(Some((plans, total)))
}

fn cost_of(
    planning: &Planning<'_>,
    schema: &TableSchema,
    plan: &ScanPlan,
    count_all: bool,
) -> SqlResult<u64> {
    match plan {
        ScanPlan::KeyLookup(lookup) => Ok(lookup.cost),
        _ => estimate_cost(planning, schema, plan, count_all),
    }
}

/// Can an index help to find the rows for `side`? This only looks at the names of the columns, so that
/// a scan of a small table does not take longer.
fn names_a_key(side: &Expr, schema: &TableSchema, alias: Option<&str>) -> bool {
    if let Some(column) = extract_col_for_scan(side, schema, alias) {
        let column = schema.col_index(column);
        let has = |columns: &[usize]| column.is_some_and(|c| columns.contains(&c));
        return has(&schema.primary_key)
            || (schema.indexes.iter()).any(|i| {
                i.method == IndexMethod::BTree && (i.is_expression_index() || has(&i.columns))
            });
    }
    // This can be false for all rows.
    if matches!(side, Expr::Literal(_) | Expr::Param(_)) {
        return true;
    }
    let mut found = false;
    for_each_child(side, &mut |e| {
        found = found || names_a_key(e, schema, alias)
    });
    found
}

/// The keys of the rows that the sides find, in the order of the table, each with the row if that was
/// read, too.
struct Found<'a> {
    view: &'a dyn KvView,
    interrupt: &'a Interrupt,
    rows: BTreeMap<Vec<u8>, Option<Vec<u8>>>,
    /// How many rows of a scan may still be read instead.
    left: u64,
}

/// The entries of a range, or that there are too many.
type Entries = Option<Vec<(Vec<u8>, Vec<u8>)>>;

impl Found<'_> {
    /// Read a range of the table, or of an index.
    fn range(
        &self,
        start: Option<&[u8]>,
        end: Option<&[u8]>,
        of_index: bool,
    ) -> SqlResult<Entries> {
        self.interrupt.tick()?;
        let max = match of_index {
            // Each leads to a row that has to be looked up.
            true => self.left / SCANNED_ROWS_PER_LOOKUP,
            false => self.left,
        };
        // One more than allowed. Without that one, this has read all there is, also for a live query or a
        // serializable transaction.
        let limit = (max as usize).saturating_add(1);
        let entries = self.view.kv_range_limit(start, end, Some(limit))?;
        Ok((entries.len() < limit).then_some(entries))
    }

    fn prefix(&self, prefix: &[u8], of_index: bool) -> SqlResult<Entries> {
        let end = next_prefix(prefix);
        self.range(Some(prefix), end.as_deref(), of_index)
    }

    /// Add rows that were read. False if that is enough.
    fn add_rows(&mut self, entries: Vec<(Vec<u8>, Vec<u8>)>) -> SqlResult<bool> {
        for (key, row) in entries {
            self.interrupt.tick()?;
            self.left = self.left.saturating_sub(1);
            self.rows.insert(key, Some(row));
        }
        Ok(self.left > 0)
    }

    /// Add the rows of entries of an index with `width` values. An entry that an older version left
    /// behind leads to a row that does not match, or that another entry leads to as well.
    fn add_entries(&mut self, entries: Vec<(Vec<u8>, Vec<u8>)>, width: usize) -> SqlResult<bool> {
        for (entry, _) in entries {
            self.interrupt.tick()?;
            self.left = self.left.saturating_sub(SCANNED_ROWS_PER_LOOKUP);
            let key = index_entry_row_key(&entry, width)?;
            if !self.rows.contains_key(key) {
                self.rows.insert(key.to_vec(), None);
            }
        }
        Ok(self.left > 0)
    }

    /// Add what `plan` finds. False if that is too much.
    fn add(&mut self, plan: &ScanPlan, schema: &TableSchema, env: &RowEnv<'_>) -> SqlResult<bool> {
        let width = |id: u32| {
            let index = schema.indexes.iter().find(|i| i.id == id);
            index
                .map(IndexSchema::key_len)
                .ok_or_else(|| SqlError::internal("unknown index"))
        };
        match plan {
            ScanPlan::NoRows { .. } => Ok(true),
            ScanPlan::PkLookup { pk_expr, .. } => {
                let data_type = &schema.columns[schema.primary_key[0]].data_type;
                let (value, true) = key_bound(eval_expr(pk_expr, env)?, data_type)? else {
                    return Ok(true);
                };
                if value.has_other_keys() {
                    return Ok(false);
                }
                let key = encode_row_key(schema.id, &[value]);
                let odd = odd_keys(self.view, &key, ROW_PREFIX_LEN)?;
                self.rows.entry(key).or_default();
                self.add_rows(odd)
            }
            ScanPlan::IndexScan {
                index_id,
                key_expr,
                next_keys,
                ..
            } => {
                let index = schema.indexes.iter().find(|i| i.id == *index_id);
                let data_type = index.and_then(|i| i.leading_type(schema));
                let data_type = data_type.ok_or_else(|| SqlError::internal("unknown index"))?;
                let (value, true) = key_bound(eval_expr(key_expr, env)?, data_type)? else {
                    return Ok(true);
                };
                // Nothing equals NULL.
                if value.is_null() {
                    return Ok(true);
                }
                if value.has_other_keys() {
                    return Ok(false);
                }
                let prefix = index_scan_prefix(schema.id, *index_id, value, next_keys);
                let odd = odd_keys(self.view, &prefix, INDEX_PREFIX_LEN)?;
                let Some(entries) = self.prefix(&prefix, true)? else {
                    return Ok(false);
                };
                let width = width(*index_id)?;
                Ok(self.add_entries(entries, width)? && self.add_entries(odd, width)?)
            }
            ScanPlan::IndexRangeScan {
                index,
                eq,
                low,
                high,
                ..
            } => {
                let (start, end) = index_range(schema, index.as_ref(), eq, low, high, env)?;
                let Some(prefix) = equal_prefix(schema, index.as_ref(), eq, env)? else {
                    return Ok(true);
                };
                let mut odd = match first_tag(
                    schema,
                    (index.as_ref(), eq.len()),
                    (&start, &end),
                    prefix.len(),
                ) {
                    Some((before, tag)) => odd_entries(self.view, before, tag)?,
                    None => Vec::new(),
                };
                odd.extend(odd_keys(self.view, &prefix, key_start(index.as_ref()))?);
                let (start, end) = (start.as_deref(), end.as_deref());
                let Some(entries) = self.range(start, end, index.is_some())? else {
                    return Ok(false);
                };
                match index {
                    None => Ok(self.add_rows(entries)? && self.add_rows(odd)?),
                    Some((_, id, _)) => {
                        let width = width(*id)?;
                        Ok(self.add_entries(entries, width)? && self.add_entries(odd, width)?)
                    }
                }
            }
            ScanPlan::KeyLookup(lookup) => {
                let mut odd = OddKeys::default();
                let index = match &lookup.index {
                    None => None,
                    Some((_, id)) => Some(width(*id)?),
                };
                let prefix = match index {
                    None => ROW_PREFIX_LEN,
                    Some(_) => INDEX_PREFIX_LEN,
                };
                for key in &lookup.keys {
                    self.interrupt.tick()?;
                    let odd = odd.next_to(self.view, key, prefix)?;
                    let goes_on = match index {
                        None if lookup.whole_row_key => {
                            self.rows.entry(key.clone()).or_default();
                            self.add_rows(odd)?
                        }
                        _ => {
                            let Some(entries) = self.prefix(key, index.is_some())? else {
                                return Ok(false);
                            };
                            match index {
                                None => self.add_rows(entries)? && self.add_rows(odd)?,
                                Some(width) => {
                                    self.add_entries(entries, width)?
                                        && self.add_entries(odd, width)?
                                }
                            }
                        }
                    };
                    if !goes_on {
                        return Ok(false);
                    }
                }
                Ok(true)
            }
            _ => Err(SqlError::internal("not a lookup")),
        }
    }
}

/// Each row that one of the sides finds, once and in the order of the table. `Err` has the other plan
/// if they find many more than expected.
pub(super) fn run(
    any: AnyOf,
    view: &dyn KvView,
    schema: &TableSchema,
    env: &RowEnv<'_>,
    interrupt: &Interrupt,
) -> SqlResult<Result<KeyedRows, ScanPlan>> {
    let mut found = Found {
        view,
        interrupt,
        rows: BTreeMap::new(),
        left: any.max_cost.saturating_mul(SCANNED_ROWS_PER_LOOKUP),
    };
    for side in &any.sides {
        if !found.add(side, schema, env)? {
            return Ok(Err(*any.other));
        }
    }
    let decoder = RowDecoder::new(schema);
    let mut found: Vec<_> = found.rows.into_iter().collect();
    let mut rows = Vec::with_capacity(found.len());
    let mut ahead = ReadAhead::default();
    for i in 0..found.len() {
        interrupt.tick()?;
        let row = match found[i].1.take() {
            Some(row) => Some(row),
            None => {
                let missing = found[i..].iter().filter(|(_, row)| row.is_none());
                ahead.before(view, missing.map(|(key, _)| &key[..]));
                view.kv_get(&found[i].0)?
            }
        };
        if let Some(row) = row {
            rows.push((std::mem::take(&mut found[i].0), decoder.decode(&row)?));
        }
    }
    Ok(Ok(rows))
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::ast::Statement;
    use crate::catalog::{encode_index_key, load_table};
    use crate::parser::parse_one;
    use kvist_store::{SimIo, StoreConfig, SystemClock};

    fn session(sql: &str) -> Session {
        let (data, wal) = (Arc::new(SimIo::new()), Arc::new(SimIo::new()));
        let clock = Arc::new(SystemClock);
        let store = KvistStore::open_with_io(data, wal, clock, StoreConfig::default()).unwrap();
        let mut s = Session::new(store, "main");
        s.execute_sql(sql).unwrap();
        s
    }

    /// The numbers of the rows that are read for `condition`, and if that is the whole table.
    fn read(s: &Session, condition: &str, change: impl Fn(&mut AnyOf)) -> (usize, bool) {
        let sql = format!("SELECT * FROM t WHERE {condition}");
        let Statement::Query(query) = parse_one(&sql).unwrap() else {
            panic!("not a query")
        };
        let SetExpr::Select(select) = &query.body else {
            panic!("not a SELECT")
        };
        let filter = select.where_clause.as_ref();
        let view = &s.store.read_branch("main").unwrap();
        let table = load_table(view, "t").unwrap().unwrap();
        let planning = Planning {
            view,
            env: &RowEnv::empty(&[], "main"),
            interrupt: &s.interrupt,
            max_lookup_cost: u64::MAX,
            known_rows: &[],
            stats: None,
        };
        let plan = plan_table_scan(&planning, &table, None, filter, &[], None).unwrap();
        let ScanPlan::AnyOf(mut any) = plan else {
            panic!("{sql}: {plan:?}")
        };
        change(&mut any);
        let (plan, mut all) = (ScanPlan::AnyOf(any), false);
        let rows = run_table_scan(
            plan,
            view,
            &table,
            None,
            filter,
            &[],
            &[],
            "main",
            &s.interrupt,
            &mut all,
        );
        (rows.unwrap().len(), all)
    }

    #[test]
    fn sides_stop_if_they_find_too_much() {
        let s = session(
            "CREATE TABLE t (id INT PRIMARY KEY, a INT, b INT, c INT);
             CREATE INDEX t_a ON t (a); CREATE INDEX t_b ON t (b); CREATE INDEX t_ca ON t (c, a);
             INSERT INTO t SELECT g, g % 100, g % 101, g % 10 FROM generate_series(1, 10000) g",
        );
        for condition in [
            "a = 5 OR b = 7",
            "a IN (5, 6) OR b = 7",
            "id < 200 OR b = 7",
            "b = 7 OR id BETWEEN 100 AND 300",
            "a = 5 OR b > 99",
        ] {
            let (rows, all) = read(&s, condition, |_| {});
            assert!(rows < 500 && !all, "{condition}: {rows} rows");
            // The estimate was much too low.
            assert_eq!(read(&s, condition, |any| any.max_cost = 20), (10_000, true));
        }
        // An index was the other plan.
        let (condition, other) = ("c = 1 AND (id < 9 OR b = 7)", 1_000);
        let (rows, all) = read(&s, condition, |_| {});
        assert!(rows < 150 && !all, "{condition}: {rows} rows");
        assert_eq!(read(&s, condition, |any| any.max_cost = 5), (other, false));
    }

    /// Numbers in the keys and indexes of the first version, see `old_keys.rs`.
    #[test]
    fn old_keys_are_found() {
        let mut s = session(
            "CREATE TABLE t (k NUMERIC PRIMARY KEY, n NUMERIC, f FLOAT8, a INT);
             CREATE INDEX t_n ON t (n); CREATE INDEX t_f ON t (f); CREATE INDEX t_a ON t (a);
             CREATE INDEX t_an ON t (a, n); CREATE INDEX t_na ON t (n, a);
             INSERT INTO t SELECT g, g / 4.0, g % 50, g % 40 FROM generate_series(0, 1999) g",
        );
        let view = s.store.read_branch("main").unwrap();
        let table = load_table(&view, "t").unwrap().unwrap();
        let mut batch = WriteBatch::new("main");
        let numeric = |n: f64| Value::Numeric(PgNumeric::from_f64(n).unwrap());
        for g in (0..2000).step_by(2).map(f64::from) {
            let new = encode_row_key(table.id, &[numeric(g)]);
            let old = encode_row_key(table.id, &[Value::Float64(g)]);
            let row = view.kv_get(&new).unwrap().unwrap();
            batch.delete(new.clone());
            batch.put(old.clone(), row);
            let zero = |f: f64| if f == 0.0 { -0.0 } else { f };
            let (n, a) = (g / 4.0, Value::Int64(g as i64 % 40));
            for (index, from, to) in [
                (0, vec![numeric(n)], vec![Value::Float64(n)]),
                (
                    1,
                    vec![Value::Float64(g % 50.0)],
                    vec![Value::Float64(zero(g % 50.0))],
                ),
                (2, vec![a.clone()], vec![a.clone()]),
                (
                    3,
                    vec![a.clone(), numeric(n)],
                    vec![a.clone(), Value::Float64(n)],
                ),
                (4, vec![numeric(n), a.clone()], vec![Value::Float64(n), a]),
            ] {
                let id = table.indexes[index].id;
                let entry = encode_index_key(table.id, id, &from, &new);
                assert!(view.kv_get(&entry).unwrap().is_some());
                batch.delete(entry);
                batch.put(encode_index_key(table.id, id, &to, &old), Vec::new());
            }
        }
        s.store.commit(batch).unwrap();
        for (condition, want) in [
            ("k = 4 OR a = 6", 51),
            ("k = 5 OR n = 1.5", 2),
            ("n = 1.5 OR a = 6", 50),
            ("n IN (1.5, 1.75) OR k IN (8, 9)", 4),
            ("f = 0 OR k = 3", 41),
            ("f = 0 OR k = 100", 40),
            // This has to look at all old keys.
            ("n < 2 OR k >= 1995", 13),
            ("n BETWEEN 1 AND 1.75 OR k BETWEEN 1995 AND 1996", 6),
        ] {
            if !condition.contains("BETWEEN") && !condition.contains('<') {
                let (_, all) = read(&s, condition, |_| {});
                assert!(!all, "{condition}");
            }
            for sql in [
                format!("SELECT * FROM t WHERE {condition}"),
                format!("UPDATE t SET a = a WHERE {condition} RETURNING k"),
            ] {
                s.execute_sql("BEGIN").unwrap();
                let res = s.execute_sql(&sql).unwrap();
                assert_eq!(res[0].rows.len(), want, "{sql}");
                s.execute_sql("ROLLBACK").unwrap();
            }
        }
        // A range after a fixed value. The rows with an even `k` are the old ones.
        for (condition, want) in [
            ("(a = 6 AND n > 400) OR k = 3", 11),
            ("(a = 7 AND n > 400) OR k = 4", 11),
            ("(a = 6 AND n IS NOT NULL) OR k = 3", 51),
            ("(a = 6 AND n BETWEEN 1.5 AND 11.5) OR k = 8", 3),
            ("(n = 1.5 AND a > 3) OR k = 3", 2),
            ("(n = 1.75 AND a > 3) OR k = 4", 2),
            ("(n = 1.5 AND a > 6) OR k = 4", 1),
        ] {
            let has_fixed = |side: &ScanPlan| matches!(side, ScanPlan::IndexRangeScan { eq, .. } if !eq.is_empty());
            let (_, all) = read(&s, condition, |any| {
                assert!(any.sides.iter().any(has_fixed), "{condition}: {any:?}");
            });
            assert!(!all, "{condition}");
            let ids = |s: &mut Session, condition: &str| {
                let sql = format!("SELECT k::int FROM t WHERE {condition} ORDER BY 1");
                format!("{:?}", s.execute_sql(&sql).unwrap()[0].rows)
            };
            let found = ids(&mut s, condition);
            let scanned = ids(&mut s, &format!("COALESCE({condition}, false)"));
            assert_eq!(found, scanned, "{condition}");
            assert_eq!(found.matches("Int").count(), want, "{condition}: {found}");
        }
    }
}
