//! Finds rows by the values that `=`, `IN (..)` and `= ANY(..)` allow for the leading columns of the
//! primary key or of an index.

use std::borrow::Cow;
use std::cmp::Ordering;
use std::collections::hash_map::Entry;
use std::collections::{BTreeSet, HashMap};
use std::iter::repeat_n;
use std::ops::Range;

use kvist_store::next_prefix;

use crate::ast::{BinaryOp, Expr, IndexMethod};
use crate::catalog::{
    IndexSchema, KvView, TableSchema, encode_index_lookup_prefix, index_prefix, row_prefix,
};
use crate::error::{SqlError, SqlResult};
use crate::eval::{RowEnv, any_all_items, eval_expr};
use crate::executor::{EncodedRange, index_range, key_bound};
use crate::interrupt::Interrupt;
use crate::partial_index::{has_entries_for_all, lists_all};
use crate::planner::{
    KeySlot, KeyValue, Planning, ScanPlan, extract_col_for_scan, is_const_or_param,
    matches_key_slot, null_tested_column,
};
use crate::read_ahead::ReadAhead;
use crate::stats::{SEQSCAN_SELECTIVITY_CUTOFF, STATS_SEQSCAN_MIN_ROWS};
use crate::types::{DataType, Value, encode_sort_key};

/// Finding a row by its key costs about as much as reading this many rows of a scan.
pub(crate) const SCANNED_ROWS_PER_LOOKUP: u64 = 4;
/// Up to this cost, lookups are not compared with a scan. They also let a transaction or a live
/// query depend on fewer rows.
pub(crate) const FEW_LOOKUPS: u64 = 16;
/// Limit for combinations of several values of one column with several of another, for the memory
/// they take. One value does not add any, however long the other list is, nor do known rows.
pub(crate) const MAX_COMBINATIONS: usize = 100_000;
/// Usually, no more pending writes than this are counted in a range.
pub(crate) const FEW_PENDING_WRITES: usize = 256;

#[derive(Debug, Clone)]
pub struct KeyLookup {
    pub table: String,
    /// `None` = Primary Key B+Tree.
    pub index: Option<(String, u32)>,
    /// The leading columns of the key whose values are known.
    pub columns: Vec<String>,
    /// Encoded values of `columns`, distinct and in order.
    pub keys: Vec<Vec<u8>>,
    /// The keys are complete row keys.
    pub whole_row_key: bool,
    /// Estimated cost, as a number of rows found by their key.
    pub cost: u64,
}

impl KeyLookup {
    pub fn describe(&self) -> String {
        let index = self.index.as_ref().map_or("PRIMARY KEY", |(name, _)| name);
        format!(
            "KeyLookup on {} using {index} ({}; keys={})",
            self.table,
            self.columns.join(", "),
            self.keys.len()
        )
    }
}

/// Roughly how many entries `[start, end)` holds, or more if it has at least `far` pending writes.
pub(crate) fn rough_size(
    view: &dyn KvView,
    start: Option<&[u8]>,
    end: Option<&[u8]>,
    far: usize,
) -> SqlResult<u64> {
    Ok(view
        .kv_rough_size(start, end)?
        .saturating_add(view.kv_pending_writes(start, end, far) as u64))
}

/// Leading key slots of a candidate lookup key: borrowed column slice for PK/plain indexes
/// (zero heap allocation), or owned `Vec<KeySlot>` for expression indexes.
enum CandidateSlots<'a> {
    Columns(&'a [usize]),
    Expr(Vec<KeySlot>),
}

impl<'a> CandidateSlots<'a> {
    fn len(&self) -> usize {
        match self {
            Self::Columns(cols) => cols.len(),
            Self::Expr(slots) => slots.len(),
        }
    }

    fn is_empty(&self) -> bool {
        self.len() == 0
    }

    fn as_columns(&self) -> Option<&'a [usize]> {
        match self {
            Self::Columns(cols) => Some(cols),
            Self::Expr(_) => None,
        }
    }

    fn get(&self, i: usize) -> Option<KeySlot> {
        match self {
            Self::Columns(cols) => cols.get(i).copied().map(KeySlot::Column),
            Self::Expr(slots) => slots.get(i).copied(),
        }
    }

    fn iter(&self) -> impl Iterator<Item = KeySlot> + '_ {
        (0..self.len()).filter_map(|i| self.get(i))
    }
}

/// A key, and its leading slots whose values are known.
type Candidate<'a> = (Option<&'a IndexSchema>, CandidateSlots<'a>);

/// The values that several columns can have together, for `(a, b) IN ((1, 2), (3, 4))`.
pub(crate) struct KnownRows {
    columns: Vec<usize>,
    /// The key encoding of each column.
    rows: Vec<Vec<Vec<u8>>>,
}

impl KnownRows {
    /// Leaves out columns with a value that may equal one with another key. `None` if there are no
    /// others.
    pub fn new(
        schema: &TableSchema,
        columns: Vec<usize>,
        rows: impl IntoIterator<Item = Vec<Value>>,
        interrupt: &Interrupt,
    ) -> SqlResult<Option<Self>> {
        let mut known = Vec::new();
        let mut has_keys = vec![true; columns.len()];
        'rows: for row in rows {
            interrupt.tick()?;
            let mut keys = Vec::with_capacity(columns.len());
            for (i, (v, &c)) in row.into_iter().zip(&columns).enumerate() {
                if v.is_null() {
                    // `= NULL` is never true.
                    continue 'rows;
                }
                let mut key = Vec::new();
                match equal_value(v, &schema.columns[c].data_type) {
                    Equal::Unknown => has_keys[i] = false,
                    Equal::None => continue 'rows,
                    Equal::One(v) => encode_sort_key(&[v], &mut key),
                }
                keys.push(key);
            }
            known.push(keys);
        }
        if has_keys.contains(&false) {
            for keys in &mut known {
                interrupt.tick()?;
                let mut has_key = has_keys.iter();
                keys.retain(|_| has_key.next() == Some(&true));
            }
        }
        let columns: Vec<usize> = (columns.into_iter().zip(has_keys))
            .filter_map(|(c, has_key)| has_key.then_some(c))
            .collect();
        Ok((!columns.is_empty()).then_some(Self {
            columns,
            rows: known,
        }))
    }

    fn place(&self, column: usize) -> Option<usize> {
        self.columns.iter().position(|&c| c == column)
    }
}

/// What `filter` tells about the key slots of the table.
#[derive(Default)]
struct Conditions<'a> {
    by_slot: HashMap<KeySlot, Vec<&'a Expr>>,
    rows: Vec<KnownRows>,
}

/// The columns of the primary key, and of the indexes that list all rows that `filter` allows by
/// their columns.
pub(crate) fn lookup_keys<'a>(
    schema: &'a TableSchema,
    alias: Option<&'a str>,
    filter: Option<&'a Expr>,
    env: &'a RowEnv<'_>,
) -> impl Iterator<Item = (Option<&'a IndexSchema>, &'a Vec<usize>)> {
    let indexes = (schema.indexes.iter()).filter(move |i| lists_all(i, schema, alias, filter, env));
    let keys = schema
        .has_pk_row_key()
        .then_some((None, &schema.primary_key))
        .into_iter();
    keys.chain(indexes.map(|i| (Some(i), &i.columns)))
}

/// Can knowing the values of `column` help to find rows by their key?
pub(crate) fn is_in_lookup_key(schema: &TableSchema, column: usize) -> bool {
    has_one_key_per_value(&schema.columns[column].data_type)
        && lookup_keys(schema, None, None, &RowEnv::empty(&[], ""))
            .any(|(_, columns)| columns.contains(&column))
}

/// Is there a key that starts with `column`?
pub(crate) fn starts_lookup_key(schema: &TableSchema, column: usize) -> bool {
    has_one_key_per_value(&schema.columns[column].data_type)
        && lookup_keys(schema, None, None, &RowEnv::empty(&[], ""))
            .any(|(_, columns)| columns.first() == Some(&column))
}

/// Those of `columns` that belong to the same key, for each key with several of them.
pub(crate) fn columns_of_one_key(schema: &TableSchema, columns: &[usize]) -> BTreeSet<Vec<usize>> {
    lookup_keys(schema, None, None, &RowEnv::empty(&[], ""))
        .map(|(_, key)| (columns.iter().copied().filter(|c| key.contains(c))).collect())
        .filter(|shared: &Vec<usize>| shared.len() > 1)
        .collect()
}

/// The cheapest key for the conditions in `filter`. `None` if `other` is cheaper.
pub fn find_key_lookup(
    planning: &Planning<'_>,
    schema: &TableSchema,
    alias: Option<&str>,
    filter: &Expr,
    other: &ScanPlan,
) -> SqlResult<Option<KeyLookup>> {
    let expr_slots: Vec<KeySlot> = if schema
        .indexes
        .iter()
        .any(|i| i.method == IndexMethod::BTree && i.is_expression_index())
    {
        schema
            .indexes
            .iter()
            .filter(|i| i.method == IndexMethod::BTree && i.is_expression_index())
            .filter_map(|i| KeySlot::of_index(Some(i), schema))
            .flatten()
            .filter(|s| matches!(s, KeySlot::Expr { .. }))
            .collect()
    } else {
        Vec::new()
    };
    let mut conditions = Conditions::default();
    collect_conditions(
        planning,
        schema,
        alias,
        filter,
        &expr_slots,
        &mut conditions,
    )?;
    let known_rows: Vec<&KnownRows> = conditions.rows.iter().chain(planning.known_rows).collect();
    let conditions = &conditions.by_slot;
    if conditions.is_empty() && known_rows.is_empty() {
        return Ok(None);
    }
    // Does `other` read all rows with one value of this slot, or fewer of them?
    let has_one_value = |slot: KeySlot| match other {
        ScanPlan::IndexScan { index_id, .. } => schema
            .indexes
            .iter()
            .find(|i| i.id == *index_id)
            .is_some_and(|i| {
                if !i.is_expression_index() {
                    i.columns.first().copied().map(KeySlot::Column) == Some(slot)
                } else {
                    KeySlot::of_index(Some(i), schema)
                        .is_some_and(|slots| slots.first() == Some(&slot))
                }
            }),
        ScanPlan::IndexRangeScan { index, eq, .. } => match index {
            None => {
                schema.has_pk_row_key()
                    && schema
                        .primary_key
                        .iter()
                        .zip(eq.iter())
                        .any(|(&c, (_, v))| {
                            KeySlot::Column(c) == slot && matches!(v, KeyValue::Equal(_))
                        })
            }
            Some((_, id, _)) => schema
                .indexes
                .iter()
                .find(|i| i.id == *id)
                .is_some_and(|i| {
                    if !i.is_expression_index() {
                        i.columns.iter().zip(eq.iter()).any(|(&c, (_, v))| {
                            KeySlot::Column(c) == slot && matches!(v, KeyValue::Equal(_))
                        })
                    } else {
                        KeySlot::of_index(Some(i), schema).is_some_and(|slots| {
                            slots
                                .iter()
                                .zip(eq.iter())
                                .any(|(&s, (_, v))| s == slot && matches!(v, KeyValue::Equal(_)))
                        })
                    }
                }),
        },
        _ => false,
    };
    let stats_for_cutoff = if matches!(
        other,
        ScanPlan::SeqScan {
            limit_pushdown: None,
            ..
        }
    ) && known_rows.is_empty()
        && !planning.view.tracks_reads()
    {
        planning
            .table_stats(schema.id)?
            .filter(|s| s.row_count >= STATS_SEQSCAN_MIN_ROWS)
    } else {
        None
    };
    let is_known = |s: KeySlot| {
        conditions.contains_key(&s)
            || s.as_column()
                .is_some_and(|c| known_rows.iter().any(|k| k.place(c).is_some()))
    };
    let is_eq = |c: &&Expr| {
        matches!(
            c,
            Expr::Binary {
                op: BinaryOp::Eq,
                ..
            }
        )
    };
    // All indexes with all rows find as many for a value, except if there is only one.
    let is_as_good = |i: &IndexSchema| {
        matches!(other, ScanPlan::IndexScan { index_id, .. } if i.id == *index_id)
            || i.where_clause.is_none() && !(i.unique && i.key_len() == 1)
    };
    let keep_candidate = |index: Option<&IndexSchema>, slots: &CandidateSlots<'_>| -> bool {
        if slots.is_empty() {
            return false;
        }
        // Skip non-partial secondary index lookups whose cached stats selectivity exceeds
        // `SEQSCAN_SELECTIVITY_CUTOFF` when `other` is already `SeqScan` (still exempting
        // unique full-key single-value equality lookups, which match at most one row).
        let is_unique_single_eq = index.is_some_and(|idx| {
            idx.unique
                && slots.len() == idx.key_len()
                && slots
                    .iter()
                    .all(|s| conditions.get(&s).is_some_and(|cs| cs.iter().any(is_eq)))
        });
        if let (Some(stats), Some(idx), Some(cols)) =
            (stats_for_cutoff.as_deref(), index, slots.as_columns())
            && idx.where_clause.is_none()
            && !is_unique_single_eq
            && let Some(sel) = stats.estimate_key_columns_selectivity(
                schema,
                alias,
                cols,
                conditions,
                planning.env,
            )
            && sel > SEQSCAN_SELECTIVITY_CUTOFF
        {
            return false;
        }
        // Not what `other` does already.
        if slots.len() == 1
            && let Some(slot) = slots.get(0)
        {
            !(index.is_some_and(is_as_good)
                && has_one_value(slot)
                && conditions.get(&slot).is_some_and(|c| c.iter().any(is_eq)))
        } else {
            true
        }
    };
    let mut candidates: Vec<Candidate> = Vec::new();
    if schema.has_pk_row_key() {
        let known = schema
            .primary_key
            .iter()
            .take_while(|&&c| is_known(KeySlot::Column(c)))
            .count();
        let slots = CandidateSlots::Columns(&schema.primary_key[..known]);
        if keep_candidate(None, &slots) {
            candidates.push((None, slots));
        }
    }
    for idx in &schema.indexes {
        if !idx.is_expression_index() {
            if !lists_all(idx, schema, alias, Some(filter), planning.env) {
                continue;
            }
            let known = idx
                .columns
                .iter()
                .take_while(|&&c| is_known(KeySlot::Column(c)))
                .count();
            let slots = CandidateSlots::Columns(&idx.columns[..known]);
            if keep_candidate(Some(idx), &slots) {
                candidates.push((Some(idx), slots));
            }
        } else if has_entries_for_all(idx, schema, alias, Some(filter), planning.env)
            && let Some(mut raw_slots) = KeySlot::of_index(Some(idx), schema)
        {
            let known = raw_slots.iter().take_while(|&&s| is_known(s)).count();
            raw_slots.truncate(known);
            let slots = CandidateSlots::Expr(raw_slots);
            if keep_candidate(Some(idx), &slots) {
                candidates.push((Some(idx), slots));
            }
        }
    }
    if candidates.is_empty() {
        return Ok(None);
    }

    let mut values = HashMap::new();
    let mut find = |count_all| {
        let values = &mut values;
        cheapest_key(
            planning,
            schema,
            conditions,
            &known_rows,
            &candidates,
            other,
            values,
            count_all,
        )
    };
    let found = find(false)?;
    let stops_early = matches!(
        other,
        ScanPlan::SeqScan {
            limit_pushdown: Some(_),
            ..
        } | ScanPlan::IndexRangeScan {
            limit_pushdown: Some(_),
            ..
        }
    );
    if found.is_some() || stops_early {
        return Ok(found);
    }
    let start = row_prefix(schema.id);
    let end = next_prefix(&start);
    let few = FEW_PENDING_WRITES;
    if planning
        .view
        .kv_pending_writes(Some(&start), end.as_deref(), few)
        < few
    {
        return Ok(None);
    }
    // Keys with many pending writes looked more expensive than they are. `other` reads all it finds,
    // so counting that first costs little.
    find(true)
}

/// Encoded keys for one column, and whether any came from `IS NULL`.
struct EncodedValues {
    keys: Vec<Vec<u8>>,
    has_null: bool,
}

/// The values of the next column of a key.
enum Next<'a> {
    /// All of these for each key.
    List(&'a EncodedValues),
    /// Those in the known rows that start with the key, see [`next_in_rows`].
    Rows(Vec<(usize, Vec<KeyRows<'a>>)>),
}

/// A key, or the next part of one, and the known rows that have it.
type KeyRows<'a, K = &'a [u8]> = (K, Range<usize>);

/// The values that `rows`, which are in order, have in `place` for each of `keys`, if they are also in
/// `list`. Neighbors with the same rows are counted together.
fn next_in_rows<'a>(
    rows: &[&'a Vec<Vec<u8>>],
    keys: &[KeyRows<'_, Vec<u8>>],
    place: usize,
    list: Option<&[Vec<u8>]>,
) -> Vec<(usize, Vec<KeyRows<'a>>)> {
    let same_rows = keys.chunk_by(|(_, a), (_, b)| a == b);
    let next = same_rows.map(|same| {
        let mut end = same[0].1.start;
        let same_value = rows[same[0].1.clone()].chunk_by(|a, b| a[place] == b[place]);
        let values = same_value.filter_map(|with_value| {
            let value = &with_value[0][place];
            let start = end;
            end += with_value.len();
            let is_in_list = list.is_none_or(|l| l.binary_search(value).is_ok());
            is_in_list.then_some((value.as_slice(), start..end))
        });
        (same.len(), values.collect())
    });
    next.collect()
}

/// The cheapest of `candidates`. `None` if `other` is cheaper. `values` keeps the key encodings of the
/// known values by column. `count_all`: as many pending writes as it takes to compare the costs.
#[allow(clippy::too_many_arguments)]
fn cheapest_key(
    planning: &Planning<'_>,
    schema: &TableSchema,
    conditions: &HashMap<KeySlot, Vec<&Expr>>,
    known_rows: &[&KnownRows],
    candidates: &[Candidate<'_>],
    other: &ScanPlan,
    values: &mut HashMap<KeySlot, Option<EncodedValues>>,
    count_all: bool,
) -> SqlResult<Option<KeyLookup>> {
    let is_scan = matches!(other, ScanPlan::SeqScan { .. });
    let floor = FEW_LOOKUPS.min(planning.max_lookup_cost);
    // Defer `estimate_cost(other)`: a single-key full PK / unique non-partial non-deferrable
    // non-NULL lookup (or a small `SeqScan` replacement within `floor`) needs no rough-size probe.
    let cached_limit = std::cell::Cell::new(None::<u64>);
    let get_limit = || -> SqlResult<u64> {
        if let Some(limit) = cached_limit.get() {
            return Ok(limit);
        }
        let mut limit = match estimate_cost(planning, schema, other, count_all) {
            Ok(cost) => cost,
            Err(e) if e.is_needs_offload() => return Err(e),
            Err(_) => 0,
        };
        if is_scan {
            limit = limit.max(FEW_LOOKUPS);
        }
        let limit = limit.min(planning.max_lookup_cost);
        cached_limit.set(Some(limit));
        Ok(limit)
    };
    let mut best: Option<KeyLookup> = None;
    // Rows first: they give fewer keys than all combinations of their values.
    let ways = known_rows.iter().map(|k| Some(*k)).chain([None]);
    let ways = ways.flat_map(|known| {
        candidates
            .iter()
            .map(move |(idx, cols)| (known, (*idx, cols)))
    });
    for (known, (index, cols)) in ways {
        let place = |slot: KeySlot| known.and_then(|k| slot.as_column().and_then(|c| k.place(c)));
        if known.is_some() && !cols.iter().any(|s| place(s).is_some()) {
            continue;
        }
        // Use the first `matched` slots, if that is cheaper than what is known so far.
        let mut consider =
            |keys: Cow<'_, [KeyRows<'_, Vec<u8>>]>, matched: usize, has_null: bool| {
                let whole_row_key = index.is_none() && matched == schema.primary_key.len();
                let unique_non_null = !has_null
                    && index.is_some_and(|i| {
                        i.is_unique_btree() && !i.deferrable && matched == i.key_len()
                    });
                let at_most_one_row = whole_row_key || unique_non_null;
                let per_key = if index.is_none() { 1u64 } else { 2u64 };
                let max = match &best {
                    Some(b) => b.cost.checked_sub(1),
                    None if at_most_one_row
                        && (keys.len() == 1 && per_key <= floor
                            || is_scan && (keys.len() as u64).saturating_mul(per_key) <= floor) =>
                    {
                        Some(floor)
                    }
                    None => Some(get_limit()?),
                };
                if matched > 0
                    && let Some(max) = max
                    && let Some(cost) = lookup_cost(
                        planning,
                        &keys,
                        index.is_none(),
                        at_most_one_row,
                        max,
                        count_all,
                    )?
                {
                    best = Some(KeyLookup {
                        table: schema.name.clone(),
                        index: index.map(|i| (i.name.clone(), i.id)),
                        columns: cols
                            .iter()
                            .take(matched)
                            .map(|s| s.describe(schema))
                            .collect(),
                        keys: (keys.into_owned().into_iter())
                            .map(|(key, _)| key)
                            .collect(),
                        whole_row_key,
                        cost,
                    });
                }
                Ok::<_, SqlError>(())
            };
        // The known rows in the order of the key, so that those that start with the same values are
        // next to each other.
        let places: Vec<usize> = cols.iter().filter_map(place).collect();
        let mut rows: Vec<&Vec<Vec<u8>>> = known.map_or(Vec::new(), |k| k.rows.iter().collect());
        rows.sort_by(|a, b| {
            let by = places.iter().map(|&p| a[p].cmp(&b[p]));
            by.fold(Ordering::Equal, Ordering::then)
        });
        planning.interrupt.check()?;
        let start = match index {
            None => row_prefix(schema.id),
            Some(i) => index_prefix(schema.id, i.id),
        };
        // Each key, and which of `rows` start with it.
        let mut keys = vec![(start, 0..rows.len())];
        let mut matched = 0;
        let mut has_null = false;
        for slot in cols.iter() {
            let list = match conditions.get(&slot) {
                None => None,
                Some(conditions) => match values.entry(slot) {
                    Entry::Occupied(e) => e.into_mut().as_ref(),
                    Entry::Vacant(e) => {
                        let Some(dt) = slot.data_type(schema) else {
                            break;
                        };
                        let mut lists = Vec::new();
                        for c in conditions {
                            lists.extend(encoded_values(c, dt, planning)?);
                        }
                        e.insert(lists.into_iter().min_by_key(|v| (v.keys.len(), v.has_null)))
                            .as_ref()
                    }
                },
            };
            let next = match (place(slot), list) {
                (Some(place), list) => Next::Rows(next_in_rows(
                    &rows,
                    &keys,
                    place,
                    list.map(|v| v.keys.as_slice()),
                )),
                (None, Some(list)) => Next::List(list),
                (None, None) => break,
            };
            let combinations = match &next {
                Next::Rows(next) => next.iter().map(|(keys, n)| keys * n.len()).sum(),
                Next::List(list) => keys.len().saturating_mul(list.keys.len()),
            };
            if combinations > keys.len() && combinations as u64 > FEW_LOOKUPS {
                // Reading more rows for each of fewer keys may be cheaper.
                consider(Cow::Borrowed(&keys), matched, has_null)?;
                let max = MAX_COMBINATIONS.max(rows.len());
                if combinations as u64 > get_limit()? || keys.len() > 1 && combinations > max {
                    keys.clear();
                    matched = 0;
                    break;
                }
            }
            let mut longer = Vec::with_capacity(combinations);
            let mut add = |key: &[u8], value: &[u8], rows: &Range<usize>| {
                planning.interrupt.tick()?;
                longer.push(([key, value].concat(), rows.clone()));
                Ok::<_, SqlError>(())
            };
            match next {
                Next::Rows(next) => {
                    let next = next.iter().flat_map(|(count, n)| repeat_n(n, *count));
                    for ((key, _), next) in keys.iter().zip(next) {
                        for (value, rows) in next {
                            add(key, value, rows)?;
                        }
                    }
                }
                Next::List(list) => {
                    has_null |= list.has_null;
                    for (key, rows) in &keys {
                        for value in &list.keys {
                            add(key, value, rows)?;
                        }
                    }
                }
            }
            keys = longer;
            matched += 1;
        }
        consider(Cow::Owned(keys), matched, has_null)?;
        if best.as_ref().is_some_and(|b| b.cost == 0) {
            // No row can match.
            break;
        }
    }
    Ok(best)
}

/// The cost of reading what is below all of `keys`. `None` if it is more than `max`.
fn lookup_cost(
    planning: &Planning<'_>,
    keys: &[KeyRows<'_, Vec<u8>>],
    primary_key: bool,
    at_most_one_row: bool,
    max: u64,
    count_all: bool,
) -> SqlResult<Option<u64>> {
    // An index entry only leads to the row.
    let (per_key, rows_per_lookup) = if primary_key {
        (1, SCANNED_ROWS_PER_LOOKUP)
    } else {
        (2, 1)
    };
    let mut cost = keys.len() as u64 * per_key;
    if !at_most_one_row {
        let mut ahead = ReadAhead::default();
        for (i, (key, _)) in keys.iter().enumerate() {
            if cost > max {
                break;
            }
            planning.interrupt.tick()?;
            ahead.before(planning.view, keys[i..].iter().map(|(key, _)| &key[..]));
            let end = next_prefix(key);
            let far = if count_all {
                // This many are too expensive.
                (max - cost)
                    .saturating_add(1)
                    .saturating_mul(rows_per_lookup) as usize
            } else {
                FEW_PENDING_WRITES
            };
            let rows = match rough_size(planning.view, Some(key), end.as_deref(), far) {
                Ok(rows) => rows,
                Err(e) if e.is_needs_offload() => return Err(e),
                Err(_) => u64::MAX,
            };
            cost = cost.saturating_add(rows / rows_per_lookup);
        }
    }
    Ok((cost <= max).then_some(cost))
}

/// The start of the entries that a [`ScanPlan::IndexScan`] reads.
pub(crate) fn index_scan_prefix(table: u32, index: u32, key: Value, next: &[Value]) -> Vec<u8> {
    let keys = [&[key], next].concat();
    encode_index_lookup_prefix(table, index, &keys)
}

/// What a plan reads.
pub(crate) enum Work {
    /// This costs as much as finding so many rows by their key.
    Lookups(u64),
    /// All in this range, and how many of its entries cost as much as finding a row by its key.
    Range(EncodedRange, u64),
}

pub(crate) fn work_of(
    planning: &Planning<'_>,
    schema: &TableSchema,
    plan: &ScanPlan,
) -> SqlResult<Work> {
    let env = planning.env;
    let prefix_range = |p: Vec<u8>| {
        let end = next_prefix(&p);
        (Some(p), end)
    };
    let all_rows = || {
        let range = prefix_range(row_prefix(schema.id));
        (range, SCANNED_ROWS_PER_LOOKUP)
    };
    let (range, rows_per_lookup) = match plan {
        ScanPlan::SeqScan { .. } => all_rows(),
        ScanPlan::PkLookup { pk_expr, .. } => {
            let data_type = &schema.columns[schema.primary_key[0]].data_type;
            let (key, _) = key_bound(eval_expr(pk_expr, env)?, data_type)?;
            if !key.has_other_keys() {
                return Ok(Work::Lookups(1));
            }
            all_rows()
        }
        ScanPlan::IndexScan {
            index_id,
            key_expr,
            next_keys,
            ..
        } => {
            let idx = schema.indexes.iter().find(|i| i.id == *index_id);
            let data_type =
                (idx.and_then(|i| i.leading_type(schema))).expect("planned index exists");
            let (key, _) = key_bound(eval_expr(key_expr, env)?, data_type)?;
            if key.is_null() {
                // Nothing equals NULL.
                return Ok(Work::Lookups(1));
            }
            if key.has_other_keys() {
                all_rows()
            } else if idx.is_some_and(|i| {
                i.is_unique_btree() && !i.deferrable && 1 + next_keys.len() == i.key_len()
            }) && next_keys
                .iter()
                .all(|v| !v.is_null() && !v.has_other_keys())
            {
                // All columns of a unique, non-partial, non-deferrable B-Tree index are bound by
                // non-NULL equality, so at most one row can match.
                return Ok(Work::Lookups(2));
            } else {
                let prefix = index_scan_prefix(schema.id, *index_id, key, next_keys);
                (prefix_range(prefix), 1)
            }
        }
        ScanPlan::IndexRangeScan {
            index,
            eq,
            low,
            high,
            ..
        } => {
            let range = index_range(schema, index.as_ref(), eq, low, high, env)?;
            let rows_per_lookup = match index {
                None => SCANNED_ROWS_PER_LOOKUP,
                Some(_) => 1,
            };
            (range, rows_per_lookup)
        }
        ScanPlan::GinJsonbScan { est: Some(est), .. }
        | ScanPlan::GinTextScan { est: Some(est), .. } => return Ok(Work::Lookups(est.cost)),
        ScanPlan::NoRows { .. } => return Ok(Work::Lookups(0)),
        ScanPlan::AnyOf(any) => return Ok(Work::Lookups(any.cost)),
        // Unknown.
        _ => return Ok(Work::Lookups(FEW_LOOKUPS)),
    };
    Ok(Work::Range(range, rows_per_lookup))
}

/// What `plan` costs, as a number of rows found by their key.
pub(crate) fn estimate_cost(
    planning: &Planning<'_>,
    schema: &TableSchema,
    plan: &ScanPlan,
    count_all: bool,
) -> SqlResult<u64> {
    let ((start, end), rows_per_lookup) = match work_of(planning, schema, plan)? {
        Work::Lookups(cost) => return Ok(cost),
        Work::Range(range, rows_per_lookup) => (range, rows_per_lookup),
    };
    let far = if count_all {
        usize::MAX
    } else {
        FEW_PENDING_WRITES
    };
    let rows = rough_size(planning.view, start.as_deref(), end.as_deref(), far)?;
    Ok((rows / rows_per_lookup).saturating_add(1))
}

/// Add the parts of `filter` that compare columns or indexed expressions with constants.
fn collect_conditions<'a>(
    planning: &Planning<'_>,
    schema: &TableSchema,
    alias: Option<&str>,
    filter: &'a Expr,
    expr_slots: &[KeySlot],
    out: &mut Conditions<'a>,
) -> SqlResult<()> {
    if let Expr::Binary {
        left,
        op: BinaryOp::And,
        right,
    } = filter
    {
        collect_conditions(planning, schema, alias, left, expr_slots, out)?;
        collect_conditions(planning, schema, alias, right, expr_slots, out)?;
    } else if let Some(col) = compared_column(filter, schema, alias)
        && let Some(col) = schema.col_index(col)
    {
        out.by_slot
            .entry(KeySlot::Column(col))
            .or_default()
            .push(filter);
    } else if !expr_slots.is_empty()
        && let slots = compared_expr_slots(filter, schema, alias, expr_slots)
        && !slots.is_empty()
    {
        for slot in slots {
            out.by_slot.entry(slot).or_default().push(filter);
        }
    } else if let Some(rows) = known_rows(planning, schema, alias, filter)? {
        out.rows.push(rows);
    }
    Ok(())
}

/// Expression slots in `expr_slots` that `expr` constrains to a set of constants or `IS NULL`.
fn compared_expr_slots(
    expr: &Expr,
    schema: &TableSchema,
    alias: Option<&str>,
    expr_slots: &[KeySlot],
) -> Vec<KeySlot> {
    let matching = |target: &Expr, is_null_test: bool| -> Vec<KeySlot> {
        expr_slots
            .iter()
            .copied()
            .filter(|&slot| {
                (!is_null_test || !matches!(slot.data_type(schema), Some(DataType::Composite(_))))
                    && matches_key_slot(target, slot, schema, alias, false)
            })
            .collect()
    };
    match expr {
        Expr::InList {
            expr,
            list,
            negated: false,
        } if list.iter().all(is_const_list) => matching(expr, false),
        Expr::AnyAll {
            expr,
            op: BinaryOp::Eq,
            all: false,
            right,
        } if is_const_list(right) => matching(expr, false),
        Expr::Binary {
            left,
            op: BinaryOp::Eq,
            right,
        } if is_const_or_param(right) => matching(left, false),
        Expr::Binary {
            left,
            op: BinaryOp::Eq,
            right,
        } if is_const_or_param(left) => matching(right, false),
        Expr::IsNull {
            expr,
            negated: false,
        } => matching(expr, true),
        Expr::Binary {
            left,
            op: BinaryOp::Or,
            right,
        } => {
            let mut a = compared_expr_slots(left, schema, alias, expr_slots);
            if a.is_empty() {
                return a;
            }
            let b = compared_expr_slots(right, schema, alias, expr_slots);
            a.retain(|slot| b.contains(slot));
            a
        }
        _ => Vec::new(),
    }
}

/// The rows that `a = 1 AND b = 2 OR a = 3 AND b = 4` allows, which is also `(a, b) IN (..)`. Only
/// the columns of keys that every part compares with a constant.
fn known_rows(
    planning: &Planning<'_>,
    schema: &TableSchema,
    alias: Option<&str>,
    filter: &Expr,
) -> SqlResult<Option<KnownRows>> {
    let mut alternatives = Vec::new();
    split(filter, BinaryOp::Or, &mut alternatives);
    if alternatives.len() < 2 {
        return Ok(None);
    }
    let is_in_key: Vec<bool> = (0..schema.columns.len())
        .map(|c| is_in_lookup_key(schema, c))
        .collect();
    let mut columns: Option<Vec<usize>> = None;
    let mut rows = Vec::with_capacity(alternatives.len());
    for alternative in alternatives {
        planning.interrupt.tick()?;
        let mut parts = Vec::new();
        split(alternative, BinaryOp::And, &mut parts);
        let equal: Vec<(usize, &Expr)> = (parts.into_iter())
            .filter_map(|part| equal_constant(part, schema, alias))
            .filter(|(column, _)| is_in_key[*column])
            .collect();
        let has = |c: usize| equal.iter().any(|(e, _)| *e == c);
        match &mut columns {
            None => {
                let mut first: Vec<usize> = equal.iter().map(|(c, _)| *c).collect();
                first.sort_unstable();
                first.dedup();
                columns = Some(first);
            }
            Some(columns) => columns.retain(|&c| has(c)),
        }
        if columns.as_ref().is_none_or(Vec::is_empty) {
            return Ok(None);
        }
        rows.push(equal);
    }
    let columns = columns.unwrap_or_default();
    let value = |row: &[(usize, &Expr)], column: usize| {
        let constant = row.iter().find(|(c, _)| *c == column);
        let (_, constant) = constant.ok_or_else(|| SqlError::internal("unknown column"))?;
        eval_expr(constant, planning.env)
    };
    let values: SqlResult<Vec<Vec<Value>>> = (rows.iter())
        .map(|row| columns.iter().map(|&c| value(row, c)).collect())
        .collect();
    match values {
        Ok(values) => KnownRows::new(schema, columns, values, planning.interrupt),
        Err(e) if e.is_needs_offload() => Err(e),
        // Left to the filter, see `encoded_values`.
        Err(_) => planning.interrupt.check().map(|()| None),
    }
}

/// Add the parts of `expr` between which `op` stands, in order.
fn split<'a>(expr: &'a Expr, op: BinaryOp, out: &mut Vec<&'a Expr>) {
    let mut rest = vec![expr];
    while let Some(expr) = rest.pop() {
        match expr {
            Expr::Binary {
                left,
                op: found,
                right,
            } if *found == op => rest.extend([&**right, &**left]),
            _ => out.push(expr),
        }
    }
}

/// The column that has to equal a constant, and that constant.
fn equal_constant<'a>(
    expr: &'a Expr,
    schema: &TableSchema,
    alias: Option<&str>,
) -> Option<(usize, &'a Expr)> {
    let Expr::Binary {
        left,
        op: BinaryOp::Eq,
        right,
    } = expr
    else {
        return None;
    };
    let (column, constant) = if is_const_or_param(right) {
        (left, right)
    } else if is_const_or_param(left) {
        (right, left)
    } else {
        return None;
    };
    let column = extract_col_for_scan(column, schema, alias)?;
    Some((schema.col_index(column)?, constant))
}

/// Like [`is_const_or_param`], for what can stand in a list or be one.
pub fn is_const_list(expr: &Expr) -> bool {
    match expr {
        Expr::ArrayLiteral(items) => items.iter().all(is_const_list),
        Expr::Cast { expr, .. } => is_const_list(expr),
        _ => is_const_or_param(expr),
    }
}

/// Is `expr` about the values of one column, or of the same ones on each side of an `OR`?
pub(crate) fn is_one_column(expr: &Expr, schema: &TableSchema, alias: Option<&str>) -> bool {
    compared_column(expr, schema, alias).is_some()
}

/// The column that `expr` allows only some constants for: `c = 1`, `c IN (1, 2)`, `c = ANY($1)`,
/// `c IS NULL`, and `OR` between such conditions.
fn compared_column<'a>(
    expr: &'a Expr,
    schema: &TableSchema,
    alias: Option<&str>,
) -> Option<&'a str> {
    match expr {
        Expr::InList {
            expr,
            list,
            negated: false,
        } if list.iter().all(is_const_list) => extract_col_for_scan(expr, schema, alias),
        Expr::AnyAll {
            expr,
            op: BinaryOp::Eq,
            all: false,
            right,
        } if is_const_list(right) => extract_col_for_scan(expr, schema, alias),
        Expr::Binary {
            left,
            op: BinaryOp::Eq,
            right,
        } if is_const_or_param(right) => extract_col_for_scan(left, schema, alias),
        Expr::Binary {
            left,
            op: BinaryOp::Eq,
            right,
        } if is_const_or_param(left) => extract_col_for_scan(right, schema, alias),
        Expr::Binary {
            left,
            op: BinaryOp::Or,
            right,
        } => {
            let (a, b) = (
                compared_column(left, schema, alias)?,
                compared_column(right, schema, alias)?,
            );
            a.eq_ignore_ascii_case(b).then_some(a)
        }
        Expr::IsNull {
            expr,
            negated: false,
        } => null_tested_column(expr, schema, alias),
        _ => None,
    }
}

/// The constants of a condition accepted by [`compared_column`] on a column of type `dt`. NULL if it
/// asks for that: nothing equals NULL.
fn constants(
    condition: &Expr,
    dt: &DataType,
    planning: &Planning<'_>,
    out: &mut Vec<Value>,
) -> SqlResult<()> {
    let env = planning.env;
    let mut add = |value: Value| {
        if !value.is_null() {
            out.push(value);
        }
    };
    match condition {
        Expr::InList { list, .. } => {
            for item in list {
                planning.interrupt.tick()?;
                add(eval_expr(item, env)?);
            }
        }
        Expr::AnyAll { right, .. } => {
            // The type of the column's values, which the filter goes by.
            let item = match dt {
                DataType::Int2 | DataType::Int4 | DataType::Oid | DataType::Xid => DataType::Int8,
                DataType::Float4 => DataType::Float8,
                dt => dt.clone(),
            };
            let items = any_all_items(eval_expr(right, env)?, item)?;
            items.unwrap_or_default().into_iter().for_each(add);
        }
        Expr::Binary {
            left,
            op: BinaryOp::Or,
            right,
        } => {
            constants(left, dt, planning, out)?;
            constants(right, dt, planning, out)?;
        }
        Expr::Binary { left, right, .. } => {
            let constant = if is_const_or_param(right) {
                right
            } else {
                left
            };
            add(eval_expr(constant, env)?);
        }
        Expr::IsNull { .. } => out.push(Value::Null),
        _ => return Err(SqlError::internal("not a comparison with constants")),
    }
    Ok(())
}

/// The key encodings of all values of a column of type `dt` that can meet the condition, in order.
/// `None` if they are not known. Invalid constants are left to the filter as well: they are only an
/// error if there is a row to compare them with.
fn encoded_values(
    condition: &Expr,
    dt: &DataType,
    planning: &Planning<'_>,
) -> SqlResult<Option<EncodedValues>> {
    let mut values = Vec::new();
    if let Err(e) = constants(condition, dt, planning, &mut values) {
        if e.is_needs_offload() {
            return Err(e);
        }
        // Unless the statement has to stop.
        planning.interrupt.check()?;
        return Ok(None);
    }
    let mut keys = BTreeSet::new();
    let mut has_null = false;
    for v in values {
        planning.interrupt.tick()?;
        let found = match v {
            Value::Null => {
                has_null = true;
                Equal::One(v)
            }
            v => equal_value(v, dt),
        };
        match found {
            Equal::Unknown => return Ok(None),
            Equal::None => {}
            Equal::One(v) => {
                let mut key = Vec::new();
                encode_sort_key(&[v], &mut key);
                keys.insert(key);
            }
        }
    }
    Ok(Some(EncodedValues {
        keys: keys.into_iter().collect(),
        has_null,
    }))
}

enum Equal {
    One(Value),
    None,
    /// Possibly several, or values with several encodings.
    Unknown,
}

/// Do equal values of a column of this type have the same key, apart from zero and NaN?
pub(crate) fn has_one_key_per_value(dt: &DataType) -> bool {
    match dt {
        DataType::Interval
        | DataType::Jsonb
        | DataType::Vector(_)
        | DataType::TsVector
        | DataType::TsQuery
        | DataType::Array(_) => false,
        // The fields of a `record` are not known.
        DataType::Composite(row) => {
            let mut fields = row.fields().iter();
            !row.is_record() && fields.all(|f| has_one_key_per_value(&f.data_type))
        }
        _ => true,
    }
}

/// Can several values of a column of type `dt` round to the float `v`? They are compared as floats, so
/// all of them are equal to it.
pub(crate) fn is_rounded(v: &Value, dt: &DataType) -> bool {
    match (v, dt) {
        (
            Value::Float64(f),
            DataType::Int2 | DataType::Int4 | DataType::Oid | DataType::Xid | DataType::Int8,
        ) => {
            let all_differ_below = (1i64 << f64::MANTISSA_DIGITS) as f64;
            f.is_nan() || f.abs() >= all_differ_below
        }
        (Value::Float64(_), DataType::Numeric) => true,
        _ => false,
    }
}

/// Which values of a column of type `dt` does [`Value::cmp_sql`] call equal to `v`?
fn equal_value(v: Value, dt: &DataType) -> Equal {
    let at_most_one = match (&v, dt) {
        (v, dt) if is_rounded(v, dt) => false,
        // `'01' = 1`
        (v, DataType::Text) => matches!(v, Value::Text(_)),
        (_, dt) => has_one_key_per_value(dt),
    };
    if !at_most_one {
        return Equal::Unknown;
    }
    match key_bound(v.clone(), dt) {
        Ok((_, false)) => Equal::None,
        // Zero and NaN have several encodings.
        Ok((Value::Float64(f), _)) if f == 0.0 || f.is_nan() => Equal::Unknown,
        Ok((key, true)) if key.cmp_sql(&v) == Some(Ordering::Equal) => Equal::One(key),
        _ => Equal::Unknown,
    }
}

/// Is there at most one key that a column of type `dt` can have where it is equal to `constant`? Not
/// known if that cannot be computed.
pub(crate) fn has_one_key(constant: &Expr, dt: &DataType, env: &RowEnv<'_>) -> bool {
    eval_expr(constant, env)
        .is_ok_and(|v| v.is_null() || !matches!(equal_value(v, dt), Equal::Unknown))
}

/// True when `filter` binds all columns of the primary key or of a unique, non-partial,
/// non-deferrable B-Tree index by equality to non-NULL values with a single key encoding each,
/// so at most one row can match.
pub(crate) fn has_single_unique_lookup(
    schema: &TableSchema,
    alias: Option<&str>,
    filter: &Expr,
    env: &RowEnv<'_>,
) -> bool {
    let found = crate::planner::Predicates::of_without_prefixes(filter, schema, alias);
    if found.eq.is_empty() {
        return false;
    }
    let is_bound = |col_idx: usize| -> bool {
        let col = &schema.columns[col_idx];
        if !has_one_key_per_value(&col.data_type) {
            return false;
        }
        found.eq.iter().any(|(name, expr)| {
            name.eq_ignore_ascii_case(&col.name)
                && eval_expr(expr, env).is_ok_and(|v| {
                    !v.is_null() && matches!(equal_value(v, &col.data_type), Equal::One(_))
                })
        })
    };
    if schema.has_pk_row_key()
        && !schema.primary_key.is_empty()
        && schema.primary_key.iter().all(|&c| is_bound(c))
    {
        return true;
    }
    schema.indexes.iter().any(|idx| {
        idx.is_unique_key()
            && !idx.deferrable
            && !idx.columns.is_empty()
            && idx.columns.iter().all(|&c| is_bound(c))
    })
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::Session;
    use crate::ast::{SetExpr, Statement};
    use crate::catalog::load_table;
    use crate::executor::scan_table_candidates;
    use crate::parser::parse_one;
    use kvist_store::{KvistStore, ReadSnapshot, SimIo, StoreConfig, SystemClock};
    use std::cell::Cell;
    use std::sync::Arc;

    /// Stops the statement at the first read, or at an estimate.
    struct Stops<'a> {
        snapshot: &'a ReadSnapshot,
        interrupt: &'a Interrupt,
        /// 0 = at none.
        at_estimate: u32,
        estimates: Cell<u32>,
        reads: Cell<u32>,
    }

    impl Stops<'_> {
        fn read(&self) {
            self.reads.set(self.reads.get() + 1);
            self.interrupt.terminate();
        }
    }

    impl KvView for Stops<'_> {
        fn kv_get(&self, key: &[u8]) -> SqlResult<Option<Vec<u8>>> {
            self.read();
            self.snapshot.kv_get(key)
        }
        fn kv_scan_prefix(&self, prefix: &[u8]) -> SqlResult<Vec<(Vec<u8>, Vec<u8>)>> {
            self.read();
            self.snapshot.kv_scan_prefix(prefix)
        }
        fn kv_range(
            &self,
            start: Option<&[u8]>,
            end: Option<&[u8]>,
        ) -> SqlResult<Vec<(Vec<u8>, Vec<u8>)>> {
            self.read();
            self.snapshot.kv_range(start, end)
        }
        fn kv_rough_size(&self, start: Option<&[u8]>, end: Option<&[u8]>) -> SqlResult<u64> {
            self.estimates.set(self.estimates.get() + 1);
            if self.estimates.get() == self.at_estimate {
                self.interrupt.terminate();
            }
            self.snapshot.kv_rough_size(start, end)
        }
    }

    #[test]
    fn long_lists_can_be_stopped() {
        let store = KvistStore::open_with_io(
            Arc::new(SimIo::new()),
            Arc::new(SimIo::new()),
            Arc::new(SystemClock),
            StoreConfig::default(),
        )
        .unwrap();
        let sql = "CREATE TABLE t (id INT PRIMARY KEY, a INT); CREATE INDEX t_a ON t (a);
            INSERT INTO t SELECT i, i FROM generate_series(1, 40000) i";
        Session::new(store.clone(), "main")
            .execute_sql(sql)
            .unwrap();
        let snapshot = &store.read_branch("main").unwrap();
        let table = load_table(snapshot, "t").unwrap().unwrap();
        let list = (1..=1500).map(|i| i.to_string()).collect::<Vec<_>>();
        for (col, at_estimate, max_lookup_cost) in [
            ("id", 1, u64::MAX),
            ("a", 100, u64::MAX),
            ("id", 0, u64::MAX),
            ("a", 0, u64::MAX),
            ("id", 0, 600),
            ("a", 0, 600),
        ] {
            let sql = format!("SELECT * FROM t WHERE {col} IN ({})", list.join(","));
            let Statement::Query(query) = parse_one(&sql).unwrap() else {
                panic!("not a query")
            };
            let SetExpr::Select(select) = &query.body else {
                panic!("not a SELECT")
            };
            let filter = select.where_clause.as_ref().unwrap();
            let interrupt = Interrupt::default();
            let view = Stops {
                snapshot,
                interrupt: &interrupt,
                at_estimate,
                estimates: Cell::new(0),
                reads: Cell::new(0),
            };
            if max_lookup_cost < u64::MAX {
                // Too expensive already without a look at each key.
                let planning = Planning {
                    view: &view,
                    env: &RowEnv::empty(&[], "main"),
                    interrupt: &interrupt,
                    max_lookup_cost,
                    known_rows: &[],
                    stats: None,
                };
                let other = ScanPlan::SeqScan {
                    table: "t".into(),
                    limit_pushdown: None,
                };
                let plan = find_key_lookup(&planning, &table, None, filter, &other).unwrap();
                assert!(plan.is_none() && view.estimates.get() < 5, "{col}");
                continue;
            }
            let res = scan_table_candidates(
                &view,
                &table,
                None,
                Some(filter),
                &[],
                None,
                &[],
                "main",
                &interrupt,
                &mut false,
            );
            assert_eq!(res.map_err(|e| e.sqlstate()).err(), Some("57P01"), "{col}");
            // The clock is looked at every 1,024 steps.
            let (estimates, reads) = (view.estimates.get(), view.reads.get());
            if at_estimate > 0 {
                assert!(estimates <= at_estimate + 1024 && reads == 0, "{col}");
            }
            assert!(reads <= 1024, "{col}: {reads}");
        }
    }
}
