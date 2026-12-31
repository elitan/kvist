//! Reading rows in key order until a `LIMIT` is reached.
//!
//! The planner side ([`plan_ordered_scan`]) finds an index, or the primary key, that has the rows
//! in the order the query wants. The executor side ([`run`]) walks it forward or backward, filters
//! on the way, and stops at the limit.
//!
//! Rows that tie in `ORDER BY` come out in the order of their row keys, as they do after a full
//! scan and a stable sort. A page thus never depends on which plan another page used.

use std::collections::VecDeque;

use super::select::for_each_child;
use super::*;
use crate::key_lookup::{SCANNED_ROWS_PER_LOOKUP, estimate_cost};
use crate::old_keys;
use crate::partial_index::has_entries_for_all;
use crate::planner::{
    KeySlot, KeyValue, Predicates, PrefixBound, build_range_bounds, build_slot_range_bounds,
    eval_prefix_pred, find_slot_key_value, known_slot_columns, matches_key_slot,
};
use crate::read_ahead::ReadAhead;
use crate::types::sort_key_value_len;

/// Entries read at once.
const MAX_PAGE: usize = 1_000;
/// If another index finds fewer entries than this, reading all of them is fine.
const MIN_FOUND: usize = 1_000;
/// Filtered-out rows to accept per wanted row, and in any case, before falling back.
const WASTE_PER_ROW: usize = 8;
const MIN_WASTE: usize = 2_000;
/// Cap rejected rows when `WHERE` runs `EXISTS` per outer row, so 0-match scans fall back early to
/// `hashed_exists` instead of probing the whole table. Starts at `EXISTS_INITIAL_WASTE` while no
/// row has matched and grows by `EXISTS_WASTE_PER_ROW` per matching row found.
const EXISTS_INITIAL_WASTE: usize = 64;
const EXISTS_WASTE_PER_ROW: usize = 32;
const EXISTS_MIN_WASTE: usize = 256;
const EXISTS_MAX_WASTE: usize = 2_048;

type Range = (Vec<u8>, Option<Vec<u8>>);
type Rows = Vec<(Vec<u8>, Vec<Value>)>;

/// A walk over an index or the primary key that ends at a limit.
#[derive(Debug, Clone)]
pub(crate) struct OrderedScan {
    table: String,
    /// `None` = the rows themselves.
    index: Option<(String, u32)>,
    /// The key slots that make up a key: those of the index, then the primary key.
    key: Vec<KeySlot>,
    index_width: usize,
    /// Values of the first key columns.
    eq: Vec<KeyValue>,
    /// Bounds of the key column after those.
    low: BoundExpr,
    high: BoundExpr,
    /// Conditions like `a < 5 OR a = 5 AND b < 7`, which bound that column and those after it. A
    /// comparison of rows, `(a, b) < (5, 7)`, is one.
    ors: Vec<Expr>,
    /// What the table is called in `ors`.
    alias: Option<String>,
    limit: usize,
    /// Is there an `ORDER BY`?
    pub(super) sorted: bool,
    /// `ORDER BY` follows the key up to this column.
    sorted_to: usize,
    /// Among rows that tie up to `sorted_to`, row keys do not decide. All have to be read.
    whole_groups: bool,
    /// No rows tie up to `sorted_to`.
    unique: bool,
    desc: bool,
    /// NULLs go to the end where the key does not have them.
    split_nulls: bool,
    /// Reads nothing that the scan it replaces would not read.
    within_base: bool,
    is_partial: bool,
    /// How many rows it may read for nothing, if that is not up to [`max_waste`].
    waste: Option<usize>,
    /// Never read more rows for nothing than this.
    waste_cap: usize,
    /// `WHERE` contains an `EXISTS` / `NOT EXISTS` subquery.
    has_exists: bool,
    /// How another index finds the rows, which is better if they are few. It also depends on fewer
    /// rows that others may change.
    pub(super) other: Option<Other>,
}

#[derive(Debug, Clone)]
pub(super) enum Other {
    /// All rows of this scan.
    Scan(Box<OrderedScan>),
    /// Lookups that cost as much as reading this many rows.
    Lookups(u64),
}

impl OrderedScan {
    fn is_unbounded(&self) -> bool {
        self.eq.is_empty() && !self.has_range()
    }

    /// Does this start at the first of the keys that would be looked up instead? Then it often ends
    /// after few rows.
    pub(super) fn starts_at_lookup(&self) -> bool {
        matches!(self.other, Some(Other::Lookups(_))) && !self.ors.is_empty()
    }

    /// Does an `OR` tell where to start in the index that is used anyway, and are the rows in order
    /// from there on?
    pub(super) fn starts_after_a_row(&self) -> bool {
        self.within_base && self.sorted && !self.whole_groups && !self.ors.is_empty()
    }

    fn has_range(&self) -> bool {
        let bounds = (&self.low, &self.high);
        !matches!(bounds, (BoundExpr::Unbounded, BoundExpr::Unbounded)) || !self.ors.is_empty()
    }

    /// Any of the rows that come first will do. Gives up after `max_waste` rows that do not match.
    pub(super) fn for_any_first_row(self, max_waste: usize) -> Self {
        Self {
            limit: 1,
            // No need to know the others that tie with it.
            whole_groups: false,
            unique: true,
            // A row that the condition fails for is left to the other plan.
            within_base: false,
            waste: Some(max_waste),
            other: None,
            ..self
        }
    }

    /// Do all rows that it reads meet `filter`? If unsure, no.
    pub(super) fn covers(
        &self,
        filter: &Expr,
        schema: &TableSchema,
        alias: Option<&str>,
        env: &RowEnv<'_>,
    ) -> SqlResult<bool> {
        let (fixed, rest) = self.key.split_at(self.eq.len());
        let is_in = |name: &str, slots: &[KeySlot]| {
            (schema.col_index(name)).is_some_and(|column| slots.contains(&KeySlot::Column(column)))
        };
        let mut conjuncts = Vec::new();
        split_and_conjuncts(filter, &mut conjuncts);
        for e in conjuncts {
            let Predicates {
                eq,
                range,
                prefix,
                null,
                not_null,
                ..
            } = Predicates::of(e, schema, alias, env)?;
            let next = rest.get(..1).unwrap_or_default();
            let mut known = (eq.iter().map(|(name, _)| name)).chain(&null).peekable();
            let mut bounded = (range.iter().map(|(name, ..)| name))
                .chain(&not_null)
                .peekable();
            if known.peek().is_some() || bounded.peek().is_some() || !prefix.is_empty() {
                let prefix_ok = prefix.iter().all(|(name, pb)| {
                    is_in(name, next)
                        && matches!(
                            pb,
                            PrefixBound::Prefix { covered: true, .. } | PrefixBound::Empty
                        )
                });
                let ok = known.all(|name| is_in(name, fixed))
                    && bounded.all(|name| is_in(name, next))
                    && prefix_ok;
                if !ok {
                    return Ok(false);
                }
                continue;
            }
            if fixed
                .iter()
                .any(|&s| find_slot_key_value(e, s, schema, alias).is_some())
            {
                continue;
            }
            if let Some((target, pb)) = eval_prefix_pred(e, env)? {
                let covered = matches!(
                    pb,
                    PrefixBound::Prefix { covered: true, .. } | PrefixBound::Empty
                );
                if covered
                    && next
                        .iter()
                        .any(|&s| matches_key_slot(target, s, schema, alias, true))
                {
                    continue;
                }
                return Ok(false);
            }
            let mut range_ok = false;
            for &s in next {
                if build_slot_range_bounds(e, s, schema, alias, env, true)?.is_some() {
                    range_ok = true;
                    break;
                }
            }
            if !range_ok {
                return Ok(false);
            }
        }
        Ok(true)
    }

    /// Does this read the rows that the limit asks for, and no others? Then no plan is better, except
    /// to look up a single row by its whole key, or to read rows by a primary key instead of an index.
    pub(crate) fn ends_at_limit(
        &self,
        filter: &Expr,
        schema: &TableSchema,
        alias: Option<&str>,
        env: &RowEnv<'_>,
    ) -> SqlResult<bool> {
        let mut used = self.key[..self.used_columns()].iter();
        let is_key = |s: &KeySlot| {
            schema
                .primary_key
                .first()
                .is_some_and(|&c| *s == KeySlot::Column(c))
        };
        let reads_rows = self.index.is_none() || !used.clone().any(is_key);
        Ok(self.within_base
            && self.has_range()
            && reads_rows
            && (!self.sorted || self.is_in_order())
            // With odd keys, `run` leaves the rows to the other plan.
            && used.all(|&s| {
                s.data_type(schema)
                    .is_some_and(|dt| tag_with_odd_keys(dt).is_none())
            })
            && self.covers(filter, schema, alias, env)?)
    }

    /// Does this read the index that `plan` reads a range of?
    pub(crate) fn uses_index_of(&self, plan: &ScanPlan) -> bool {
        let id = self.index.as_ref().map(|(_, id)| *id);
        matches!(plan, ScanPlan::IndexRangeScan { index, .. }
            if index.as_ref().map(|(_, id, _)| *id) == id)
    }

    pub(crate) fn is_within_base(&self) -> bool {
        self.within_base
    }

    /// Does this find the rows in the order that `ORDER BY` wants?
    pub(crate) fn is_in_order(&self) -> bool {
        self.sorted && !self.whole_groups
    }

    pub(crate) fn describe(&self) -> String {
        let (table, limit) = (&self.table, self.limit);
        if self.index.is_none() && self.is_unbounded() && !self.sorted {
            return format!("SeqScan on {table} (streaming LIMIT pushdown={limit})");
        }
        let scan = if self.eq.is_empty() {
            "IndexRangeScan"
        } else {
            "IndexScan"
        };
        let index = self.index.as_ref().map_or("PRIMARY KEY", |(name, _)| name);
        let desc = if self.desc { ", backward" } else { "" };
        format!("{scan} on {table} using {index} (LIMIT pushdown={limit}{desc})")
    }

    /// Another way to read all rows is there and fast, so do not go on for long without finding one.
    /// It then also decides what fails.
    pub(super) fn may_give_up(&mut self, max_waste: usize) {
        self.within_base = false;
        self.waste_cap = max_waste;
    }

    /// Keep complete peer groups (unless unique) and cap wasted rows for bounded window prefixes.
    pub(super) fn for_window_prefix(&mut self, max_waste: usize) {
        if !self.unique {
            self.whole_groups = true;
        }
        if self.within_base {
            self.waste = Some(max_waste);
        } else {
            self.waste_cap = self.waste_cap.min(max_waste);
        }
    }

    /// Roughly how many rows match what the keys tell, or `far` if there are more.
    pub(super) fn rows_without_limit(
        &self,
        view: &dyn KvView,
        schema: &TableSchema,
        env: &RowEnv<'_>,
        far: usize,
    ) -> SqlResult<usize> {
        let scan = match &self.other {
            Some(Other::Lookups(cost)) => return Ok((*cost as usize).min(far)),
            Some(Other::Scan(other)) => other,
            None => self,
        };
        let mut rows = 0;
        for (lo, hi) in scan.ranges(schema, env)?.unwrap_or_default() {
            rows += rough_size(view, Some(&lo), hi.as_deref(), far)? as usize;
        }
        Ok(rows.min(far))
    }

    /// Will [`run`] try this?
    pub(super) fn may_pay_off(
        &self,
        view: &dyn KvView,
        schema: &TableSchema,
        env: &RowEnv<'_>,
    ) -> SqlResult<bool> {
        Ok(self.ranges(schema, env)?.is_some() && max_waste(self, view, schema, env)?.is_some())
    }

    /// To be called before key column `i` is added to `key`: row keys have a prefix of their own.
    fn start_column(&self, schema: &TableSchema, i: usize, key: &mut Vec<u8>) {
        if self.index.is_some() && i == self.index_width {
            key.extend(row_prefix(schema.id));
        }
    }

    /// How many columns of the key have a value or a range, or are the first one to sort by.
    fn used_columns(&self) -> usize {
        let is_ordered = self.sorted_to > self.eq.len();
        self.eq.len() + usize::from(self.has_range() || is_ordered)
    }

    /// See [`known_slot_columns`].
    fn known_columns(&self, schema: &TableSchema) -> usize {
        match (&self.low, &self.high) {
            (BoundExpr::Unbounded, BoundExpr::Unbounded) => self.used_columns(),
            bounds => known_slot_columns(bounds, schema, &self.key, self.eq.len()),
        }
    }

    /// See [`has_odd_keys`]. `key` is where to look for those of the `columns`.
    fn has_odd_keys(
        &self,
        view: &dyn KvView,
        schema: &TableSchema,
        key: &[u8],
        mut columns: std::ops::Range<usize>,
    ) -> SqlResult<bool> {
        columns.try_fold(false, |found, i| {
            let Some(dt) = self.key[i].data_type(schema) else {
                return Ok(true);
            };
            Ok(found || has_odd_keys(view, &key[..self.column_start(key, i)?], dt)?)
        })
    }

    /// Where column `i` starts in `key`.
    fn column_start(&self, key: &[u8], i: usize) -> SqlResult<usize> {
        const ROW_PREFIX: usize = 5;
        const INDEX_PREFIX: usize = 9;
        let mut at = if self.index.is_some() {
            INDEX_PREFIX
        } else {
            ROW_PREFIX
        };
        for c in 0..=i {
            if self.index.is_some() && c == self.index_width {
                at += ROW_PREFIX;
            }
            if c < i {
                at += (key.get(at..).and_then(sort_key_value_len))
                    .ok_or_else(|| SqlError::internal("corrupt index entry"))?;
            }
        }
        Ok(at)
    }

    /// The key ranges to read, in this order. `None` if a condition cannot be turned into keys.
    fn ranges(&self, schema: &TableSchema, env: &RowEnv<'_>) -> SqlResult<Option<Vec<Range>>> {
        let mut prefix = match &self.index {
            Some((_, id)) => index_prefix(schema.id, *id),
            None => row_prefix(schema.id),
        };
        let slot_dt = |i: usize| self.key.get(i).and_then(|s| s.data_type(schema));
        for (i, e) in self.eq.iter().enumerate() {
            self.start_column(schema, i, &mut prefix);
            let value = match e {
                KeyValue::Null => Value::Null,
                KeyValue::Equal(e) => {
                    let Some(dt) = slot_dt(i) else {
                        return Ok(None);
                    };
                    match operand(e, dt, env) {
                        Some((Value::Null, _) | (_, false)) => return Ok(Some(Vec::new())),
                        Some((value, true)) => value,
                        None => return Ok(None),
                    }
                }
            };
            encode_sort_key(&[value], &mut prefix);
        }
        self.start_column(schema, self.eq.len(), &mut prefix);
        // NULLs come last in a key.
        let nulls = [&prefix[..], &[0xFF]].concat();
        let end = next_prefix(&prefix);

        let (low, high) = (self.low.parts(), self.high.parts());
        if self.has_range() {
            if self.low.has_empty() || self.high.has_empty() {
                return Ok(Some(Vec::new()));
            }
            let Some(range_dt) = slot_dt(self.eq.len()) else {
                return Ok(None);
            };
            let (mut lo, mut hi) = (prefix.clone(), nulls);
            let low = low.into_iter().map(|bound| (bound, true));
            for ((e, inclusive), is_low) in low.chain(high.into_iter().map(|bound| (bound, false)))
            {
                let Some((v, exact)) = operand(e, range_dt, env) else {
                    return Ok(None);
                };
                if v.is_null() {
                    return Ok(Some(Vec::new()));
                }
                let mut k = prefix.clone();
                encode_sort_key(&[v], &mut k);
                // A value that had to be rounded is no exact bound. The filter does the rest.
                if is_low != (inclusive || !exact) {
                    let Some(next) = next_prefix(&k) else {
                        return Ok(None);
                    };
                    k = next;
                }
                if is_low {
                    lo = lo.max(k);
                } else {
                    hi = hi.min(k);
                }
            }
            for text_prefix in self.high.prefix_ends() {
                let mut k = prefix.clone();
                crate::types::encode_text_sort_prefix(text_prefix, &mut k);
                let Some(next) = next_prefix(&k) else {
                    return Ok(None);
                };
                k = next;
                hi = hi.min(k);
            }
            for e in &self.ors {
                let Some((from, to)) = self.range_of(e, schema, env, &prefix, self.eq.len())?
                else {
                    return Ok(Some(Vec::new()));
                };
                (lo, hi) = (lo.max(from), hi.min(to));
            }
            return Ok(Some(match lo < hi {
                true => vec![(lo, Some(hi))],
                false => Vec::new(),
            }));
        }
        if !self.split_nulls {
            return Ok(Some(vec![(prefix, end)]));
        }
        let values = (prefix, Some(nulls.clone()));
        let nulls = (nulls, end);
        Ok(Some(if self.desc {
            vec![values, nulls]
        } else {
            vec![nulls, values]
        }))
    }

    /// A range that has the keys of all rows that meet `condition`. `prefix` is what the keys start
    /// with up to column `i`. `None` if no row can meet it.
    fn range_of(
        &self,
        condition: &Expr,
        schema: &TableSchema,
        env: &RowEnv<'_>,
        prefix: &[u8],
        mut i: usize,
    ) -> SqlResult<Option<(Vec<u8>, Vec<u8>)>> {
        if is_or(condition) {
            let mut merged: Option<(Vec<u8>, Vec<u8>)> = None;
            for e in alternatives(condition) {
                if let Some((c, d)) = self.range_of(e, schema, env, prefix, i)? {
                    merged = Some(match merged {
                        Some((a, b)) => (a.min(c), b.max(d)),
                        None => (c, d),
                    });
                }
            }
            return Ok(merged);
        }
        let alias = self.alias.as_deref();
        let Predicates {
            eq,
            range,
            prefix: prefix_preds,
            ..
        } = Predicates::of(condition, schema, alias, env)?;
        let mut prefix = prefix.to_vec();
        let Some(mut hi) = next_prefix(&prefix) else {
            return Ok(None);
        };
        let mut lo = prefix.clone();
        // What cannot be turned into keys, like an invalid value, does not bound anything here.
        while let Some(&slot) = self.key.get(i) {
            let Some(c) = slot.as_column() else {
                break;
            };
            let column = &schema.columns[c];
            let is_this = |name: &str| name.eq_ignore_ascii_case(&column.name);
            let equal = (eq.iter().filter(|(name, _)| is_this(name)))
                .find_map(|(_, e)| operand(e, &column.data_type, env));
            let Some((value, is_exact)) = equal else {
                break;
            };
            if value.is_null() || !is_exact {
                return Ok(None);
            }
            encode_sort_key(&[value], &mut prefix);
            i += 1;
            self.start_column(schema, i, &mut prefix);
            let Some(next) = next_prefix(&prefix) else {
                return Ok(None);
            };
            (lo, hi) = (prefix.clone(), next);
            // [`run`] only looks for keys of older versions in the first column.
            let is_certain = |&slot: &KeySlot| {
                slot.as_column().is_some_and(|c| {
                    let data_type = &schema.columns[c].data_type;
                    is_sortable(data_type) && tag_with_odd_keys(data_type).is_none()
                })
            };
            if !self.key.get(i).is_some_and(is_certain) {
                return Ok(Some((lo, hi)));
            }
        }
        let Some(c) = self.key.get(i).and_then(|s| s.as_column()) else {
            return Ok(Some((lo, hi)));
        };
        let column = &schema.columns[c];
        for (_, op, e) in (range.iter()).filter(|(n, ..)| n.eq_ignore_ascii_case(&column.name)) {
            let Some((value, is_exact)) = operand(e, &column.data_type, env) else {
                continue;
            };
            if value.is_null() {
                return Ok(None);
            }
            let mut key = prefix.clone();
            encode_sort_key(&[value], &mut key);
            let Some(after) = next_prefix(&key) else {
                return Ok(None);
            };
            match op {
                BinaryOp::Gt if is_exact => lo = lo.max(after),
                BinaryOp::Gt | BinaryOp::Gte => lo = lo.max(key),
                BinaryOp::Lt if is_exact => hi = hi.min(key),
                _ => hi = hi.min(after),
            }
        }
        for (_, pb) in (prefix_preds.iter()).filter(|(n, _)| n.eq_ignore_ascii_case(&column.name)) {
            match pb {
                PrefixBound::Empty => return Ok(None),
                PrefixBound::Prefix { text, exact, .. } => {
                    let mut low_key = prefix.clone();
                    encode_sort_key(&[Value::Text(text.clone())], &mut low_key);
                    lo = lo.max(low_key.clone());
                    let Some(high_key) = (if *exact {
                        next_prefix(&low_key)
                    } else {
                        let mut pk = prefix.clone();
                        crate::types::encode_text_sort_prefix(text, &mut pk);
                        next_prefix(&pk)
                    }) else {
                        return Ok(None);
                    };
                    hi = hi.min(high_key);
                }
            }
        }
        let mut conjuncts = Vec::new();
        split_and_conjuncts(condition, &mut conjuncts);
        for or in conjuncts.into_iter().filter(|e| is_or(e)) {
            let Some((from, to)) = self.range_of(or, schema, env, &prefix, i)? else {
                return Ok(None);
            };
            (lo, hi) = (lo.max(from), hi.min(to));
        }
        Ok((lo < hi).then_some((lo, hi)))
    }
}

pub(crate) fn is_or(e: &Expr) -> bool {
    matches!(
        e,
        Expr::Binary {
            op: BinaryOp::Or,
            ..
        }
    )
}

/// What `OR` joins in `e`. There can be hundreds, so this is a loop.
pub(crate) fn alternatives(e: &Expr) -> Vec<&Expr> {
    let (mut open, mut found) = (vec![e], Vec::new());
    while let Some(e) = open.pop() {
        match e {
            Expr::Binary {
                left,
                op: BinaryOp::Or,
                right,
            } => open.extend([&**left, &**right]),
            _ => found.push(e),
        }
    }
    found
}

/// Does `condition` compare the column `name` with a constant, whichever side of an `OR` is true?
fn compares(
    condition: &Expr,
    name: &str,
    schema: &TableSchema,
    alias: Option<&str>,
    env: &RowEnv<'_>,
) -> SqlResult<bool> {
    match condition {
        Expr::Binary {
            op: BinaryOp::Or, ..
        } => {
            for e in alternatives(condition) {
                if !compares(e, name, schema, alias, env)? {
                    return Ok(false);
                }
            }
            Ok(true)
        }
        Expr::Binary {
            left,
            op: BinaryOp::And,
            right,
        } => {
            Ok(compares(left, name, schema, alias, env)?
                || compares(right, name, schema, alias, env)?)
        }
        _ => {
            let Predicates {
                eq, range, prefix, ..
            } = Predicates::of(condition, schema, alias, env)?;
            let columns = eq
                .iter()
                .map(|(n, _)| n)
                .chain(range.iter().map(|r| &r.0))
                .chain(prefix.iter().map(|(n, _)| n));
            Ok(columns.into_iter().any(|n| n.eq_ignore_ascii_case(name)))
        }
    }
}

/// `e` as a value of a key column, and whether that is exact. `None` if comparing with it could
/// give another result than comparing keys, or fails.
pub(super) fn operand(e: &Expr, dt: &DataType, env: &RowEnv<'_>) -> Option<(Value, bool)> {
    use DataType as T;
    let v = eval_expr(e, env).ok()?;
    let comparable = match (&v, dt) {
        (Value::Null, _) => true,
        // Values that are equal can have several keys, like the JSON numbers `1` and `1.0`.
        (Value::Text(_), dt) => is_sortable(dt) && *dt != T::Bytea,
        (
            Value::Int64(_) | Value::Numeric(_),
            T::Int2 | T::Int4 | T::Oid | T::Int8 | T::Numeric | T::Float8,
        ) => true,
        (Value::Float64(_), T::Float4 | T::Float8) => true,
        (
            Value::Date(_) | Value::Timestamp(_) | Value::LocalTimestamp(_),
            T::Date | T::Timestamp | T::Timestamptz,
        ) => true,
        (Value::Bool(_), T::Bool)
        | (Value::Bytea(_), T::Bytea)
        | (Value::Uuid(_), T::Uuid)
        | (Value::Inet(_), T::Inet | T::Cidr)
        | (Value::Interval(_), T::Interval)
        | (Value::Time(_) | Value::Timetz(_), T::Time | T::Timetz) => true,
        _ => false,
    };
    if !comparable {
        return None;
    }
    key_bound(v, dt).ok()
}

/// Is the order of keys the order of values? The keys of JSON, arrays and PostGIS types are texts.
/// Composite types can have those as fields, or old keys that [`has_odd_keys`] does not find.
pub(super) fn is_sortable(dt: &DataType) -> bool {
    use DataType as T;
    !matches!(
        dt,
        T::Jsonb
            | T::Vector(_)
            | T::Array(_)
            | T::TsVector
            | T::TsQuery
            | T::Spatial(_)
            | T::Composite(_)
    )
}

/// Like [`is_sortable`], excluding enum columns (stored as `text`, ordered by declaration rank).
pub(super) fn is_sortable_column(col: &ColumnDef) -> bool {
    !(col.data_type == DataType::Text && col.type_display.is_some()) && is_sortable(&col.data_type)
}

pub(super) fn is_float(dt: &DataType) -> bool {
    matches!(dt, DataType::Float4 | DataType::Float8)
}

/// Can `eval_expr` evaluate `expr` for one row of this table alone? When `allow_exists` is true,
/// `EXISTS` / `NOT EXISTS` subqueries are also accepted (evaluated via `Session::all_true` with
/// capped waste).
fn only_uses_row(
    expr: &Expr,
    schema: &TableSchema,
    alias: Option<&str>,
    allow_exists: bool,
) -> bool {
    match expr {
        Expr::Identifier(_) | Expr::CompoundIdent(_) => {
            extract_col_for_scan(expr, schema, alias).is_some()
        }
        Expr::Wildcard | Expr::Default => false,
        Expr::Exists { .. } => allow_exists,
        Expr::Subquery(_) | Expr::InSubquery { .. } => false,
        Expr::Function { name, .. } if is_session_function(name) => false,
        _ => {
            let mut ok = true;
            for_each_child(expr, &mut |e| {
                ok = ok && only_uses_row(e, schema, alias, allow_exists);
            });
            ok
        }
    }
}

pub(super) fn expr_has_exists(expr: &Expr) -> bool {
    match expr {
        Expr::Exists { .. } => true,
        Expr::Subquery(_) | Expr::InSubquery { .. } => false,
        _ => {
            let mut found = false;
            for_each_child(expr, &mut |e| {
                if !found {
                    found = expr_has_exists(e);
                }
            });
            found
        }
    }
}

/// Find a walk that ends at `limit` instead of the scan `base`, which reads all matching rows. Without
/// `planning`, it does not use partial indexes.
pub(crate) fn plan_ordered_scan(
    planning: Option<&Planning<'_>>,
    schema: &TableSchema,
    alias: Option<&str>,
    where_clause: Option<&Expr>,
    order_by: &[OrderByExpr],
    limit: Option<usize>,
    base: &ScanPlan,
) -> SqlResult<Option<OrderedScan>> {
    plan_ordered_scan_inner(
        planning,
        schema,
        alias,
        where_clause,
        order_by,
        limit,
        base,
        false,
    )
}

/// Like [`plan_ordered_scan`], also allowing read-only `EXISTS` / `NOT EXISTS` in `WHERE`.
#[allow(clippy::too_many_arguments)]
pub(super) fn plan_ordered_scan_with_exists(
    planning: Option<&Planning<'_>>,
    schema: &TableSchema,
    alias: Option<&str>,
    where_clause: Option<&Expr>,
    order_by: &[OrderByExpr],
    limit: Option<usize>,
    base: &ScanPlan,
) -> SqlResult<Option<OrderedScan>> {
    plan_ordered_scan_inner(
        planning,
        schema,
        alias,
        where_clause,
        order_by,
        limit,
        base,
        true,
    )
}

#[allow(clippy::too_many_arguments)]
fn plan_ordered_scan_inner(
    planning: Option<&Planning<'_>>,
    schema: &TableSchema,
    alias: Option<&str>,
    where_clause: Option<&Expr>,
    order_by: &[OrderByExpr],
    limit: Option<usize>,
    base: &ScanPlan,
    allow_exists: bool,
) -> SqlResult<Option<OrderedScan>> {
    let Some(limit) = limit else {
        return Ok(None);
    };
    if where_clause.is_none() && order_by.is_empty()
        || where_clause.is_some_and(|w| !only_uses_row(w, schema, alias, allow_exists))
    {
        return Ok(None);
    }
    let empty_env = RowEnv::empty(&[], "");
    let env = planning.map_or(&empty_env, |p| p.env);
    let has_exists = allow_exists && where_clause.is_some_and(expr_has_exists);
    let mut found = Predicates::default();
    if let Some(w) = where_clause {
        found.add(w, schema, alias, env)?;
    }
    let mut ors = Vec::new();
    if let Some(w) = where_clause.filter(|_| !order_by.is_empty()) {
        split_and_conjuncts(w, &mut ors);
        ors.retain(|e| is_or(e));
    }

    // The part of an index, or of the table, that the WHERE clause selects.
    let access = |index: Option<&IndexSchema>| -> SqlResult<Option<OrderedScan>> {
        let mut key = match index {
            Some(i) => {
                let Some(slots) = KeySlot::of_index(Some(i), schema) else {
                    return Ok(None);
                };
                slots
            }
            None => Vec::new(),
        };
        let index_width = key.len();
        if schema.has_pk_row_key() {
            key.extend(schema.primary_key.iter().copied().map(KeySlot::Column));
        }
        // Older versions wrote other keys for `-0.0` than for `0.0`, see `has_odd_keys`.
        let values: Vec<KeyValue> = (key.iter())
            .map_while(|&slot| {
                let dt = slot.data_type(schema)?;
                let is_known = |value: &KeyValue| matches!(value, KeyValue::Null) || !is_float(dt);
                let kv = match slot {
                    KeySlot::Column(c) => found.key_value(&schema.columns[c].name),
                    KeySlot::Expr { .. } => {
                        where_clause.and_then(|w| find_slot_key_value(w, slot, schema, alias))
                    }
                };
                kv.filter(is_known)
            })
            .collect();
        let (low, high) = match key.get(values.len()) {
            Some(&KeySlot::Column(c)) => build_range_bounds(
                &schema.columns[c].name,
                &found.range,
                &found.prefix,
                &found.not_null,
            )
            .unwrap_or((BoundExpr::Unbounded, BoundExpr::Unbounded)),
            Some(&slot @ KeySlot::Expr { .. }) => match where_clause {
                Some(w) => build_slot_range_bounds(w, slot, schema, alias, env, true)?
                    .unwrap_or((BoundExpr::Unbounded, BoundExpr::Unbounded)),
                None => (BoundExpr::Unbounded, BoundExpr::Unbounded),
            },
            None => (BoundExpr::Unbounded, BoundExpr::Unbounded),
        };
        Ok(Some(OrderedScan {
            table: schema.name.clone(),
            index: index.map(|i| (i.name.clone(), i.id)),
            key,
            index_width,
            eq: values,
            low,
            high,
            ors: Vec::new(),
            alias: alias.map(str::to_string),
            limit,
            sorted: false,
            sorted_to: 0,
            whole_groups: false,
            unique: false,
            desc: false,
            split_nulls: false,
            within_base: true,
            is_partial: index.is_some_and(|i| i.where_clause.is_some()),
            waste: None,
            waste_cap: usize::MAX,
            has_exists,
            other: None,
        }))
    };
    let by_id = |id: u32| schema.indexes.iter().find(|i| i.id == id);
    let mut own_index = None;
    let mut has_bounds = true;
    // The scan to replace, and the key slots it looks rows up by.
    let (base, base_cols) = match base {
        ScanPlan::SeqScan { .. } => {
            let Some(scan) = access(None)? else {
                return Ok(None);
            };
            (Ok(scan), Vec::new())
        }
        ScanPlan::IndexScan { index_id, .. } => {
            let Some(index) = by_id(*index_id) else {
                return Ok(None);
            };
            own_index = Some(index);
            let Some(scan) = access(Some(index))? else {
                return Ok(None);
            };
            if scan.eq.is_empty() {
                return Ok(None);
            }
            let slot = scan.key[0];
            (Ok(scan), vec![slot])
        }
        ScanPlan::KeyLookup(lookup) => {
            let index = lookup.index.as_ref().and_then(|(_, id)| by_id(*id));
            own_index = index;
            let Some(scan) = access(index)? else {
                return Ok(None);
            };
            let cols = scan.key[..lookup.columns.len()].to_vec();
            // Not if it looks for several values of a column.
            let is_scan = scan.eq.len() >= cols.len();
            (is_scan.then_some(scan).ok_or(lookup.cost), cols)
        }
        ScanPlan::IndexRangeScan { index, eq, .. } => {
            let index = index.as_ref().and_then(|(_, id, _)| by_id(*id));
            own_index = index;
            let Some(scan) = access(index)? else {
                return Ok(None);
            };
            has_bounds = !scan.is_unbounded();
            if scan.eq.len() < eq.len() {
                return Ok(None);
            }
            let cols = scan.key[..=eq.len()].to_vec();
            (Ok(scan), cols)
        }
        // It looks for values of several columns, and a walk has no use for any of them.
        ScanPlan::AnyOf(any) => (Err(any.cost), Vec::new()),
        ScanPlan::GinJsonbScan { est, .. } | ScanPlan::GinTextScan { est, .. } => {
            let Some(est) = *est else {
                return Ok(None);
            };
            if !gin_ordered_worth_trying(est, limit) {
                return Ok(None);
            }
            (Err(est.cost), Vec::new())
        }
        _ => return Ok(None),
    };
    if order_by.is_empty() {
        return Ok(base.ok());
    }
    let is_scan = base.is_ok() && base_cols.is_empty();

    let indexes = schema.indexes.iter().filter(|i| match planning {
        Some(planning) => has_entries_for_all(i, schema, alias, where_clause, planning.env),
        None => i.method == IndexMethod::BTree && i.where_clause.is_none(),
    });
    // All rows of a partial index are among those that `base` reads. This tells if finding them one
    // by one is better than reading the table.
    let is_small = |scan: &OrderedScan| -> SqlResult<bool> {
        let Some(planning) = planning else {
            return Ok(false);
        };
        let size = |scan: &OrderedScan| -> SqlResult<Option<u64>> {
            let Some(ranges) = scan.ranges(schema, planning.env)? else {
                return Ok(None);
            };
            let mut sum = 0u64;
            for (lo, hi) in ranges {
                let far = FEW_PENDING_WRITES;
                match rough_size(planning.view, Some(&lo), hi.as_deref(), far) {
                    Ok(n) => sum += n,
                    Err(e) if e.is_needs_offload() => return Err(e),
                    Err(_) => return Ok(None),
                }
            }
            Ok(Some(sum))
        };
        let Some(entries) = size(scan)? else {
            return Ok(false);
        };
        let Some(table_scan) = access(None)? else {
            return Ok(false);
        };
        let Some(rows) = size(&table_scan)? else {
            return Ok(false);
        };
        Ok(entries * SCANNED_ROWS_PER_LOOKUP <= rows)
    };
    let own_partial = own_index.filter(|i| i.where_clause.is_some());
    let mut best: Option<OrderedScan> = None;
    for index in std::iter::once(None).chain(indexes.map(Some)) {
        let Some(mut scan) = access(index)? else {
            continue;
        };
        if !follow_order(&mut scan, schema, alias, order_by) {
            continue;
        }
        if let Some(next) = scan.key.get(scan.eq.len()).and_then(|s| s.as_column()) {
            let name = &schema.columns[next].name;
            let mut bounding = Vec::new();
            for &e in &ors {
                if compares(e, name, schema, alias, env)? {
                    bounding.push(e.clone());
                }
            }
            scan.ors = bounding;
        }
        let read_by = match base {
            Ok(_) => scan.key.len().min(scan.eq.len() + 1),
            // Only some of the values of the last one are looked up.
            Err(_) => scan.eq.len(),
        };
        let is_own = own_partial.is_none_or(|own| index.is_some_and(|i| i.id == own.id));
        scan.within_base = match &base_cols[..] {
            [] => is_scan && (index.is_none() || scan.is_partial && is_small(&scan)?),
            cols => {
                let has_columns = || cols.iter().all(|c| scan.key[..read_by].contains(c));
                is_own && (!has_bounds || has_columns())
            }
        };
        // Stay with the rows that another index has found, if any.
        let score = |s: &OrderedScan| {
            let selective = !base_cols.is_empty() && s.within_base;
            (
                selective,
                s.eq.len(),
                !s.whole_groups,
                s.sorted_to,
                s.within_base,
                s.is_partial,
            )
        };
        if best.as_ref().is_none_or(|b| score(&scan) > score(b)) {
            best = Some(scan);
        }
    }
    let Some(mut best) = best else {
        return Ok(None);
    };
    if !best.within_base && !is_scan {
        best.other = Some(match base {
            Ok(scan) => Other::Scan(Box::new(scan)),
            Err(cost) => Other::Lookups(cost),
        });
    }
    Ok(Some(best))
}

/// True when an ordered walk over an `ORDER BY` index is likely to find `limit` matches faster
/// than running the GIN scan. Rare matches stay on GIN without wasting rows.
fn gin_ordered_worth_trying(est: crate::multimodal::GinCost, limit: usize) -> bool {
    let limit = limit as u64;
    if est.cost < MIN_FOUND as u64 || est.est_rows == 0 || limit > est.cost / 8 {
        return false;
    }
    let lhs = (limit as u128)
        .saturating_mul(est.table_rows as u128)
        .saturating_mul(2);
    let rhs = (est.est_rows as u128).saturating_mul(est.cost as u128);
    lhs <= rhs
}

/// Match `ORDER BY` with the key of `scan`. False if the key is of no use for it.
fn follow_order(
    scan: &mut OrderedScan,
    schema: &TableSchema,
    alias: Option<&str>,
    order_by: &[OrderByExpr],
) -> bool {
    let key = &scan.key;
    let is_unique = |at: usize| {
        let pk = &schema.primary_key;
        schema.has_pk_row_key() && pk.iter().all(|&c| key[..at].contains(&KeySlot::Column(c)))
    };
    let mut at = scan.eq.len();
    let mut desc = None;
    let mut complete = true;
    for ob in order_by {
        if is_unique(at) {
            break; // One row is left, so nothing after this matters.
        }
        if key[..at]
            .iter()
            .any(|&slot| matches_key_slot(&ob.expr, slot, schema, alias, false))
        {
            continue; // The same for all rows that are left.
        }
        let Some(&slot) = key
            .get(at)
            .filter(|&&s| matches_key_slot(&ob.expr, s, schema, alias, true))
        else {
            complete = false;
            break;
        };
        let Some(dt) = slot.data_type(schema) else {
            complete = false;
            break;
        };
        let has_nulls = slot.may_be_null(schema);
        let nulls_fit = !has_nulls || ob.nulls_first.is_none_or(|first| first != ob.asc);
        // These only work for one range of keys, not again and again inside of groups.
        let is_special = !nulls_fit || is_float(dt);
        if !is_sortable(dt)
            || !slot.is_sortable(schema)
            || desc.is_some_and(|d| d == ob.asc || is_special)
        {
            complete = false;
            break;
        }
        scan.split_nulls |= !nulls_fit;
        desc = Some(!ob.asc);
        at += 1;
        while key.get(at).is_some_and(|s| key[..at].contains(s)) {
            at += 1;
        }
    }
    scan.sorted = true;
    scan.sorted_to = at;
    scan.desc = desc == Some(true);
    scan.unique = is_unique(at);
    scan.whole_groups = !complete || at < scan.index_width && !scan.unique;
    complete || desc.is_some()
}

/// Reads the row of an entry, or `None` if the WHERE clause rejects it.
struct Filter<'a> {
    session: &'a Session,
    rows: RowDecoder,
    env: RowEnv<'a>,
    conditions: Vec<Condition<'a>>,
    /// Direct equality rechecks on indexed columns so stale secondary index entries are ignored
    /// without re-evaluating the `WHERE` AST.
    eq_checks: Vec<(usize, Value)>,
    /// The columns that the conditions or equality rechecks need, if that is known.
    mask: Option<Vec<bool>>,
    /// True when no table columns are needed after filtering (e.g. normalized `EXISTS`).
    skip_row_decode: bool,
    table_shape: (u32, usize),
    row: Vec<Value>,
    ctes: &'a CteMap,
}

impl Filter<'_> {
    fn read(&mut self, raw: &[u8]) -> SqlResult<Option<Vec<Value>>> {
        if self.conditions.is_empty() && self.eq_checks.is_empty() {
            if self.skip_row_decode {
                return Ok(Some(row_not_loaded(self.table_shape.0, self.table_shape.1)));
            }
            return self.rows.decode(raw).map(Some);
        }
        if let Some(mask) = &self.mask {
            let used = mask.iter().rposition(|&m| m).map_or(0, |i| i + 1);
            (self.rows).decode_into_mask(raw, mask, used, &mut self.row)?;
        } else {
            self.row = self.rows.decode(raw)?;
        }
        for (col, want) in &self.eq_checks {
            if !self
                .row
                .get(*col)
                .is_some_and(|v| !v.is_null() && v.cmp_sql(want) == Some(std::cmp::Ordering::Equal))
            {
                return Ok(None);
            }
        }
        if !self.conditions.is_empty() {
            let env = RowEnv {
                values: &self.row,
                ..self.env
            };
            if !(self.session).all_true(&self.conditions, &env, self.ctes)? {
                return Ok(None);
            }
        }
        if self.skip_row_decode {
            return Ok(Some(row_not_loaded(self.table_shape.0, self.table_shape.1)));
        }
        Ok(Some(match self.mask {
            Some(_) => self.rows.decode(raw)?,
            None => std::mem::take(&mut self.row),
        }))
    }
}

struct Walk<'a> {
    scan: &'a OrderedScan,
    view: &'a dyn KvView,
    filter: Filter<'a>,
    rows: Rows,
    seen: usize,
    max_waste: usize,
    /// See [`IndexSchema::may_repeat_rows`].
    may_repeat: bool,
    /// The keys of `rows` if they may repeat.
    found: HashSet<Vec<u8>>,
}

enum Step {
    /// All of the range was read.
    End,
    /// With the last key that was read.
    Limit(Vec<u8>),
    /// The scan that this one replaces is the better one.
    GiveUp,
}

impl Walk<'_> {
    /// Read `[lo, hi)`. If `exact`, stop at the limit. Otherwise the rows that tie with the last
    /// one belong to the result too.
    fn read(
        &mut self,
        mut lo: Vec<u8>,
        mut hi: Option<Vec<u8>>,
        desc: bool,
        exact: bool,
    ) -> SqlResult<Step> {
        let limit = self.scan.limit;
        let mut page =
            limit.saturating_sub(self.rows.len()).clamp(1, MAX_PAGE) + usize::from(!exact);
        let mut group = Vec::new();
        let mut group_at = self.rows.len();
        loop {
            self.filter.session.interrupt.check()?;
            // Do not read what cannot be used before it gives up. Rows may be large.
            let wanted = limit.saturating_sub(self.rows.len()).saturating_add(1);
            let n =
                page.min((self.waste_limit().saturating_sub(self.waste())).saturating_add(wanted));
            let (start, end) = (Some(&lo[..]), hi.as_deref());
            let entries = match desc {
                true => self.view.kv_range_rev_limit(start, end, n)?,
                false => self.view.kv_range_limit(start, end, Some(n))?,
            };
            let is_full = entries.len() == n;
            let last = entries.last().map(|(k, _)| k.clone());
            for (k, v) in entries {
                let new_group = exact || {
                    let of_entry = &k[..self.scan.column_start(&k, self.scan.sorted_to)?];
                    let is_new = of_entry != group;
                    if is_new {
                        group = of_entry.to_vec();
                        group_at = self.rows.len();
                    }
                    is_new
                };
                if new_group && self.rows.len() >= limit {
                    return Ok(Step::Limit(k));
                }
                self.seen += 1;
                self.filter.session.interrupt.tick()?;
                if !self.add(k, &v)? || self.waste() > self.waste_limit() {
                    return Ok(Step::GiveUp);
                }
            }
            let Some(last) = last else {
                return Ok(Step::End);
            };
            if exact && self.rows.len() >= limit {
                return Ok(Step::Limit(last));
            }
            if !is_full {
                return Ok(Step::End);
            }
            if desc && !exact && !self.scan.whole_groups {
                // The group goes on. It may be large, and its first rows are at the far end.
                for (row_key, _) in self.rows.drain(group_at..) {
                    self.found.remove(&row_key);
                }
                match self.read(group.clone(), next_prefix(&group), false, true)? {
                    Step::End => hi = Some(std::mem::take(&mut group)),
                    stop => return Ok(stop),
                }
            } else if desc {
                hi = Some(last);
            } else {
                lo = last;
                lo.push(0);
            }
            page = (page * 2).min(MAX_PAGE);
        }
    }

    /// Current waste limit: for `EXISTS`, starts small so 0-match scans bail early, and grows as
    /// matching rows arrive.
    fn waste_limit(&self) -> usize {
        if self.scan.has_exists {
            EXISTS_INITIAL_WASTE
                .saturating_add(self.rows.len().saturating_mul(EXISTS_WASTE_PER_ROW))
                .min(self.max_waste)
        } else {
            self.max_waste
        }
    }

    /// Entries read that are not part of the result.
    fn waste(&self) -> usize {
        (self.seen).saturating_sub(self.rows.len().min(self.scan.limit))
    }

    /// False if the WHERE clause fails for a row that the replaced scan may never look at.
    fn add(&mut self, key: Vec<u8>, value: &[u8]) -> SqlResult<bool> {
        let (row_key, row) = if self.scan.index.is_none() {
            (key, self.filter.read(value))
        } else {
            let row_key = index_entry_row_key(&key, self.scan.index_width)?.to_vec();
            if self.may_repeat && self.found.contains(&row_key) {
                return Ok(true);
            }
            let Some(raw) = self.view.kv_get(&row_key)? else {
                return Ok(true);
            };
            (row_key, self.filter.read(&raw))
        };
        match &row {
            // Then the whole statement has to read more columns or offload.
            Err(SqlError::ColumnNotRead { .. }) => {}
            Err(e) if e.is_needs_offload() => {}
            Err(_) if !self.scan.within_base => return Ok(false),
            _ => {}
        }
        if let Some(row) = row? {
            if self.may_repeat {
                self.found.insert(row_key.clone());
            }
            self.rows.push((row_key, row));
        }
        Ok(true)
    }
}

/// What the keys of a column start with, if older versions wrote others too. See
/// [`crate::old_keys`].
pub(super) fn tag_with_odd_keys(dt: &DataType) -> Option<u8> {
    match dt {
        DataType::Float4 | DataType::Float8 => Some(old_keys::FLOAT),
        DataType::Numeric => Some(old_keys::NUMERIC),
        _ => None,
    }
}

/// Are there keys that are not where the values of a column belong? `column` is the key up to the
/// column.
pub(super) fn has_odd_keys(view: &dyn KvView, column: &[u8], dt: &DataType) -> SqlResult<bool> {
    let Some(tag) = tag_with_odd_keys(dt) else {
        return Ok(false);
    };
    for (from, to) in old_keys::odd_ranges(column, tag) {
        if !(view.kv_range_limit(Some(&from), Some(&to), Some(1))?).is_empty() {
            return Ok(true);
        }
    }
    Ok(false)
}

/// How many rows `scan` may read for nothing before the scan it replaces takes over. That one then
/// still has to read all its rows, so this is a small part of them. `None` if it is better anyway.
fn max_waste(
    scan: &OrderedScan,
    view: &dyn KvView,
    schema: &TableSchema,
    env: &RowEnv<'_>,
) -> SqlResult<Option<usize>> {
    let exists_cap = scan.has_exists.then(|| {
        scan.limit
            .saturating_mul(EXISTS_WASTE_PER_ROW)
            .clamp(EXISTS_MIN_WASTE, EXISTS_MAX_WASTE)
            .min(scan.waste_cap)
    });
    if let Some(w) = scan.waste {
        return Ok(Some(exists_cap.map_or(w, |c| w.min(c))));
    }
    if scan.within_base {
        return Ok(Some(exists_cap.unwrap_or(usize::MAX)));
    }
    let (mut found, ranges) = match &scan.other {
        Some(Other::Lookups(cost)) => (*cost as usize, Vec::new()),
        Some(Other::Scan(other)) => match other.ranges(schema, env)? {
            Some(ranges) => (0, ranges),
            None => return Ok(None),
        },
        None => {
            let rows = row_prefix(schema.id);
            let end = next_prefix(&rows);
            (0, vec![(rows, end)])
        }
    };
    let limit = scan.limit;
    let waste = MIN_WASTE.saturating_add(limit.saturating_mul(WASTE_PER_ROW));
    // More rows than this make no difference below.
    let far = waste.saturating_mul(4);
    for (lo, hi) in ranges {
        found += rough_size(view, Some(&lo), hi.as_deref(), far)? as usize;
    }
    let waste = waste.min(scan.waste_cap);
    let waste = exists_cap.map_or(waste, |c| waste.min(c));
    Ok(match scan.other {
        Some(_) if found < MIN_FOUND && !scan.starts_at_lookup() || limit > found / 8 => None,
        Some(_) => Some(waste.min(found / 4)),
        // Looking up a row costs more than reading the next one of the table.
        None => (found / 3).checked_sub(limit).map(|left| waste.min(left)),
    })
}

/// What a walk has found.
pub(super) struct Walked {
    pub(super) rows: Rows,
    /// How many it read for that.
    pub(super) seen: usize,
    /// It took reading the whole table for want of a better index.
    pub(super) full_scan: bool,
}

/// The first rows that match `where_clause`, up to the limit. `None` if the scan does not pay off or could give a
/// wrong order. With `ORDER BY`, the rows are those that come first, but not sorted yet, and rows
/// that tie with the last one may follow.
#[allow(clippy::too_many_arguments)]
pub(super) fn run(
    session: &Session,
    scan: &OrderedScan,
    view: &dyn KvView,
    schema: &TableSchema,
    alias: Option<&str>,
    where_clause: Option<&Expr>,
    params: &[Value],
    ctes: &CteMap,
    barrier_prefix: usize,
    allow_skip_row_fetch: bool,
) -> SqlResult<Option<Walked>> {
    let env = RowEnv::empty(params, &session.branch);
    let Some(ranges) = scan.ranges(schema, &env)? else {
        return Ok(None);
    };
    let Some(max_waste) = max_waste(scan, view, schema, &env)? else {
        return Ok(None);
    };
    let used = scan.used_columns();
    if let Some((lo, _)) = ranges.first()
        && scan.has_odd_keys(view, schema, lo, 0..used)?
    {
        return Ok(None);
    }

    let cover = if barrier_prefix == 0 && !scan.has_range() {
        let eq_cols: Option<Vec<usize>> = scan.key[..scan.eq.len()]
            .iter()
            .map(|slot| match slot {
                KeySlot::Column(col) => Some(*col),
                KeySlot::Expr { .. } => None,
            })
            .collect();
        where_clause.zip(eq_cols).and_then(|(wc, cols)| {
            index_count::ordered_eq_covers_where(
                schema,
                alias,
                scan.index.as_ref().map(|(_, id)| *id),
                &cols,
                &scan.eq,
                wc,
                &env,
            )
        })
    } else {
        None
    };
    let (eq_covered, eq_checks) = match cover {
        Some(index_count::WhereCover::Exact) => (true, Vec::new()),
        Some(index_count::WhereCover::VerifyCols(checks)) => (true, checks),
        None => (false, Vec::new()),
    };
    let skip_row_decode = allow_skip_row_fetch && eq_covered;

    let outer = session.outer();
    let names = column_bindings(schema, alias.unwrap_or(&schema.name));
    let types = column_types(schema);
    let conditions = if eq_covered {
        Vec::new()
    } else {
        let mut conjuncts = Vec::new();
        if let Some(wc) = where_clause {
            split_and_conjuncts(wc, &mut conjuncts);
        }
        if scan.has_exists {
            session.try_compile_conditions_guarded(
                conjuncts,
                &names,
                params,
                ctes,
                barrier_prefix,
            )?
        } else {
            session.compile_conditions_guarded(conjuncts, &names, params, barrier_prefix)
        }
    };
    let mut mask = if eq_covered {
        if skip_row_decode && !eq_checks.is_empty() {
            let mut m = vec![false; names.len()];
            for &(c, _) in &eq_checks {
                if let Some(slot) = m.get_mut(c) {
                    *slot = true;
                }
            }
            Some(m)
        } else {
            None
        }
    } else {
        Some(vec![false; names.len()])
    };
    for (compiled, _) in &conditions {
        mask = mask.zip(compiled.as_ref()).map(|(mut mask, c)| {
            c.mark_cols(&mut mask);
            mask
        });
    }
    let mut walk = Walk {
        scan,
        view,
        filter: Filter {
            session,
            rows: RowDecoder::new(schema),
            env: RowEnv {
                col_names: &names,
                types: &types,
                outer: &outer,
                ..env
            },
            conditions,
            eq_checks,
            mask,
            skip_row_decode,
            table_shape: (schema.id, names.len()),
            row: row_not_loaded(schema.id, names.len()),
            ctes,
        },
        rows: Vec::new(),
        seen: 0,
        max_waste,
        may_repeat: (scan.index.as_ref())
            .and_then(|(_, id)| schema.indexes.iter().find(|i| i.id == *id))
            .is_some_and(|i| i.may_repeat_rows(schema, scan.known_columns(schema))),
        found: HashSet::new(),
    };
    let exact = !scan.sorted || !scan.whole_groups && (!scan.desc || scan.unique);
    for (lo, hi) in ranges {
        match walk.read(lo, hi, scan.desc, exact)? {
            Step::End => {}
            Step::Limit(last) => {
                // Only a group of rows that was not read to its end can lack one that comes first.
                let inner = used..scan.sorted_to;
                let is_odd = scan.has_odd_keys(view, schema, &last, inner)?;
                return Ok((!is_odd).then_some(Walked {
                    rows: walk.rows,
                    seen: walk.seen,
                    full_scan: false,
                }));
            }
            Step::GiveUp => {
                #[cfg(test)]
                super::subquery::READS.with_borrow_mut(|reads| reads.0 += walk.seen);
                return Ok(None);
            }
        }
    }
    let full_scan =
        where_clause.is_some() && scan.is_unbounded() && scan.other.is_none() && !scan.is_partial;
    Ok(Some(Walked {
        rows: walk.rows,
        seen: walk.seen,
        full_scan,
    }))
}

/// To find out whether an index has the rows in the order of the table, look at this many places of
/// each range, besides its start and its end.
const PLACES: usize = 3;
/// Entries to read at each place.
const SAMPLE: usize = 400;
/// Rows that should be near each other.
const NEIGHBORS: usize = 40;

/// The keys of the rows that match a range of an index, in the order that the query wants. Unlike
/// [`run`], this has no limit, and reads only a page of entries at once.
pub(super) struct IndexWalk {
    scan: OrderedScan,
    /// What every key of this database starts with.
    db_prefix: Vec<u8>,
    /// What is left to read, and whether that is from the end.
    ranges: VecDeque<(Range, bool)>,
    /// Row keys that were found.
    rows: VecDeque<Vec<u8>>,
    ahead: ReadAhead,
    /// The other plan reads the rows in another order, maybe that of the table.
    replaces_order: bool,
}

/// Find an index for a large result that has all rows in the right order. `None` if the result is
/// small, if another plan can be better, or if it is not certain that the order is right.
pub(super) fn plan_index_walk(
    query: &stream::FirstPart<'_>,
    base: &ScanPlan,
    min_entries: usize,
    (planning, db_prefix): (&Planning<'_>, &[u8]),
) -> SqlResult<Option<IndexWalk>> {
    let (view, schema, where_clause) = (query.view, query.table, query.where_clause);
    // Most lookups find few rows, so check that first.
    let rows = match base {
        ScanPlan::SeqScan { .. } => u64::MAX,
        ScanPlan::KeyLookup(lookup) => lookup.cost,
        // The scan itself reports the error, if there is one.
        base => estimate_cost(planning, schema, base, false).unwrap_or(0),
    };
    if rows < min_entries as u64 {
        return Ok(None);
    }
    let all = Some(usize::MAX);
    let scan = plan_ordered_scan(
        Some(planning),
        schema,
        query.alias,
        where_clause,
        query.order_by,
        all,
        base,
    )?;
    let Some(scan) = scan.filter(|s| s.index.is_some()) else {
        return Ok(None);
    };
    let is_ordered = match scan.sorted {
        true => !scan.whole_groups,
        // That one returns the rows in the order of the table.
        false => !matches!(base, ScanPlan::KeyLookup(_)) || scan.eq.len() == scan.index_width,
    };
    // A scan of the table is better if the WHERE clause rejects most rows.
    if !is_ordered || !scan.within_base && where_clause.is_some() {
        return Ok(None);
    }
    let Some(ranges) = scan.ranges(schema, planning.env)? else {
        return Ok(None);
    };
    let mut found = 0;
    for (lo, hi) in &ranges {
        found += rough_size(view, Some(lo), hi.as_deref(), min_entries)? as usize;
    }
    if found < min_entries {
        return Ok(None);
    }

    let used = scan.key.len().min(scan.eq.len() + 1);
    let Some((lo, _)) = ranges.first() else {
        return Ok(None);
    };
    // Further columns have odd keys in places that would take too long to find. Those are out of
    // order.
    let is_uncertain = |i: usize| {
        i < scan.sorted_to
            && scan.key[i]
                .data_type(schema)
                .is_none_or(|dt| tag_with_odd_keys(dt).is_some())
    };
    // Remembering all rows to find those that come again would take too much memory.
    let may_repeat = (scan.index.as_ref())
        .and_then(|(_, id)| schema.indexes.iter().find(|i| i.id == *id))
        .is_some_and(|i| i.may_repeat_rows(schema, scan.known_columns(schema)));
    if may_repeat {
        return Ok(None);
    }
    if (used..scan.key.len()).any(is_uncertain) || scan.has_odd_keys(view, schema, lo, 0..used)? {
        return Ok(None);
    }
    let index = scan.index.as_ref().map(|(_, id)| *id);
    let replaces_order = match base {
        // This reads the rows in the order of the table, whichever index finds them.
        ScanPlan::KeyLookup(_) => scan.eq.len() < scan.index_width,
        ScanPlan::IndexScan { index_id, .. } => index != Some(*index_id),
        ScanPlan::IndexRangeScan {
            index: other,
            in_table_order,
            ..
        } => *in_table_order || index != other.as_ref().map(|i| i.1),
        _ => true,
    };
    let desc = scan.desc;
    Ok(Some(IndexWalk {
        replaces_order,
        scan,
        db_prefix: db_prefix.to_vec(),
        ranges: ranges.into_iter().map(|range| (range, desc)).collect(),
        rows: VecDeque::new(),
        ahead: ReadAhead::default(),
    }))
}

impl IndexWalk {
    /// Find all rows now, and read them in the order of the table. This takes memory for their
    /// keys, not for the rows.
    pub(super) fn sort_by_table(
        &mut self,
        snapshot: &ReadSnapshot,
        backwards: bool,
        interrupt: &Interrupt,
    ) -> SqlResult<()> {
        while let Some((range, desc)) = self.ranges.pop_front() {
            interrupt.check()?;
            self.read(snapshot, range, desc)?;
        }
        let rows = self.rows.make_contiguous();
        rows.sort_unstable();
        if backwards {
            rows.reverse();
        }
        Ok(())
    }

    /// Is this likely to read about as many pages of the table as the plan it replaces? Rows that
    /// follow each other in the index can each be on another page.
    pub(super) fn is_worth_it(
        &self,
        snapshot: &ReadSnapshot,
        table: &TableSchema,
    ) -> SqlResult<bool> {
        if !self.replaces_order {
            return Ok(true);
        }
        let scoped = |key: &[u8]| [&self.db_prefix[..], key].concat();
        let size = |lo: &[u8], hi: Option<&[u8]>| {
            let (lo, hi) = (scoped(lo), hi.map(scoped));
            snapshot.rough_range_size(Some(&lo), hi.as_deref())
        };
        let (mut found, mut places) = (0, Vec::new());
        for ((lo, hi), _) in &self.ranges {
            found += size(lo, hi.as_deref())?;
            let (lo, hi) = (scoped(lo), hi.as_deref().map(scoped));
            let hi = hi.or_else(|| next_prefix(&self.db_prefix));
            let inner = snapshot.split_keys(Some(&lo), hi.as_deref(), 2 * (PLACES + 1))?;
            for i in 1..=PLACES {
                places.extend(
                    inner
                        .get(i * inner.len() / (PLACES + 1))
                        .map(|key| (key.clone(), hi.clone(), false)),
                );
            }
            places.push((lo.clone(), hi.clone(), false));
            places.push((lo, hi, true));
        }
        // If the condition leaves out most of the table, its rows are further apart.
        let rows = row_prefix(table.id);
        let rows = size(&rows, next_prefix(&rows).as_deref())?;
        let near = (3 * NEIGHBORS as u64).saturating_mul((rows / found.max(1)).max(1));

        let (mut groups, mut far) = (0, 0);
        for (lo, hi, from_end) in places {
            let mut keys: Vec<Vec<u8>> = Vec::new();
            (snapshot)
                .for_each_in_range((Some(&lo), hi.as_deref()), from_end, None, |entry, _| {
                    let entry = &entry[self.db_prefix.len()..];
                    keys.push(index_entry_row_key(entry, self.scan.index_width)?.to_vec());
                    Ok(keys.len() < SAMPLE)
                })
                .map_err(stream::scan_error)?;
            keys.sort_unstable();
            // A few rows can have changed long after they were written.
            let few = keys.len() / 40;
            for rows in keys[few..keys.len() - few].as_chunks::<NEIGHBORS>().0 {
                groups += 1;
                far += usize::from(size(&rows[0], Some(&rows[NEIGHBORS - 1]))? > near);
            }
        }
        Ok(far * 10 <= groups)
    }

    /// The key of the next row, or `None` after the last one. The row may be gone.
    pub(super) fn next_row(
        &mut self,
        snapshot: &ReadSnapshot,
        interrupt: &Interrupt,
    ) -> SqlResult<Option<Vec<u8>>> {
        while self.rows.is_empty() {
            let Some((range, desc)) = self.ranges.pop_front() else {
                return Ok(None);
            };
            interrupt.check()?;
            self.read(snapshot, range, desc)?;
        }
        (self.ahead).before(snapshot, self.rows.iter().map(Vec::as_slice));
        Ok(self.rows.pop_front())
    }

    /// Call this if it takes a while until the next row.
    pub(super) fn pause(&mut self) {
        self.ahead.pause();
    }

    /// The ranges of keys that this reads.
    pub(super) fn ranges(&self) -> impl Iterator<Item = &Range> {
        self.ranges.iter().map(|(range, _)| range)
    }

    /// Was every entry read?
    pub(super) fn is_done(&self) -> bool {
        self.rows.is_empty() && self.ranges.is_empty()
    }

    /// Read a page of `[lo, hi)`, and put back what is left of it.
    fn read(&mut self, snapshot: &ReadSnapshot, (lo, hi): Range, desc: bool) -> SqlResult<()> {
        let scoped = |key: &[u8]| [&self.db_prefix[..], key].concat();
        let (start, end) = (scoped(&lo), hi.as_deref().map(scoped));
        // The end of the database, if the range has none.
        let end = end.or_else(|| next_prefix(&self.db_prefix));
        let mut entries: Vec<Vec<u8>> = Vec::new();
        (snapshot)
            .for_each_in_range((Some(&start), end.as_deref()), desc, None, |key, _| {
                entries.push(key[self.db_prefix.len()..].to_vec());
                Ok(entries.len() < MAX_PAGE)
            })
            .map_err(stream::scan_error)?;
        let last = entries
            .last()
            .filter(|_| entries.len() == MAX_PAGE)
            .cloned();

        let has_ties = desc && self.scan.sorted && !self.scan.unique;
        if !has_ties {
            if let Some(mut last) = last {
                let rest = match desc {
                    true => (lo, Some(last)),
                    false => {
                        last.push(0);
                        (last, hi)
                    }
                };
                self.ranges.push_front((rest, desc));
            }
            return self.add(&entries);
        }

        // Rows that tie come in the order of the table, so forwards.
        let groups = (entries.iter())
            .map(|key| self.scan.column_start(key, self.scan.sorted_to))
            .collect::<SqlResult<Vec<_>>>()?;
        let group = |i: usize| &entries[i][..groups[i]];
        let mut complete = entries.len();
        if last.is_some() {
            let of_last = group(entries.len() - 1).to_vec();
            while complete > 0 && group(complete - 1) == of_last {
                complete -= 1;
            }
            let after = next_prefix(&of_last);
            if complete == 0 {
                // One large group.
                let before = (lo, Some(of_last.clone()));
                self.ranges.push_front((before, true));
                self.ranges.push_front(((of_last, after), false));
            } else {
                self.ranges.push_front(((lo, after), true));
            }
        }
        let mut from = 0;
        while from < complete {
            let same = (from..complete).take_while(|i| group(*i) == group(from));
            let to = from + same.count();
            let tied: Vec<_> = entries[from..to].iter().rev().cloned().collect();
            self.add(&tied)?;
            from = to;
        }
        Ok(())
    }

    fn add(&mut self, entries: &[Vec<u8>]) -> SqlResult<()> {
        for entry in entries {
            let row_key = index_entry_row_key(entry, self.scan.index_width)?;
            self.rows.push_back([&self.db_prefix, row_key].concat());
        }
        Ok(())
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::parser::parse_one;
    use kvist_store::{SimIo, StoreConfig, SystemClock};

    /// Counts the rows that are looked up.
    struct Counting<'a>(&'a ReadSnapshot, Cell<usize>);

    impl KvView for Counting<'_> {
        fn kv_get(&self, key: &[u8]) -> SqlResult<Option<Vec<u8>>> {
            self.1.set(self.1.get() + 1);
            self.0.kv_get(key)
        }
        fn kv_scan_prefix(&self, prefix: &[u8]) -> SqlResult<Vec<(Vec<u8>, Vec<u8>)>> {
            self.0.kv_scan_prefix(prefix)
        }
        fn kv_range(
            &self,
            start: Option<&[u8]>,
            end: Option<&[u8]>,
        ) -> SqlResult<Vec<(Vec<u8>, Vec<u8>)>> {
            self.0.kv_range(start, end)
        }
        fn kv_range_limit(
            &self,
            start: Option<&[u8]>,
            end: Option<&[u8]>,
            limit: Option<usize>,
        ) -> SqlResult<Vec<(Vec<u8>, Vec<u8>)>> {
            self.0.kv_range_limit(start, end, limit)
        }
        fn kv_range_rev_limit(
            &self,
            start: Option<&[u8]>,
            end: Option<&[u8]>,
            limit: usize,
        ) -> SqlResult<Vec<(Vec<u8>, Vec<u8>)>> {
            self.0.kv_range_rev_limit(start, end, limit)
        }
        fn kv_rough_size(&self, start: Option<&[u8]>, end: Option<&[u8]>) -> SqlResult<u64> {
            self.0.kv_rough_size(start, end)
        }
    }

    /// A walk that gives up is wasted, so it must cost much less than the scan that follows.
    #[test]
    fn giving_up_is_cheap() {
        let store = KvistStore::open_with_io(
            Arc::new(SimIo::new()),
            Arc::new(SimIo::new()),
            Arc::new(SystemClock),
            StoreConfig::default(),
        )
        .unwrap();
        // Author 7 has old posts and a few new ones. Author 8 has every other one.
        let sql = "CREATE TABLE t (id INT8 PRIMARY KEY, author INT8, at INT8, status TEXT);
            INSERT INTO t SELECT i, CASE WHEN i <= 1200 OR i > 29900 THEN 7 WHEN i % 2 = 0 THEN 8 ELSE 9 END,
                i, 'live' FROM generate_series(1, 30000) i;
            CREATE INDEX ON t (author); CREATE INDEX ON t (at)";
        let mut session = Session::new(store.clone(), "main");
        session.execute_sql(sql).unwrap();
        let snap = store.read_branch("main").unwrap();
        let table = load_table(&snap, "t").unwrap().unwrap();
        for (filter, limit, base, walks) in [
            ("author = 7", 20, 1_300, true),
            ("author = 7", 150, 1_300, false),
            ("author = 7", 1_000, 1_300, false),
            ("author = 7", 5_000, 1_300, false),
            ("author = 8", 20, 14_350, true),
            ("author = 8", 1_000, 14_350, true),
            ("author IN (7, 6)", 1_000, 1_300, false),
            ("author IN (8, 6)", 20, 14_350, true),
            ("status = 'none'", 20, 30_000, false),
            ("status = 'none'", 5_000, 30_000, false),
            ("status = 'live'", 5_000, 30_000, true),
        ] {
            let sql = format!("SELECT * FROM t WHERE {filter} ORDER BY at DESC LIMIT 1");
            let Statement::Query(q) = parse_one(&sql).unwrap() else {
                panic!()
            };
            let SetExpr::Select(sel) = &q.body else {
                panic!()
            };
            let wc = sel.where_clause.as_ref();
            let interrupt = Interrupt::default();
            let planning = Planning {
                view: &snap,
                env: &RowEnv::empty(&[], "main"),
                interrupt: &interrupt,
                max_lookup_cost: u64::MAX,
                known_rows: &[],
                stats: None,
            };
            let plan =
                plan_table_scan(&planning, &table, None, wc, &q.order_by, Some(limit)).unwrap();
            let scan = plan_ordered_scan(
                Some(&planning),
                &table,
                None,
                wc,
                &q.order_by,
                Some(limit),
                &plan,
            )
            .unwrap()
            .unwrap();
            let view = Counting(&snap, Cell::new(0));
            let res = run(
                &session,
                &scan,
                &view,
                &table,
                None,
                wc,
                &[],
                &CteMap::new(),
                0,
                false,
            )
            .unwrap();
            let (case, reads) = (format!("{filter} LIMIT {limit}"), view.1.get());
            assert_eq!(res.is_some(), walks, "{case}");
            assert!(
                walks || reads <= base / 2,
                "{case}: {reads} rows for nothing"
            );
        }
    }
    /// What is only staged counts as well.
    #[test]
    fn a_table_is_walked_before_it_is_committed() {
        let store = KvistStore::open_with_io(
            Arc::new(SimIo::new()),
            Arc::new(SimIo::new()),
            Arc::new(SystemClock),
            StoreConfig::default(),
        )
        .unwrap();
        let mut s = Session::new(store, "main");
        let sql = "BEGIN ISOLATION LEVEL SERIALIZABLE;
            CREATE TABLE t (id INT8 PRIMARY KEY, at INT8); CREATE INDEX ON t (at);
            INSERT INTO t SELECT i, i FROM generate_series(1, 20000) i";
        s.execute_sql(sql).unwrap();
        for (order, first) in [("at", 1), ("at DESC", 20_000)] {
            let read = |s: &Session| s.tx.as_ref().unwrap().read_keys.take().len();
            read(&s);
            let sql = format!("SELECT id FROM t ORDER BY {order} LIMIT 20");
            let rows = s.execute_sql(&sql).unwrap().remove(0).rows;
            assert_eq!((rows.len(), &rows[0][0]), (20, &Value::Int64(first)));
            // A scan of the whole table looks up no rows.
            assert!((20..=21).contains(&read(&s)), "{order}");
        }
    }
}
