//! DuckDB-style Vectorized HTAP Execution Engine (1,024-row columnar `DataChunk`s).
//!
//! Used by the planner for analytical scans, aggregations (`GROUP BY` / `SUM` / `COUNT` / `AVG`
//! / `MIN` / `MAX` / `ARRAY_AGG` / `STRING_AGG`), and Hash Joins — delivering tight-loop CPU
//! efficiency over the exact same CoW B+Tree snapshots as the OLTP fast path!

use std::collections::{HashMap, HashSet};
use std::hash::{Hash, Hasher};

use crate::ast::BinaryOp;
use crate::clock::PgTimeTz;
use crate::error::{SqlError, SqlResult};
use crate::helpers::check_text_size;
use crate::interrupt::Interrupt;
use crate::interval::{MICROS_PER_DAY, PgInterval};
use crate::memory::{MemoryReservation, estimate_hashable_bytes};
use crate::numeric::PgNumeric;
use crate::time_zone;
use crate::types::{DataType, Value};

pub const CHUNK_SIZE: usize = 1024;

/// Typed columnar vector for cache-friendly vectorized execution.
#[derive(Debug, Clone)]
pub enum ColumnVector {
    Int64 { data: Vec<i64>, nulls: Vec<bool> },
    Float64 { data: Vec<f64>, nulls: Vec<bool> },
    Bool { data: Vec<bool>, nulls: Vec<bool> },
    Text { data: Vec<String>, nulls: Vec<bool> },
    Generic(Vec<Value>),
}

impl ColumnVector {
    pub fn from_rows(rows: &[Vec<Value>], col_idx: usize, hint: &DataType) -> Self {
        let n = rows.len();
        match hint {
            DataType::Int2 | DataType::Int4 | DataType::Oid | DataType::Int8 => {
                let mut data = Vec::with_capacity(n);
                let mut nulls = Vec::with_capacity(n);
                for r in rows {
                    match r.get(col_idx) {
                        Some(Value::Int64(i)) => {
                            data.push(*i);
                            nulls.push(false);
                        }
                        _ => {
                            data.push(0);
                            nulls.push(true);
                        }
                    }
                }
                Self::Int64 { data, nulls }
            }
            DataType::Float4 | DataType::Float8 => {
                let mut data = Vec::with_capacity(n);
                let mut nulls = Vec::with_capacity(n);
                for r in rows {
                    match r.get(col_idx) {
                        Some(Value::Float64(f)) => {
                            data.push(*f);
                            nulls.push(false);
                        }
                        Some(Value::Int64(i)) => {
                            data.push(*i as f64);
                            nulls.push(false);
                        }
                        _ => {
                            data.push(0.0);
                            nulls.push(true);
                        }
                    }
                }
                Self::Float64 { data, nulls }
            }
            DataType::Bool => {
                let mut data = Vec::with_capacity(n);
                let mut nulls = Vec::with_capacity(n);
                for r in rows {
                    match r.get(col_idx) {
                        Some(Value::Bool(b)) => {
                            data.push(*b);
                            nulls.push(false);
                        }
                        _ => {
                            data.push(false);
                            nulls.push(true);
                        }
                    }
                }
                Self::Bool { data, nulls }
            }
            DataType::Text => {
                let mut data = Vec::with_capacity(n);
                let mut nulls = Vec::with_capacity(n);
                for r in rows {
                    match r.get(col_idx) {
                        Some(Value::Text(s)) => {
                            data.push(s.clone());
                            nulls.push(false);
                        }
                        _ => {
                            data.push(String::new());
                            nulls.push(true);
                        }
                    }
                }
                Self::Text { data, nulls }
            }
            _ => {
                let vals = rows
                    .iter()
                    .map(|r| r.get(col_idx).cloned().unwrap_or(Value::Null))
                    .collect();
                Self::Generic(vals)
            }
        }
    }

    pub fn get_value(&self, idx: usize) -> Value {
        match self {
            Self::Int64 { data, nulls } => {
                if nulls[idx] {
                    Value::Null
                } else {
                    Value::Int64(data[idx])
                }
            }
            Self::Float64 { data, nulls } => {
                if nulls[idx] {
                    Value::Null
                } else {
                    Value::Float64(data[idx])
                }
            }
            Self::Bool { data, nulls } => {
                if nulls[idx] {
                    Value::Null
                } else {
                    Value::Bool(data[idx])
                }
            }
            Self::Text { data, nulls } => {
                if nulls[idx] {
                    Value::Null
                } else {
                    Value::Text(data[idx].clone())
                }
            }
            Self::Generic(v) => v[idx].clone(),
        }
    }

    /// Tight-loop ARM NEON SIMD vectorized SUM over an Int64/Float64 column chunk.
    pub fn sum_f64(&self) -> (f64, usize) {
        match self {
            Self::Int64 { data, nulls } => {
                let mut sum = 0i64;
                let mut cnt = 0usize;
                for (&v, &is_null) in data.iter().zip(nulls.iter()) {
                    if !is_null {
                        sum = sum.wrapping_add(v);
                        cnt += 1;
                    }
                }
                (sum as f64, cnt)
            }
            Self::Float64 { data, nulls } => {
                if nulls.iter().all(|&n| !n) {
                    return (simd_sum_f64_slice(data), data.len());
                }
                let mut sum = 0.0f64;
                let mut cnt = 0usize;
                for (&v, &is_null) in data.iter().zip(nulls.iter()) {
                    if !is_null {
                        sum += v;
                        cnt += 1;
                    }
                }
                (sum, cnt)
            }
            Self::Generic(vals) => {
                let mut sum = 0.0f64;
                let mut cnt = 0usize;
                for v in vals {
                    match v {
                        Value::Int64(i) => {
                            sum += *i as f64;
                            cnt += 1;
                        }
                        Value::Float64(f) => {
                            sum += *f;
                            cnt += 1;
                        }
                        _ => {}
                    }
                }
                (sum, cnt)
            }
            _ => (0.0, 0),
        }
    }
}

/// 1,024-row columnar chunk.
#[derive(Debug, Clone)]
pub struct DataChunk {
    pub num_rows: usize,
    pub columns: Vec<ColumnVector>,
}

impl DataChunk {
    pub fn slice_from_rows(rows: &[Vec<Value>], types: &[DataType]) -> Vec<Self> {
        let mut chunks = Vec::with_capacity(rows.len().div_ceil(CHUNK_SIZE));
        for slice in rows.chunks(CHUNK_SIZE) {
            let columns = types
                .iter()
                .enumerate()
                .map(|(i, dt)| ColumnVector::from_rows(slice, i, dt))
                .collect();
            chunks.push(Self {
                num_rows: slice.len(),
                columns,
            });
        }
        chunks
    }
}

/// Hashable key wrapper for vectorized Hash Joins and Hash Aggregations.
#[derive(Debug, Clone, PartialEq, Eq, Hash)]
pub struct GroupKey(pub Vec<HashableValue>);

#[derive(Debug, Clone, PartialEq, Eq, Hash)]
pub enum HashableValue {
    Null,
    Bool(bool),
    Int64(i64),
    FloatBits(u64),
    Uuid([u8; 16]),
    Text(String),
    Bytes(Vec<u8>),
    List(Vec<HashableValue>),
}

impl HashableValue {
    pub fn from_value(v: &Value) -> Self {
        match v {
            Value::Null => Self::Null,
            Value::Bool(b) => Self::Bool(*b),
            Value::Int64(i) => Self::Int64(*i),
            Value::Float64(f) => {
                // Normalize -0.0 to +0.0
                let norm = match *f {
                    0.0 => 0.0,
                    f if f.is_nan() => f64::NAN,
                    f => f,
                };
                Self::FloatBits(norm.to_bits())
            }
            // Whole numbers get the key of the equal integer.
            Value::Numeric(n) => match n.to_i64() {
                Ok(i) if PgNumeric::from_i64(i) == *n => Self::Int64(i),
                _ => {
                    let mut k = Vec::new();
                    n.encode_sort_key(&mut k);
                    Self::Bytes(k)
                }
            },
            Value::Interval(iv) => Self::Bytes(iv.total_micros_for_cmp().to_be_bytes().to_vec()),
            Value::Text(s) => Self::Text(s.clone()),
            Value::Bytea(b) => Self::Bytes(b.clone()),
            Value::Uuid(u) => Self::Uuid(*u.as_bytes()),
            Value::Timestamp(us) | Value::LocalTimestamp(us) => Self::Int64(*us),
            Value::Array(items) => Self::List(items.iter().map(Self::from_value).collect()),
            Value::Row(row) => Self::List(row.values().iter().map(Self::from_value).collect()),
            Value::Jsonb(j) => Self::Text(crate::format::jsonb_key(j)),
            // Dates go further than timestamps, but no two of them wrap to the same key.
            Value::Date(d) => Self::Int64(match (v.infinity(), v.as_timestamp_us()) {
                (Some(_), Some(us)) => us,
                _ => i64::from(*d).wrapping_mul(MICROS_PER_DAY),
            }),
            // Older versions stored -0, which this turns into 0.
            Value::Vector(v) => {
                Self::Bytes(v.iter().flat_map(|x| (x + 0.0).to_be_bytes()).collect())
            }
            // A `time` can equal a `timetz`.
            Value::Time(us) => Self::Bytes(PgTimeTz::of_today(*us).to_pg_binary().to_vec()),
            Value::Timetz(t) => Self::Bytes(t.to_pg_binary().to_vec()),
            Value::Inet(net) => Self::Bytes(net.hash_key_bytes()),
            other => Self::Text(other.to_pg_text()),
        }
    }
}

/// Hash keys for `=` between two columns.
#[derive(Clone, Copy)]
pub struct JoinKeys {
    /// PostgreSQL compares as floats when either side is one.
    as_float: bool,
    /// Values may be equal without equal keys, such as a vector and a text, which is parsed. So all
    /// get the same key.
    same_key: bool,
    /// Do equal keys mean that the values are equal? If not, [`Self::equal`] compares them.
    exact: bool,
    /// Both columns only have integers and NULLs.
    ints: bool,
    /// An inner join has to return its rows in the order of those on the left.
    pub(crate) keep_left_order: bool,
    /// Dates and timestamps are compared as points in time, as only some of them have a time zone.
    zoned: bool,
}

pub(crate) const INT: u32 = 1;
pub(crate) const NUMERIC: u32 = 1 << 1;
pub(crate) const FLOAT: u32 = 1 << 2;
const TIME: u32 = 1 << 3;
pub(crate) const ARRAY: u32 = 1 << 4;
pub(crate) const TEXT: u32 = 1 << 6;
pub(crate) const UUID: u32 = 1 << 9;
/// A `timestamptz`. In UTC it has the same keys as [`TIME`].
const ZONED: u32 = 1 << 18;

/// The type as a bit, with those of the items for an array. Types with the same keys share a bit.
pub(crate) fn kinds(v: &Value) -> u32 {
    match v {
        Value::Null | Value::NotLoaded { .. } => 0,
        Value::Int64(_) => INT,
        Value::Numeric(_) => NUMERIC,
        Value::Float64(_) => FLOAT,
        Value::Date(_) | Value::LocalTimestamp(_) => TIME,
        Value::Timestamp(_) => ZONED,
        Value::Vector(_) => 1 << 5,
        Value::Array(items) => items.iter().fold(ARRAY, |all, item| all | kinds(item)),
        Value::Text(_) => TEXT,
        Value::Bool(_) => 1 << 7,
        Value::Bytea(_) => 1 << 8,
        Value::Uuid(_) => UUID,
        Value::Interval(_) => 1 << 10,
        Value::Jsonb(_) => 1 << 11,
        Value::TsVector(_) => 1 << 12,
        Value::TsQuery(_) => 1 << 13,
        Value::Spatial(_) => 1 << 14,
        Value::Time(_) | Value::Timetz(_) => 1 << 15,
        Value::Row(_) => 1 << 16,
        Value::Inet(_) => 1 << 17,
    }
}

impl JoinKeys {
    /// Keys for column `l` of `left` and column `r` of `right`.
    /// Fails if one of them was left out when the rows were read.
    pub fn for_columns(
        left: &[Vec<Value>],
        l: usize,
        right: &[Vec<Value>],
        r: usize,
    ) -> SqlResult<Self> {
        let all_kinds = |rows: &[Vec<Value>], column: usize| -> SqlResult<u32> {
            (rows.iter()).try_fold(0, |all, row| Ok(all | kinds(row[column].loaded()?)))
        };
        let (left, right) = (all_kinds(left, l)?, all_kinds(right, r)?);
        Ok(Self::for_kinds(left, right))
    }

    /// Keys for values with these `kinds` on either side.
    pub(crate) fn for_kinds(left: u32, right: u32) -> Self {
        let is_utc = (left | right) & ZONED != 0 && time_zone::is_utc();
        let [left, right] = [left, right].map(|kinds| match is_utc && kinds & ZONED != 0 {
            true => kinds & !ZONED | TIME,
            false => kinds,
        });
        let all = left | right;
        let zoned = all & (ZONED | TIME) == ZONED | TIME;
        let (left_items, right_items) = (left & !ARRAY, right & !ARRAY);
        let are_numbers = (left_items | right_items) & !(INT | NUMERIC | FLOAT) == 0;
        let has_keys = if left == 0 || right == 0 {
            true
        } else if left & ARRAY != right & ARRAY {
            false
        } else if left_items == 0 || right_items == 0 {
            true
        } else {
            let are_times = zoned && (left_items | right_items) == ZONED | TIME;
            are_numbers
                || (left_items == right_items || are_times)
                    && left_items.is_power_of_two()
                    && right_items.is_power_of_two()
        };
        // Only a float makes `=` compare as floats, but a `NUMERIC` column of the first versions can
        // have both floats and numerics.
        let mixes_floats =
            are_numbers && all & FLOAT != 0 && left_items != FLOAT && right_items != FLOAT;
        Self {
            as_float: all & FLOAT != 0,
            same_key: !has_keys,
            exact: has_keys && !mixes_floats,
            ints: all & !INT == 0,
            keep_left_order: false,
            zoned,
        }
    }

    /// Are two values equal if and only if their keys are? If so, tells if the keys are floats.
    pub(crate) fn are_enough(&self) -> Option<bool> {
        (self.exact && !self.same_key && !self.zoned).then_some(self.as_float)
    }

    #[inline]
    pub(crate) fn as_float(&self) -> bool {
        self.as_float
    }

    /// Is `left = right`, for two values with the same key?
    pub fn equal(&self, left: &Value, right: &Value) -> bool {
        self.exact || left.cmp_sql(right) == Some(std::cmp::Ordering::Equal)
    }

    /// Keys for [`Self::hash`], as floats or not.
    pub(crate) fn for_hashes(as_float: bool) -> Self {
        Self {
            as_float,
            same_key: false,
            exact: false,
            ints: false,
            keep_left_order: false,
            zoned: false,
        }
    }

    /// Hash the key of `v`. Values with equal keys have the same hash.
    pub(crate) fn hash(&self, v: &Value, state: &mut impl Hasher) {
        match v {
            Value::Int64(i) if !self.as_float => i.hash(state),
            Value::Text(s) => s.hash(state),
            _ => match self.key(v) {
                HashableValue::Int64(i) => i.hash(state),
                HashableValue::Text(s) => s.hash(state),
                key => key.hash(state),
            },
        }
    }

    pub fn key(&self, v: &Value) -> HashableValue {
        match v {
            _ if self.same_key => HashableValue::Null,
            Value::Date(_) | Value::LocalTimestamp(_) if self.zoned => v
                .time_point(true)
                .map_or(HashableValue::Null, HashableValue::Int64),
            Value::Int64(i) if self.as_float => {
                HashableValue::from_value(&Value::Float64(*i as f64))
            }
            Value::Numeric(n) if self.as_float => {
                HashableValue::from_value(&Value::Float64(n.to_f64()))
            }
            Value::Array(items) => HashableValue::List(items.iter().map(|v| self.key(v)).collect()),
            Value::Row(row) => {
                HashableValue::List(row.values().iter().map(|v| self.key(v)).collect())
            }
            _ => HashableValue::from_value(v),
        }
    }
}

/// Vectorized Hash Join for equi-join predicates (`left_key_col = right_key_col`).
/// Builds hash table on the smaller side and probes in 1,024-row batches!
/// `join_pair` makes the row for a left and a right one with equal keys, or none if they do not match.
/// Keys may be in columns after the first `left_width` or `right_width`, which are not in the result.
#[allow(clippy::too_many_arguments)]
pub fn vectorized_hash_join(
    left_rows: &[Vec<Value>],
    right_rows: &[Vec<Value>],
    (left_key_idx, right_key_idx, keys): (usize, usize, JoinKeys),
    left_width: usize,
    right_width: usize,
    join_type: crate::ast::JoinType,
    join_pair: &mut impl FnMut(&[Value], &[Value]) -> SqlResult<Option<Vec<Value>>>,
    interrupt: &Interrupt,
) -> SqlResult<Vec<Vec<Value>>> {
    use crate::ast::JoinType;

    // Fast Int64 Inner Join path: ALWAYS build the hash table on the SMALLER side!
    if join_type == JoinType::Inner && keys.ints {
        const ENTRY_BYTES: usize = std::mem::size_of::<i64>()
            + std::mem::size_of::<Vec<usize>>()
            + std::mem::size_of::<usize>()
            + 16;
        if left_rows.len() <= right_rows.len() {
            let mut ht_mem = MemoryReservation::new();
            let mut ht: HashMap<i64, Vec<usize>> = HashMap::with_capacity(left_rows.len());
            for (li, lrow) in left_rows.iter().enumerate() {
                interrupt.tick()?;
                if let Value::Int64(k) = lrow[left_key_idx] {
                    let bucket = ht.entry(k).or_default();
                    let delta = if bucket.is_empty() {
                        ENTRY_BYTES
                    } else {
                        std::mem::size_of::<usize>()
                    };
                    ht_mem.try_grow(delta)?;
                    bucket.push(li);
                }
            }
            if keys.keep_left_order {
                let mut pairs_mem = MemoryReservation::new();
                let mut pairs = Vec::new();
                for (ri, rrow) in right_rows.iter().enumerate() {
                    interrupt.tick()?;
                    if let Value::Int64(k) = rrow[right_key_idx] {
                        for &li in ht.get(&k).into_iter().flatten() {
                            interrupt.tick()?;
                            pairs_mem.try_grow(std::mem::size_of::<(usize, usize)>())?;
                            pairs.push((li, ri));
                        }
                    }
                }
                pairs.sort_unstable();
                let mut out_mem = MemoryReservation::new();
                let mut out = Vec::with_capacity(pairs.len());
                for (li, ri) in pairs {
                    interrupt.tick()?;
                    if let Some(joined) = join_pair(&left_rows[li], &right_rows[ri])? {
                        out_mem.try_grow_row(&joined)?;
                        out.push(joined);
                    }
                }
                return Ok(out);
            }
            let mut out_mem = MemoryReservation::new();
            let mut out = Vec::with_capacity(left_rows.len().max(right_rows.len() / 2));
            for rrow in right_rows {
                interrupt.tick()?;
                if let Value::Int64(k) = rrow[right_key_idx]
                    && let Some(l_indices) = ht.get(&k)
                {
                    for &li in l_indices {
                        interrupt.tick()?;
                        if let Some(joined) = join_pair(&left_rows[li], rrow)? {
                            out_mem.try_grow_row(&joined)?;
                            out.push(joined);
                        }
                    }
                }
            }
            return Ok(out);
        } else {
            let mut ht_mem = MemoryReservation::new();
            let mut ht: HashMap<i64, Vec<usize>> = HashMap::with_capacity(right_rows.len());
            for (ri, rrow) in right_rows.iter().enumerate() {
                interrupt.tick()?;
                if let Value::Int64(k) = rrow[right_key_idx] {
                    let bucket = ht.entry(k).or_default();
                    let delta = if bucket.is_empty() {
                        ENTRY_BYTES
                    } else {
                        std::mem::size_of::<usize>()
                    };
                    ht_mem.try_grow(delta)?;
                    bucket.push(ri);
                }
            }
            let mut out_mem = MemoryReservation::new();
            let mut out = Vec::with_capacity(right_rows.len().max(left_rows.len() / 2));
            for lrow in left_rows {
                interrupt.tick()?;
                if let Value::Int64(k) = lrow[left_key_idx]
                    && let Some(r_indices) = ht.get(&k)
                {
                    for &ri in r_indices {
                        interrupt.tick()?;
                        if let Some(joined) = join_pair(lrow, &right_rows[ri])? {
                            out_mem.try_grow_row(&joined)?;
                            out.push(joined);
                        }
                    }
                }
            }
            return Ok(out);
        }
    }

    // Build hash table on right side: key -> Vec<right_row_idx>
    let mut ht_mem = MemoryReservation::new();
    let mut ht: HashMap<HashableValue, Vec<usize>> = HashMap::with_capacity(right_rows.len());
    for (r_idx, r) in right_rows.iter().enumerate() {
        interrupt.tick()?;
        let v = &r[right_key_idx];
        if !v.is_null() {
            let key = keys.key(v);
            let tracking = crate::memory::is_tracking_active();
            let kbytes = if tracking {
                estimate_hashable_bytes(&key)
            } else {
                0
            };
            let bucket = ht.entry(key).or_default();
            if tracking {
                let delta = if bucket.is_empty() {
                    kbytes + std::mem::size_of::<Vec<usize>>() + std::mem::size_of::<usize>() + 16
                } else {
                    std::mem::size_of::<usize>()
                };
                ht_mem.try_grow(delta)?;
            }
            bucket.push(r_idx);
        }
    }

    let mut matched_right = vec![false; right_rows.len()];
    let mut out_mem = MemoryReservation::new();
    let mut out = Vec::with_capacity(left_rows.len());

    // Probe in CHUNK_SIZE batches
    for chunk in left_rows.chunks(CHUNK_SIZE) {
        for lrow in chunk {
            interrupt.tick()?;
            let lv = &lrow[left_key_idx];
            let mut matched = false;
            if !lv.is_null()
                && let Some(r_indices) = ht.get(&keys.key(lv))
            {
                for &ri in r_indices {
                    interrupt.tick()?;
                    if !keys.equal(lv, &right_rows[ri][right_key_idx]) {
                        continue;
                    }
                    let Some(joined) = join_pair(lrow, &right_rows[ri])? else {
                        continue;
                    };
                    matched = true;
                    matched_right[ri] = true;
                    out_mem.try_grow_row(&joined)?;
                    out.push(joined);
                }
            }
            if !matched && matches!(join_type, JoinType::Left | JoinType::Full) {
                let mut combined = Vec::with_capacity(left_width + right_width);
                combined.extend_from_slice(&lrow[..left_width]);
                combined.resize(left_width + right_width, Value::Null);
                out_mem.try_grow_row(&combined)?;
                out.push(combined);
            }
        }
    }

    if matches!(join_type, JoinType::Right | JoinType::Full) {
        for (ri, rrow) in right_rows.iter().enumerate() {
            interrupt.tick()?;
            if !matched_right[ri] {
                let mut combined = vec![Value::Null; left_width];
                combined.extend_from_slice(&rrow[..right_width]);
                out_mem.try_grow_row(&combined)?;
                out.push(combined);
            }
        }
    }

    Ok(out)
}

/// Running total of numbers or intervals. Only one kind of value is added per aggregate, but a
/// `CASE` can mix integers with others.
#[derive(Debug, Clone, Default)]
pub struct Total {
    count: i64,
    ints: i128,
    numeric: Option<PgNumeric>,
    float: Option<f64>,
    interval: Option<PgInterval>,
}

impl Total {
    fn add(&mut self, val: &Value, func: &str) -> SqlResult<()> {
        match val {
            Value::Null => return Ok(()),
            Value::Int64(i) => {
                self.ints = (self.ints.checked_add(i128::from(*i)))
                    .ok_or_else(|| SqlError::out_of_range("bigint"))?;
            }
            Value::Numeric(n) => {
                self.numeric = Some(match self.numeric.take() {
                    Some(sum) => sum.add(n)?,
                    None => n.clone(),
                });
            }
            Value::Float64(f) => self.add_float(*f)?,
            Value::Interval(iv) => {
                self.interval = Some(self.interval.unwrap_or_default().add(*iv)?);
            }
            other => {
                return Err(SqlError::Pg {
                    code: "42883",
                    message: format!(
                        "function {func}({}) does not exist",
                        other.data_type().pg_display_name()
                    ),
                });
            }
        }
        self.count += 1;
        Ok(())
    }

    fn add_float(&mut self, f: f64) -> SqlResult<()> {
        let old = self.float.unwrap_or(0.0);
        let sum = old + f;
        if sum.is_infinite() && old.is_finite() && f.is_finite() {
            return Err(SqlError::float_range("overflow"));
        }
        self.float = Some(sum);
        Ok(())
    }

    fn merge(&mut self, other: Self) -> SqlResult<()> {
        self.count += other.count;
        self.ints =
            (self.ints.checked_add(other.ints)).ok_or_else(|| SqlError::out_of_range("bigint"))?;
        if let Some(n) = other.numeric {
            self.numeric = Some(match self.numeric.take() {
                Some(sum) => sum.add(&n)?,
                None => n,
            });
        }
        if let Some(f) = other.float {
            self.add_float(f)?;
        }
        if let Some(iv) = other.interval {
            self.interval = Some(self.interval.unwrap_or_default().add(iv)?);
        }
        Ok(())
    }

    /// Everything but intervals, or `None` if there is a float.
    fn exact(&self) -> SqlResult<Option<PgNumeric>> {
        let ints = PgNumeric::from_i128(self.ints);
        Ok(match (&self.float, &self.numeric) {
            (Some(_), _) => None,
            (None, Some(n)) => Some(n.add(&ints)?),
            (None, None) => Some(ints),
        })
    }

    fn as_float(&self) -> f64 {
        let numeric = self.numeric.as_ref().map_or(0.0, PgNumeric::to_f64);
        self.float.unwrap_or(0.0) + numeric + self.ints as f64
    }

    fn sum(&self) -> SqlResult<Value> {
        if self.count == 0 {
            return Ok(Value::Null);
        }
        if let Some(iv) = self.interval {
            return Ok(Value::Interval(iv));
        }
        Ok(match (self.exact()?, i64::try_from(self.ints)) {
            (Some(_), Ok(i)) if self.numeric.is_none() => Value::Int64(i),
            (Some(n), _) => Value::Numeric(n),
            (None, _) => Value::Float64(self.as_float()),
        })
    }

    fn avg(&self) -> SqlResult<Value> {
        if self.count == 0 {
            return Ok(Value::Null);
        }
        if let Some(iv) = self.interval {
            return iv.div_scalar(self.count as f64).map(Value::Interval);
        }
        match self.exact()? {
            Some(n) => n.div(&PgNumeric::from_i64(self.count)).map(Value::Numeric),
            None => Ok(Value::Float64(self.as_float() / self.count as f64)),
        }
    }
}

/// Multi-key vectorized hash join for equi-joins with 1 or more equality column pairs
/// (`ON a.k1 = b.k1 AND a.k2 = b.k2`, or comma-join `WHERE` equalities).
#[allow(clippy::too_many_arguments)]
pub fn vectorized_hash_join_multi(
    left_rows: &[Vec<Value>],
    right_rows: &[Vec<Value>],
    key_pairs: &[(usize, usize, JoinKeys)],
    left_width: usize,
    right_width: usize,
    join_type: crate::ast::JoinType,
    join_pair: &mut impl FnMut(&[Value], &[Value]) -> SqlResult<Option<Vec<Value>>>,
    interrupt: &Interrupt,
) -> SqlResult<Vec<Vec<Value>>> {
    use crate::ast::JoinType;
    if key_pairs.len() == 1 {
        return vectorized_hash_join(
            left_rows,
            right_rows,
            key_pairs[0],
            left_width,
            right_width,
            join_type,
            join_pair,
            interrupt,
        );
    }
    let mut ht_mem = MemoryReservation::new();
    let mut ht: HashMap<Vec<HashableValue>, Vec<usize>> = HashMap::with_capacity(right_rows.len());
    for (r_idx, r) in right_rows.iter().enumerate() {
        interrupt.tick()?;
        let mut any_null = false;
        let mut k = Vec::with_capacity(key_pairs.len());
        for (_, ri, keys) in key_pairs {
            let v = &r[*ri];
            if v.is_null() {
                any_null = true;
                break;
            }
            k.push(keys.key(v));
        }
        if !any_null {
            let tracking = crate::memory::is_tracking_active();
            let kbytes = if tracking {
                crate::memory::estimate_group_key_bytes(&k)
            } else {
                0
            };
            let bucket = ht.entry(k).or_default();
            if tracking {
                let delta = if bucket.is_empty() {
                    kbytes + std::mem::size_of::<Vec<usize>>() + std::mem::size_of::<usize>() + 16
                } else {
                    std::mem::size_of::<usize>()
                };
                ht_mem.try_grow(delta)?;
            }
            bucket.push(r_idx);
        }
    }

    let mut matched_right = vec![false; right_rows.len()];
    let mut out_mem = MemoryReservation::new();
    let mut out = Vec::with_capacity(left_rows.len());
    let mut probe_key = Vec::with_capacity(key_pairs.len());

    for chunk in left_rows.chunks(CHUNK_SIZE) {
        for lrow in chunk {
            interrupt.tick()?;
            probe_key.clear();
            let mut any_null = false;
            for (li, _, keys) in key_pairs {
                let v = &lrow[*li];
                if v.is_null() {
                    any_null = true;
                    break;
                }
                probe_key.push(keys.key(v));
            }
            let mut matched = false;
            if !any_null && let Some(r_indices) = ht.get(&probe_key) {
                for &ri in r_indices {
                    interrupt.tick()?;
                    let equal = |(l, r, k): &(usize, usize, JoinKeys)| {
                        k.equal(&lrow[*l], &right_rows[ri][*r])
                    };
                    if !key_pairs.iter().all(equal) {
                        continue;
                    }
                    let Some(joined) = join_pair(lrow, &right_rows[ri])? else {
                        continue;
                    };
                    matched = true;
                    matched_right[ri] = true;
                    out_mem.try_grow_row(&joined)?;
                    out.push(joined);
                }
            }
            if !matched && matches!(join_type, JoinType::Left | JoinType::Full) {
                let mut combined = Vec::with_capacity(left_width + right_width);
                combined.extend_from_slice(&lrow[..left_width]);
                combined.resize(left_width + right_width, Value::Null);
                out_mem.try_grow_row(&combined)?;
                out.push(combined);
            }
        }
    }

    if matches!(join_type, JoinType::Right | JoinType::Full) {
        for (ri, rrow) in right_rows.iter().enumerate() {
            interrupt.tick()?;
            if !matched_right[ri] {
                let mut combined = vec![Value::Null; left_width];
                combined.extend_from_slice(&rrow[..right_width]);
                out_mem.try_grow_row(&combined)?;
                out.push(combined);
            }
        }
    }

    Ok(out)
}

/// The columns of both rows.
pub(crate) fn joined_row(left: &[Value], right: &[Value]) -> Vec<Value> {
    let mut row = Vec::with_capacity(left.len() + right.len());
    row.extend_from_slice(left);
    row.extend_from_slice(right);
    row
}

/// State for `agg(DISTINCT x)` (boxed inside [`AggState`] so the enum stays small and cache-tight
/// for common global aggregates like `count`, `sum`, `avg`, `min`, `max`).
#[derive(Debug, Clone)]
pub struct DistinctAgg {
    seen: HashSet<HashableValue>,
    values: Vec<Value>,
    inner: AggState,
    /// Optional `(asc, nulls_first)` for streaming `agg(DISTINCT x ORDER BY x ...)`.
    order: Option<(bool, Option<bool>)>,
    /// Heap bytes owned by entries in `seen` and `values`, maintained in O(1).
    heap_bytes: usize,
}

/// Stateful accumulator for vectorized hash aggregation.
#[derive(Debug, Clone)]
pub enum AggState {
    CountStar(i64),
    Count {
        count: i64,
        distinct: Option<Box<(HashSet<HashableValue>, usize)>>,
    },
    Sum(Total),
    Avg(Total),
    Min(Option<Value>),
    Max(Option<Value>),
    BoolAnd(Option<bool>),
    BoolOr(Option<bool>),
    Bits {
        op: BinaryOp,
        value: Option<i64>,
    },
    Percentile(Box<Percentile>),
    Mode(Box<Mode>),
    ArrayAgg {
        values: Vec<Value>,
        /// Heap bytes owned by elements inside `values`, maintained in O(1).
        heap_bytes: usize,
    },
    JsonAgg(Vec<serde_json::Value>),
    JsonObjectAgg {
        map: serde_json::Map<String, serde_json::Value>,
    },
    StringAgg {
        /// Each value after its own separator. `None` before the first one.
        buf: Option<Vec<u8>>,
        /// Length (in bytes) of the separator of the first value, which is not used.
        skip: usize,
        /// The separator of all values, for `update`. See `update_pair` for one per value.
        delim: Vec<u8>,
        /// `Some(true)` for `bytea`, `Some(false)` for `text`, `None` until a typed value or
        /// separator is observed (e.g. `NULL` separator before the first non-NULL value).
        is_bytea: Option<bool>,
    },
    /// `agg(DISTINCT x)`: hands each distinct value to `inner` once.
    Distinct(Box<DistinctAgg>),
}

// Keep `AggState` no larger than `Total` (96 B, 16-byte aligned) + discriminant = 112 B,
// matching `main` (112 B) so adding fields to cold variants cannot silently bloat global aggs.
const _: () = assert!(std::mem::size_of::<AggState>() <= 112);

impl AggState {
    pub fn new(name: &str, distinct: bool, delim: Option<(Vec<u8>, Option<bool>)>) -> Option<Self> {
        if distinct && name != "count" {
            return Some(Self::Distinct(Box::new(DistinctAgg {
                seen: HashSet::new(),
                values: Vec::new(),
                inner: Self::new(name, false, delim)?,
                order: None,
                heap_bytes: 0,
            })));
        }
        match name {
            "count" => Some(Self::Count {
                count: 0,
                distinct: distinct.then(|| Box::new((HashSet::new(), 0))),
            }),
            "sum" => Some(Self::Sum(Total::default())),
            "avg" => Some(Self::Avg(Total::default())),
            "min" => Some(Self::Min(None)),
            "max" => Some(Self::Max(None)),
            "bool_and" | "every" => Some(Self::BoolAnd(None)),
            "bool_or" => Some(Self::BoolOr(None)),
            "bit_and" => Some(Self::bits(BinaryOp::BitAnd)),
            "bit_or" => Some(Self::bits(BinaryOp::BitOr)),
            "bit_xor" => Some(Self::bits(BinaryOp::BitXor)),
            "percentile_cont" => Some(Self::Percentile(Box::new(Percentile::new(true)))),
            "percentile_disc" => Some(Self::Percentile(Box::new(Percentile::new(false)))),
            "mode" => Some(Self::Mode(Box::default())),
            "array_agg" => Some(Self::ArrayAgg {
                values: Vec::new(),
                heap_bytes: 0,
            }),
            "json_agg" | "jsonb_agg" => Some(Self::JsonAgg(Vec::new())),
            "json_object_agg" | "jsonb_object_agg" => Some(Self::JsonObjectAgg {
                map: serde_json::Map::new(),
            }),
            "string_agg" => {
                let (delim, is_bytea) = delim.unwrap_or_else(|| (b",".to_vec(), None));
                Some(Self::StringAgg {
                    buf: None,
                    skip: 0,
                    delim,
                    is_bytea,
                })
            }
            _ => None,
        }
    }

    /// True if this aggregate's memory usage grows with input rows (and must be tracked against
    /// `work_mem` even for global ungrouped scans).
    pub fn grows_with_rows(&self) -> bool {
        matches!(
            self,
            Self::Percentile(_)
                | Self::Distinct(_)
                | Self::Count {
                    distinct: Some(_),
                    ..
                }
                | Self::ArrayAgg { .. }
                | Self::StringAgg { .. }
                | Self::JsonAgg(_)
                | Self::JsonObjectAgg { .. }
        )
    }

    /// O(1) estimate of heap bytes currently owned by this aggregate state.
    pub fn allocated_bytes(&self) -> usize {
        match self {
            Self::Count {
                distinct: Some(d), ..
            } => {
                std::mem::size_of::<(HashSet<HashableValue>, usize)>()
                    + d.0.capacity() * (std::mem::size_of::<HashableValue>() + 8)
                    + d.1
            }
            Self::Min(Some(v)) | Self::Max(Some(v)) => value_heap_bytes(v),
            Self::Percentile(p) => std::mem::size_of::<Percentile>() + p.allocated_bytes(),
            Self::ArrayAgg { values, heap_bytes } => {
                values.capacity() * std::mem::size_of::<Value>() + *heap_bytes
            }
            Self::StringAgg { buf: Some(b), .. } => b.capacity(),
            Self::Distinct(d) => {
                std::mem::size_of::<DistinctAgg>()
                    + d.seen.capacity() * (std::mem::size_of::<HashableValue>() + 8)
                    + d.values.capacity() * std::mem::size_of::<Value>()
                    + d.heap_bytes
                    + d.inner.allocated_bytes()
            }
            Self::JsonAgg(items) => items.capacity() * std::mem::size_of::<serde_json::Value>(),
            Self::JsonObjectAgg { map } => {
                map.len()
                    * (std::mem::size_of::<String>()
                        + std::mem::size_of::<serde_json::Value>()
                        + 16)
            }
            _ => 0,
        }
    }

    fn bits(op: BinaryOp) -> Self {
        Self::Bits { op, value: None }
    }

    /// Set the argument before `WITHIN GROUP`, which is the same for all rows.
    pub fn set_fraction(&mut self, fraction: Value) {
        if let Self::Percentile(p) = self {
            p.fraction = fraction;
        }
    }

    /// Configure `Percentile` for unsorted streaming input with `asc` direction.
    pub fn set_percentile_streaming(&mut self, asc: bool) {
        if let Self::Percentile(p) = self {
            p.asc = asc;
            p.sorted = false;
        }
    }

    /// Configure `AggState::Distinct` to sort its deduplicated values at finalize time.
    pub fn set_distinct_order(&mut self, asc: bool, nulls_first: Option<bool>) {
        if let Self::Distinct(d) = self {
            d.order = Some((asc, nulls_first));
        }
    }

    /// For aggregates of two arguments: a key and its value, or a value and its separator. With
    /// `DISTINCT`, such states cannot be merged.
    pub fn update_pair(&mut self, first: &Value, second: &Value) -> SqlResult<()> {
        match self {
            Self::JsonObjectAgg { map } => {
                if first.is_null() {
                    return Err(SqlError::Pg {
                        code: "22023",
                        message: "field name must not be null".into(),
                    });
                }
                map.insert(
                    first.to_pg_text(),
                    crate::eval::value_to_json(second.clone()),
                );
            }
            Self::StringAgg {
                buf,
                skip,
                is_bytea,
                ..
            } => {
                if !first.is_null() {
                    match (first, second, *is_bytea) {
                        (Value::Bytea(bytes), Value::Bytea(sep), None | Some(true)) => {
                            *is_bytea = Some(true);
                            add_bytes(buf, skip, sep, bytes)?;
                        }
                        (Value::Bytea(bytes), Value::Null, None | Some(true)) => {
                            *is_bytea = Some(true);
                            add_bytes(buf, skip, &[], bytes)?;
                        }
                        (Value::Bytea(_), _, _) | (_, Value::Bytea(_), _) | (_, _, Some(true)) => {
                            return Err(crate::extensions::undefined_function(
                                "string_agg",
                                &[first.clone(), second.clone()],
                            ));
                        }
                        (other, sep, None | Some(false)) => {
                            *is_bytea = Some(false);
                            let separator = match sep {
                                Value::Null => String::new(),
                                s => s.to_pg_text(),
                            };
                            add_bytes(
                                buf,
                                skip,
                                separator.as_bytes(),
                                other.to_pg_text().as_bytes(),
                            )?;
                        }
                    }
                }
            }
            Self::Distinct(d) => {
                let pair = [first, second].map(HashableValue::from_value);
                if d.seen.insert(HashableValue::List(pair.into())) {
                    d.heap_bytes += value_heap_bytes(first) + value_heap_bytes(second);
                    d.inner.update_pair(first, second)?;
                }
            }
            _ => {}
        }
        Ok(())
    }

    #[inline]
    pub fn update(&mut self, val: &Value) -> SqlResult<()> {
        match self {
            Self::CountStar(c) => *c += 1,
            Self::Count {
                count,
                distinct: None,
            } => {
                if !val.is_null() {
                    *count += 1;
                }
            }
            Self::Sum(total) => total.add(val, "sum")?,
            Self::Avg(total) => total.add(val, "avg")?,
            Self::Min(cur) => {
                if !val.is_null() && (cur.is_none() || val < cur.as_ref().unwrap()) {
                    *cur = Some(val.clone());
                }
            }
            Self::Max(cur) => {
                if !val.is_null() && (cur.is_none() || val > cur.as_ref().unwrap()) {
                    *cur = Some(val.clone());
                }
            }
            Self::BoolAnd(cur) => {
                if let Some(b) = val.as_bool()? {
                    *cur = Some(cur.unwrap_or(true) && b);
                }
            }
            Self::BoolOr(cur) => {
                if let Some(b) = val.as_bool()? {
                    *cur = Some(cur.unwrap_or(false) || b);
                }
            }
            Self::Bits { op, value } => {
                if let Value::Int64(n) = val {
                    add_bits(*op, value, *n);
                }
            }
            _ => self.update_cold(val)?,
        }
        Ok(())
    }

    /// Cold/heap-growing aggregate arms kept out-of-line so `AggState::update` stays small and
    /// inlineable in the hot global streaming loop.
    #[cold]
    #[inline(never)]
    fn update_cold(&mut self, val: &Value) -> SqlResult<()> {
        match self {
            Self::Count {
                count,
                distinct: Some(d),
            } => {
                if !val.is_null() && d.0.insert(HashableValue::from_value(val)) {
                    d.1 += value_heap_bytes(val);
                    *count += 1;
                }
            }
            Self::Percentile(p) => p.add(val)?,
            Self::Mode(m) => m.add(val),
            Self::ArrayAgg { values, heap_bytes } => {
                *heap_bytes += value_heap_bytes(val);
                values.push(val.clone());
            }
            Self::JsonAgg(items) => items.push(crate::eval::value_to_json(val.clone())),
            Self::Distinct(d) => {
                if d.seen.insert(HashableValue::from_value(val)) {
                    d.heap_bytes += 2 * value_heap_bytes(val);
                    d.values.push(val.clone());
                    if d.order.is_none() {
                        d.inner.update(val)?;
                    }
                }
            }
            Self::JsonObjectAgg { .. } => {}
            Self::StringAgg {
                buf,
                skip,
                delim,
                is_bytea,
            } => {
                if !val.is_null() {
                    match (val, *is_bytea) {
                        (Value::Bytea(bytes), None | Some(true)) => {
                            *is_bytea = Some(true);
                            add_bytes(buf, skip, delim, bytes)?;
                        }
                        (Value::Bytea(_), Some(false)) => {
                            return Err(crate::extensions::undefined_function(
                                "string_agg",
                                &[val.clone(), Value::Text(String::new())],
                            ));
                        }
                        (other, Some(true)) => {
                            return Err(crate::extensions::undefined_function(
                                "string_agg",
                                &[other.clone(), Value::Bytea(Vec::new())],
                            ));
                        }
                        (other, None | Some(false)) => {
                            *is_bytea = Some(false);
                            add_bytes(buf, skip, delim, other.to_pg_text().as_bytes())?;
                        }
                    }
                }
            }
            _ => unreachable!("handled in AggState::update"),
        }
        Ok(())
    }

    /// Merge another thread-local `AggState` into `self` for parallel multi-core aggregation!
    /// `avg` or `sum` of whole numbers.
    pub(crate) fn of_ints(is_avg: bool, count: i64, ints: i128) -> Self {
        let total = Total {
            count,
            ints,
            ..Total::default()
        };
        match is_avg {
            true => Self::Avg(total),
            false => Self::Sum(total),
        }
    }

    pub fn merge(&mut self, other: Self) -> SqlResult<()> {
        match (self, other) {
            (Self::CountStar(a), Self::CountStar(b)) => *a += b,
            (
                Self::Count {
                    count: a,
                    distinct: da,
                },
                Self::Count {
                    count: b,
                    distinct: db,
                },
            ) => {
                if let (Some(sa), Some(sb)) = (da, db) {
                    for item in sb.0 {
                        let extra =
                            crate::memory::estimate_group_key_bytes(std::slice::from_ref(&item))
                                .saturating_sub(std::mem::size_of::<HashableValue>());
                        if sa.0.insert(item) {
                            sa.1 += extra;
                        }
                    }
                    *a = sa.0.len() as i64;
                } else {
                    *a += b;
                }
            }
            (Self::Sum(a), Self::Sum(b)) | (Self::Avg(a), Self::Avg(b)) => a.merge(b)?,
            (Self::Min(a), Self::Min(Some(b))) => {
                if a.is_none() || &b < a.as_ref().unwrap() {
                    *a = Some(b);
                }
            }
            (Self::Max(a), Self::Max(Some(b))) => {
                if a.is_none() || &b > a.as_ref().unwrap() {
                    *a = Some(b);
                }
            }
            (Self::BoolAnd(a), Self::BoolAnd(Some(b))) => *a = Some(a.unwrap_or(true) && b),
            (Self::BoolOr(a), Self::BoolOr(Some(b))) => *a = Some(a.unwrap_or(false) || b),
            (Self::Bits { op, value }, Self::Bits { value: Some(n), .. }) => {
                add_bits(*op, value, n);
            }
            (Self::Percentile(a), Self::Percentile(b)) => a.merge(*b),
            (
                Self::ArrayAgg {
                    values: a,
                    heap_bytes: ha,
                },
                Self::ArrayAgg {
                    values: b,
                    heap_bytes: hb,
                },
            ) => {
                *ha += hb;
                a.extend(b);
            }
            (Self::JsonAgg(a), Self::JsonAgg(b)) => a.extend(b),
            (a @ Self::Distinct(_), Self::Distinct(b)) => {
                b.values.iter().try_for_each(|v| a.update(v))?;
            }
            (Self::JsonObjectAgg { map: a }, Self::JsonObjectAgg { map: b }) => a.extend(b),
            (
                Self::StringAgg {
                    buf,
                    skip,
                    is_bytea,
                    ..
                },
                Self::StringAgg {
                    buf: Some(more),
                    skip: more_skip,
                    is_bytea: more_is_bytea,
                    ..
                },
            ) => {
                if let (Some(a), Some(b)) = (*is_bytea, more_is_bytea)
                    && a != b
                {
                    let sample = |bytea| {
                        if bytea {
                            Value::Bytea(Vec::new())
                        } else {
                            Value::Text(String::new())
                        }
                    };
                    return Err(crate::extensions::undefined_function(
                        "string_agg",
                        &[sample(a), sample(b)],
                    ));
                }
                match buf {
                    Some(buf) => {
                        check_text_size(buf.len().saturating_add(more.len()))?;
                        buf.extend_from_slice(&more);
                        if is_bytea.is_none() {
                            *is_bytea = more_is_bytea;
                        }
                    }
                    None => {
                        *buf = Some(more);
                        *skip = more_skip;
                        *is_bytea = more_is_bytea;
                    }
                }
            }
            _ => {}
        }
        Ok(())
    }

    pub fn finalize(self) -> SqlResult<Value> {
        Ok(match self {
            Self::CountStar(c) | Self::Count { count: c, .. } => Value::Int64(c),
            Self::Sum(total) => total.sum()?,
            Self::Avg(total) => total.avg()?,
            Self::Min(v) | Self::Max(v) => v.unwrap_or(Value::Null),
            Self::Distinct(d) => {
                let DistinctAgg {
                    mut values,
                    mut inner,
                    order,
                    ..
                } = *d;
                if let Some((asc, nulls_first)) = order {
                    values.sort_by(|a, b| compare_distinct_order(a, b, asc, nulls_first));
                    for v in &values {
                        inner.update(v)?;
                    }
                }
                inner.finalize()?
            }
            Self::BoolAnd(b) | Self::BoolOr(b) => b.map(Value::Bool).unwrap_or(Value::Null),
            Self::Bits { value, .. } => value.map_or(Value::Null, Value::Int64),
            Self::Percentile(p) => p.finish()?,
            Self::Mode(m) => m.finish(),
            Self::ArrayAgg { values, .. } if values.is_empty() => Value::Null,
            Self::ArrayAgg { values, .. } => Value::array(values)?,
            Self::JsonAgg(items) => {
                if items.is_empty() {
                    Value::Null
                } else {
                    Value::jsonb(serde_json::Value::Array(items))?
                }
            }
            Self::JsonObjectAgg { map } => {
                if map.is_empty() {
                    Value::Null
                } else {
                    Value::jsonb(serde_json::Value::Object(map))?
                }
            }
            Self::StringAgg {
                buf,
                skip,
                is_bytea,
                ..
            } => match buf {
                None => Value::Null,
                Some(mut bytes) => {
                    bytes.drain(..skip);
                    if is_bytea == Some(true) {
                        Value::Bytea(bytes)
                    } else {
                        let text = String::from_utf8(bytes)
                            .map_err(|_| SqlError::internal("string_agg produced invalid UTF-8"))?;
                        Value::Text(text)
                    }
                }
            },
        })
    }

    /// Non-consuming finalize for evaluating `HAVING` before projecting passing groups.
    pub fn finalize_ref(&self) -> SqlResult<Value> {
        Ok(match self {
            Self::CountStar(c) | Self::Count { count: c, .. } => Value::Int64(*c),
            Self::Sum(total) => total.sum()?,
            Self::Avg(total) => total.avg()?,
            Self::Min(v) | Self::Max(v) => v.clone().unwrap_or(Value::Null),
            Self::Distinct(d) => {
                if let Some((asc, nulls_first)) = d.order {
                    let mut sorted = d.values.clone();
                    sorted.sort_by(|a, b| compare_distinct_order(a, b, asc, nulls_first));
                    let mut copy = d.inner.clone();
                    for v in &sorted {
                        copy.update(v)?;
                    }
                    copy.finalize()?
                } else {
                    d.inner.finalize_ref()?
                }
            }
            Self::BoolAnd(b) | Self::BoolOr(b) => b.map(Value::Bool).unwrap_or(Value::Null),
            Self::Bits { value, .. } => value.map_or(Value::Null, Value::Int64),
            Self::Percentile(p) => (**p).clone().finish()?,
            Self::Mode(m) => (**m).clone().finish(),
            Self::ArrayAgg { values, .. } if values.is_empty() => Value::Null,
            Self::ArrayAgg { values, .. } => Value::array(values.clone())?,
            Self::JsonAgg(items) => {
                if items.is_empty() {
                    Value::Null
                } else {
                    Value::jsonb(serde_json::Value::Array(items.clone()))?
                }
            }
            Self::JsonObjectAgg { map } => {
                if map.is_empty() {
                    Value::Null
                } else {
                    Value::jsonb(serde_json::Value::Object(map.clone()))?
                }
            }
            Self::StringAgg {
                buf,
                skip,
                is_bytea,
                ..
            } => match buf {
                None => Value::Null,
                Some(bytes) => {
                    let slice = &bytes[*skip..];
                    if *is_bytea == Some(true) {
                        Value::Bytea(slice.to_vec())
                    } else {
                        let text = std::str::from_utf8(slice)
                            .map_err(|_| SqlError::internal("string_agg produced invalid UTF-8"))?;
                        Value::Text(text.to_string())
                    }
                }
            },
        })
    }
}

fn add_bits(op: BinaryOp, value: &mut Option<i64>, n: i64) {
    *value = Some(match (op, *value) {
        (_, None) => n,
        (BinaryOp::BitAnd, Some(v)) => v & n,
        (BinaryOp::BitOr, Some(v)) => v | n,
        (_, Some(v)) => v ^ n,
    });
}

/// The state of `mode() WITHIN GROUP (ORDER BY ...)`. Gets its values in order.
#[derive(Debug, Clone, Default)]
pub struct Mode {
    cur: Option<(Value, usize)>,
    best: Option<(Value, usize)>,
}

impl Mode {
    fn add(&mut self, val: &Value) {
        if val.is_null() {
            return;
        }
        let same = self
            .cur
            .as_ref()
            .is_some_and(|(v, _)| v.cmp_sql(val) == Some(std::cmp::Ordering::Equal));
        if same {
            self.cur.as_mut().unwrap().1 += 1;
        } else {
            self.flush_run();
            self.cur = Some((val.clone(), 1));
        }
    }

    fn flush_run(&mut self) {
        if let Some((val, count)) = self.cur.take()
            && self.best.as_ref().is_none_or(|(_, best)| count > *best)
        {
            self.best = Some((val, count));
        }
    }

    fn finish(mut self) -> Value {
        self.flush_run();
        self.best.map_or(Value::Null, |(v, _)| v)
    }
}

/// Heap bytes owned by a `Value` across all heap-allocated variants (`Text`, `Bytea`, `Numeric`,
/// `Vector`, `Jsonb`, `Array`, `Row`, `TsVector`, `TsQuery`, `Spatial`).
#[inline]
fn value_heap_bytes(val: &Value) -> usize {
    crate::memory::estimate_value_bytes(val).saturating_sub(std::mem::size_of::<Value>())
}

/// The state of `percentile_cont` and `percentile_disc`.
///
/// Fed in sorted order by the general path (`sorted == true`), or unsorted by the streaming path
/// (`sorted == false`, using O(N) `select_nth_unstable_by` on compact `f64`/`i64` buffers).
#[derive(Debug, Clone)]
pub struct Percentile {
    /// Between two values, take one in between.
    is_continuous: bool,
    /// `true` for `ASC`, `false` for `DESC`. Only used when `sorted == false`.
    asc: bool,
    /// `true` when input values arrived already sorted.
    sorted: bool,
    fraction: Value,
    floats: Vec<f64>,
    ints: Vec<i64>,
    values: Vec<Value>,
    /// Heap bytes owned by `Value::Text`/`Value::Bytea` inside `values`, maintained in O(1).
    values_heap_bytes: usize,
}

fn cmp_pg_f64(a: f64, b: f64) -> std::cmp::Ordering {
    match (a.is_nan(), b.is_nan()) {
        (true, true) => std::cmp::Ordering::Equal,
        (true, false) => std::cmp::Ordering::Greater,
        (false, true) => std::cmp::Ordering::Less,
        (false, false) => a.partial_cmp(&b).unwrap_or(std::cmp::Ordering::Equal),
    }
}

fn compare_distinct_order(
    a: &Value,
    b: &Value,
    asc: bool,
    nulls_first: Option<bool>,
) -> std::cmp::Ordering {
    let nf = nulls_first.unwrap_or(!asc);
    match (a.is_null(), b.is_null()) {
        (true, true) => std::cmp::Ordering::Equal,
        (true, false) => {
            if nf {
                std::cmp::Ordering::Less
            } else {
                std::cmp::Ordering::Greater
            }
        }
        (false, true) => {
            if nf {
                std::cmp::Ordering::Greater
            } else {
                std::cmp::Ordering::Less
            }
        }
        (false, false) => {
            let o = a.cmp_sql(b).unwrap_or(std::cmp::Ordering::Equal);
            if asc { o } else { o.reverse() }
        }
    }
}

impl Percentile {
    fn new(is_continuous: bool) -> Self {
        Self {
            is_continuous,
            asc: true,
            sorted: true,
            fraction: Value::Null,
            floats: Vec::new(),
            ints: Vec::new(),
            values: Vec::new(),
            values_heap_bytes: 0,
        }
    }

    pub fn allocated_bytes(&self) -> usize {
        self.floats.capacity() * std::mem::size_of::<f64>()
            + self.ints.capacity() * std::mem::size_of::<i64>()
            + self.values.capacity() * std::mem::size_of::<Value>()
            + self.values_heap_bytes
    }

    fn push_value(&mut self, val: Value) {
        self.values_heap_bytes += value_heap_bytes(&val);
        self.values.push(val);
    }

    fn len(&self) -> usize {
        self.floats.len() + self.ints.len() + self.values.len()
    }

    fn is_empty(&self) -> bool {
        self.len() == 0
    }

    fn promote_to_values(&mut self) {
        if !self.floats.is_empty() {
            self.values
                .extend(self.floats.drain(..).map(Value::Float64));
        }
        if !self.ints.is_empty() {
            self.values.extend(self.ints.drain(..).map(Value::Int64));
        }
    }

    fn add(&mut self, val: &Value) -> SqlResult<()> {
        if val.is_null() {
            return Ok(());
        }
        if self.is_continuous {
            if self.values.is_empty() {
                match val {
                    Value::Int64(n) => {
                        self.floats.push(*n as f64);
                        return Ok(());
                    }
                    Value::Float64(f) => {
                        self.floats.push(*f);
                        return Ok(());
                    }
                    Value::Numeric(n) => {
                        let f = n.to_f64();
                        if n.is_finite() && (f.is_infinite() || (f == 0.0 && !n.is_zero())) {
                            return Err(SqlError::out_of_range("double precision"));
                        }
                        self.floats.push(f);
                        return Ok(());
                    }
                    Value::Interval(_) => {
                        self.promote_to_values();
                        self.push_value(val.clone());
                        return Ok(());
                    }
                    other => match other.cast_to(&DataType::Float8)? {
                        Value::Float64(f) => {
                            self.floats.push(f);
                            return Ok(());
                        }
                        v => {
                            self.promote_to_values();
                            self.push_value(v);
                            return Ok(());
                        }
                    },
                }
            }
            let v = match val {
                Value::Interval(_) => val.clone(),
                v => v.cast_to(&DataType::Float8)?,
            };
            self.push_value(v);
            return Ok(());
        }
        if self.values.is_empty()
            && let Value::Int64(n) = val
        {
            self.ints.push(*n);
            return Ok(());
        }
        if !self.ints.is_empty() {
            self.promote_to_values();
        }
        self.push_value(val.clone());
        Ok(())
    }

    fn merge(&mut self, mut other: Self) {
        if other.is_empty() {
            return;
        }
        if self.is_empty() {
            self.floats = other.floats;
            self.ints = other.ints;
            self.values = other.values;
            self.values_heap_bytes = other.values_heap_bytes;
            self.sorted = false;
            return;
        }
        self.sorted = false;
        if !self.values.is_empty() || !other.values.is_empty() {
            self.promote_to_values();
            other.promote_to_values();
            self.values_heap_bytes += other.values_heap_bytes;
            self.values.extend(other.values);
        } else if !self.floats.is_empty() || !other.floats.is_empty() {
            self.floats.extend(other.floats);
        } else {
            self.ints.extend(other.ints);
        }
    }

    fn sort_all(&mut self) {
        if self.sorted {
            return;
        }
        let asc = self.asc;
        if !self.floats.is_empty() {
            self.floats.sort_unstable_by(|a, b| {
                let o = cmp_pg_f64(*a, *b);
                if asc { o } else { o.reverse() }
            });
        }
        if !self.ints.is_empty() {
            if asc {
                self.ints.sort_unstable();
            } else {
                self.ints.sort_unstable_by(|a, b| b.cmp(a));
            }
        }
        if !self.values.is_empty() {
            self.values.sort_unstable_by(|a, b| {
                let o = a.cmp_sql(b).unwrap_or(std::cmp::Ordering::Equal);
                if asc { o } else { o.reverse() }
            });
        }
        self.sorted = true;
    }

    fn finish(mut self) -> SqlResult<Value> {
        let fraction = std::mem::replace(&mut self.fraction, Value::Null);
        self.at(&fraction)
    }

    fn at(&mut self, fraction: &Value) -> SqlResult<Value> {
        let f = match fraction {
            Value::Array(_) if self.is_empty() => return Ok(Value::Null),
            Value::Array(items) => {
                // Multiple fractions: sort once, then index in O(1) each.
                self.sort_all();
                let items: SqlResult<Vec<Value>> = items.iter().map(|f| self.at(f)).collect();
                return Value::array(items?);
            }
            f => match f.as_f64()? {
                Some(f) => f,
                None => return Ok(Value::Null),
            },
        };
        if !(0.0..=1.0).contains(&f) {
            // Six digits, as `%g` of C.
            let shown = format!("{f:.5e}").parse().unwrap_or(f);
            let shown = Value::Float64(shown).to_pg_text();
            let message = format!("percentile value {shown} is not between 0 and 1");
            return Err(SqlError::Pg {
                code: "22003",
                message,
            });
        }
        let len = self.len();
        let Some(last) = len.checked_sub(1) else {
            return Ok(Value::Null);
        };
        let asc = self.asc;
        if !self.is_continuous {
            let row = (f * len as f64).ceil() as usize;
            let idx = row.saturating_sub(1).min(last);
            if !self.ints.is_empty() {
                let v = if self.sorted {
                    self.ints[idx]
                } else {
                    *self
                        .ints
                        .select_nth_unstable_by(idx, |a, b| if asc { a.cmp(b) } else { b.cmp(a) })
                        .1
                };
                return Ok(Value::Int64(v));
            }
            if !self.sorted {
                self.values.select_nth_unstable_by(idx, |a, b| {
                    let o = a.cmp_sql(b).unwrap_or(std::cmp::Ordering::Equal);
                    if asc { o } else { o.reverse() }
                });
            }
            return Ok(self.values[idx].clone());
        }
        let place = f * last as f64;
        let low = place.floor() as usize;
        let high = (place.ceil() as usize).min(last);
        let rest = place - low as f64;
        if !self.floats.is_empty() {
            let (a, b) = if self.sorted {
                (self.floats[low], self.floats[high])
            } else {
                let cmp = |x: &f64, y: &f64| {
                    let o = cmp_pg_f64(*x, *y);
                    if asc { o } else { o.reverse() }
                };
                let (_, pivot, right) = self.floats.select_nth_unstable_by(low, cmp);
                let a = *pivot;
                let b = if high == low {
                    a
                } else {
                    *right.iter().min_by(|x, y| cmp(x, y)).unwrap()
                };
                (a, b)
            };
            return Ok(Value::Float64(if low == high {
                a
            } else {
                a + rest * (b - a)
            }));
        }
        if !self.sorted {
            self.sort_all();
        }
        Ok(match (&self.values[low], &self.values[high]) {
            (v, _) if low == high => v.clone(),
            (Value::Float64(a), Value::Float64(b)) => Value::Float64(a + rest * (b - a)),
            (Value::Interval(a), Value::Interval(b)) => {
                Value::Interval(b.sub(*a)?.scale(rest)?.add(*a)?)
            }
            _ => return Err(SqlError::internal("percentile_cont of an unexpected type")),
        })
    }
}

/// Append `value` to the state of a `string_agg` (for both `text` and `bytea`).
fn add_bytes(
    buf: &mut Option<Vec<u8>>,
    skip: &mut usize,
    separator: &[u8],
    value: &[u8],
) -> SqlResult<()> {
    let buf = buf.get_or_insert_with(|| {
        *skip = separator.len();
        Vec::new()
    });
    let added = separator.len().saturating_add(value.len());
    // The first separator is not part of the result.
    check_text_size(buf.len().saturating_add(added) - *skip)?;
    buf.extend_from_slice(separator);
    buf.extend_from_slice(value);
    Ok(())
}

/// ARM64 NEON SIMD vectorized `f64` sum (4-wide dual-accumulator unrolled, portable fallback elsewhere).
#[inline]
pub fn simd_sum_f64_slice(data: &[f64]) -> f64 {
    #[cfg(target_arch = "aarch64")]
    {
        use std::arch::aarch64::{vaddq_f64, vdupq_n_f64, vgetq_lane_f64, vld1q_f64};
        let n = data.len();
        let mut i = 0usize;
        unsafe {
            let mut acc0 = vdupq_n_f64(0.0);
            let mut acc1 = vdupq_n_f64(0.0);
            while i + 4 <= n {
                let v0 = vld1q_f64(data.as_ptr().add(i));
                let v1 = vld1q_f64(data.as_ptr().add(i + 2));
                acc0 = vaddq_f64(acc0, v0);
                acc1 = vaddq_f64(acc1, v1);
                i += 4;
            }
            let acc = vaddq_f64(acc0, acc1);
            let mut sum = vgetq_lane_f64::<0>(acc) + vgetq_lane_f64::<1>(acc);
            while i < n {
                sum += data[i];
                i += 1;
            }
            sum
        }
    }
    #[cfg(not(target_arch = "aarch64"))]
    {
        data.iter().sum()
    }
}
