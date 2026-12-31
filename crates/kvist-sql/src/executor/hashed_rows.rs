//! Rows of a table in memory, to look them up by a key, and how much memory they may take.
//!
//! They are made once and only read after that, so several threads can share them.

use std::collections::{HashMap, HashSet};
use std::sync::atomic::{AtomicUsize, Ordering::Relaxed};

use foldhash::fast::RandomState as FastHasher;

use super::*;

pub(super) type FastMap<K, V> = HashMap<K, V, FastHasher>;
pub(super) type FastSet<K> = HashSet<K, FastHasher>;

pub(super) fn new_fast_map<K, V>(cap: usize) -> FastMap<K, V> {
    HashMap::with_capacity_and_hasher(cap, FastHasher::default())
}

pub(super) fn new_fast_set<K>(cap: usize) -> FastSet<K> {
    HashSet::with_capacity_and_hasher(cap, FastHasher::default())
}

/// Estimated bucket-array size of a hashbrown-backed `HashMap`.
pub(super) fn map_bytes<K, V, S>(map: &HashMap<K, V, S>) -> usize {
    (map.capacity() + map.capacity() / 7) * (size_of::<(K, V)>() + 1)
}

/// Estimated bucket-array size of a hashbrown-backed `HashSet`.
pub(super) fn set_bytes<K, S>(set: &HashSet<K, S>) -> usize {
    (set.capacity() + set.capacity() / 7) * (size_of::<K>() + 1)
}

/// What the hash tables of joins may take.
#[doc(hidden)]
pub struct JoinMemory {
    pub per_query: AtomicUsize,
    pub per_server: AtomicUsize,
    /// What they take now.
    pub used: AtomicUsize,
}

/// Only tests change the limits.
#[doc(hidden)]
pub static JOIN_MEMORY: JoinMemory = JoinMemory {
    per_query: AtomicUsize::new(64 << 20),
    per_server: AtomicUsize::new(256 << 20),
    used: AtomicUsize::new(0),
};

/// How many bytes to count at once.
pub(super) const COUNTED_BYTES: usize = 16 * 1024;

/// About what the allocator adds to a value.
pub(super) const PER_ALLOCATION: usize = 16;

/// The memory that the hash tables of one query hold. It counts until this is dropped.
pub(super) struct Held {
    bytes: AtomicUsize,
    budget: Option<Arc<crate::memory::QueryMemoryBudget>>,
}

impl Default for Held {
    fn default() -> Self {
        Self {
            bytes: AtomicUsize::new(0),
            budget: crate::memory::is_tracking_active()
                .then(crate::memory::current_query)
                .flatten(),
        }
    }
}

impl Held {
    /// Returns whether that is still within the limits. Checks `per_query` and `per_server` first,
    /// then speculatively reserves from `work_mem` without counting OOM/shed metrics on fallback.
    pub(super) fn add(&self, bytes: usize) -> bool {
        if bytes == 0 {
            return true;
        }
        let per_query = JOIN_MEMORY.per_query.load(Relaxed);
        let per_server = JOIN_MEMORY.per_server.load(Relaxed);
        if bytes > per_query || bytes > per_server {
            return false;
        }
        let own = self.bytes.fetch_add(bytes, Relaxed) + bytes;
        let all = JOIN_MEMORY.used.fetch_add(bytes, Relaxed) + bytes;
        if own > per_query || all > per_server {
            self.bytes.fetch_sub(bytes, Relaxed);
            JOIN_MEMORY.used.fetch_sub(bytes, Relaxed);
            return false;
        }
        if let Some(ref budget) = self.budget
            && !budget.try_reserve_direct_no_oom(bytes as u64)
        {
            self.bytes.fetch_sub(bytes, Relaxed);
            JOIN_MEMORY.used.fetch_sub(bytes, Relaxed);
            return false;
        }
        true
    }

    /// Maximum additional bytes this query can reserve right now under `per_query`, `per_server`,
    /// and any active `QueryMemoryBudget`.
    pub(super) fn available(&self) -> usize {
        let own = JOIN_MEMORY
            .per_query
            .load(Relaxed)
            .saturating_sub(self.now());
        let srv = JOIN_MEMORY
            .per_server
            .load(Relaxed)
            .saturating_sub(JOIN_MEMORY.used.load(Relaxed));
        let mut avail = own.min(srv);
        if let Some(ref budget) = self.budget {
            let lim = budget.work_mem_bytes();
            if lim > 0 {
                let rem = lim.saturating_sub(budget.used_bytes());
                avail = avail.min(usize::try_from(rem).unwrap_or(usize::MAX));
            }
        }
        avail
    }

    /// What it holds now.
    pub(super) fn now(&self) -> usize {
        self.bytes.load(Relaxed)
    }

    pub(super) fn free(&self, bytes: usize) {
        if bytes == 0 {
            return;
        }
        self.bytes.fetch_sub(bytes, Relaxed);
        JOIN_MEMORY.used.fetch_sub(bytes, Relaxed);
        if let Some(ref budget) = self.budget {
            budget.release_direct(bytes as u64);
        }
    }
}

impl Drop for Held {
    fn drop(&mut self) {
        let held = *self.bytes.get_mut();
        JOIN_MEMORY.used.fetch_sub(held, Relaxed);
        if let Some(ref budget) = self.budget {
            budget.release_direct(held as u64);
        }
    }
}

/// What a value has allocated. `None` for types whose size is not known here.
pub(super) fn allocated(value: &Value) -> Option<usize> {
    fn json(value: &serde_json::Value) -> usize {
        use serde_json::Value::*;
        const ITEM: usize = size_of::<serde_json::Value>();
        match value {
            Null | Bool(_) | Number(_) => 0,
            String(s) => s.capacity() + PER_ALLOCATION,
            Array(items) => {
                items.capacity() * ITEM + PER_ALLOCATION + items.iter().map(json).sum::<usize>()
            }
            Object(map) => (map.iter())
                .map(|(k, v)| k.capacity() + size_of::<std::string::String>() + ITEM + json(v))
                .map(|bytes| bytes + 2 * PER_ALLOCATION)
                .sum(),
        }
    }
    Some(match value {
        Value::Text(s) => s.capacity() + PER_ALLOCATION,
        Value::Bytea(b) => b.capacity() + PER_ALLOCATION,
        Value::Numeric(n) => 2 * n.digits.capacity() + PER_ALLOCATION,
        Value::Vector(v) => 4 * v.capacity() + PER_ALLOCATION,
        Value::Jsonb(v) => json(v),
        Value::Array(items) => {
            let own = items.capacity() * size_of::<Value>() + PER_ALLOCATION;
            (items.iter()).try_fold(own, |sum, v| Some(sum + allocated(v)?))?
        }
        Value::Row(_) | Value::TsVector(_) | Value::TsQuery(_) | Value::Spatial(_) => return None,
        _ => 0,
    })
}

pub(super) const NONE: u32 = u32::MAX;

/// Exact `Value` variant stored inside a compact `i64` column.
#[derive(Clone, Copy, PartialEq, Eq)]
pub(super) enum CompactIntKind {
    Int64,
    Timestamp,
    LocalTimestamp,
}

impl CompactIntKind {
    pub(super) fn of_type(dt: &DataType) -> Option<Self> {
        match dt {
            DataType::Int2 | DataType::Int4 | DataType::Int8 | DataType::Oid => Some(Self::Int64),
            DataType::Timestamptz => Some(Self::Timestamp),
            DataType::Timestamp => Some(Self::LocalTimestamp),
            _ => None,
        }
    }

    #[inline]
    pub(super) fn extract(self, value: &Value) -> Option<Option<i64>> {
        match (self, value) {
            (_, Value::Null) => Some(None),
            (Self::Int64, Value::Int64(n))
            | (Self::Timestamp, Value::Timestamp(n))
            | (Self::LocalTimestamp, Value::LocalTimestamp(n)) => Some(Some(*n)),
            _ => None,
        }
    }

    #[inline]
    pub(super) fn value(self, n: i64) -> Value {
        match self {
            Self::Int64 => Value::Int64(n),
            Self::Timestamp => Value::Timestamp(n),
            Self::LocalTimestamp => Value::LocalTimestamp(n),
        }
    }
}

/// Widest in-memory column representation for reserving & allocating merged [`HashedCol`]s.
#[derive(Clone, Copy, PartialEq, Eq)]
pub(super) enum ColKind {
    Int32,
    Int64(CompactIntKind),
    Values,
}

impl ColKind {
    pub(super) fn of_type(dt: &DataType) -> Self {
        match dt {
            DataType::Int2 | DataType::Int4 => Self::Int32,
            _ => match CompactIntKind::of_type(dt) {
                Some(kind) => Self::Int64(kind),
                None => Self::Values,
            },
        }
    }

    pub(super) fn widen(self, other: Self) -> Self {
        match (self, other) {
            (Self::Int32, Self::Int32) => Self::Int32,
            (Self::Int32, Self::Int64(CompactIntKind::Int64))
            | (Self::Int64(CompactIntKind::Int64), Self::Int32) => {
                Self::Int64(CompactIntKind::Int64)
            }
            (Self::Int64(a), Self::Int64(b)) if a == b => Self::Int64(a),
            _ => Self::Values,
        }
    }

    pub(super) fn row_bytes(self) -> usize {
        match self {
            Self::Int32 => size_of::<i32>(),
            Self::Int64(_) => size_of::<i64>(),
            Self::Values => size_of::<Value>(),
        }
    }
}

/// Column storage inside [`HashedRows`]: compact 4-byte (`INT2`/`INT4`) or 8-byte integers and
/// timestamps when possible, promoting cleanly on out-of-range or unexpected stored value kinds.
pub(super) enum HashedCol {
    /// Column omitted because it was only used to build the join hash index.
    Empty,
    /// Compact 4-byte integer storage (`INT2`/`INT4`) with an optional 1-bit null bitmap.
    Int32s { data: Vec<i32>, nulls: Vec<u64> },
    /// Compact 8-byte integer/timestamp storage with an optional 1-bit null bitmap.
    Ints {
        kind: CompactIntKind,
        data: Vec<i64>,
        nulls: Vec<u64>,
    },
    /// General `Value` storage.
    Values(Vec<Value>),
}

impl HashedCol {
    pub(super) fn new(dt: &DataType, cap: usize) -> Self {
        Self::with_kind(ColKind::of_type(dt), cap)
    }

    pub(super) fn with_kind(kind: ColKind, cap: usize) -> Self {
        match kind {
            ColKind::Int32 => Self::Int32s {
                data: Vec::with_capacity(cap),
                nulls: Vec::new(),
            },
            ColKind::Int64(kind) => Self::Ints {
                kind,
                data: Vec::with_capacity(cap),
                nulls: Vec::new(),
            },
            ColKind::Values => Self::Values(Vec::with_capacity(cap)),
        }
    }

    pub(super) fn col_kind(&self, dt: &DataType) -> ColKind {
        match self {
            Self::Int32s { .. } => ColKind::Int32,
            Self::Ints { kind, .. } => ColKind::Int64(*kind),
            Self::Values(_) => ColKind::Values,
            Self::Empty => ColKind::of_type(dt),
        }
    }

    pub(super) fn has_nulls(&self) -> bool {
        match self {
            Self::Int32s { nulls, .. } | Self::Ints { nulls, .. } => !nulls.is_empty(),
            Self::Values(_) | Self::Empty => false,
        }
    }

    /// Bytes per row for the pre-scan memory bound (excluding heap allocations).
    pub(super) fn row_bytes(dt: &DataType) -> usize {
        ColKind::of_type(dt).row_bytes()
    }

    #[inline]
    pub(super) fn len(&self) -> usize {
        match self {
            Self::Empty => 0,
            Self::Int32s { data, .. } => data.len(),
            Self::Ints { data, .. } => data.len(),
            Self::Values(v) => v.len(),
        }
    }

    #[inline]
    pub(super) fn mem_bytes(&self) -> usize {
        match self {
            Self::Empty => 0,
            Self::Int32s { data, nulls } => {
                data.capacity() * size_of::<i32>() + nulls.capacity() * size_of::<u64>()
            }
            Self::Ints { data, nulls, .. } => {
                data.capacity() * size_of::<i64>() + nulls.capacity() * size_of::<u64>()
            }
            Self::Values(v) => v.capacity() * size_of::<Value>(),
        }
    }

    /// Push a value, promoting `Int32s -> Ints -> Values` if an out-of-range or unexpected variant
    /// is stored. Returns the heap bytes allocated by `value`, or `None` if its size is unknown.
    pub(super) fn push(&mut self, value: Value) -> Option<usize> {
        match self {
            Self::Int32s { data, nulls } => match value {
                Value::Null => {
                    let idx = data.len();
                    data.push(0);
                    let word = idx >> 6;
                    if nulls.len() <= word {
                        nulls.resize(word + 1, 0);
                    }
                    nulls[word] |= 1u64 << (idx & 63);
                    Some(0)
                }
                Value::Int64(n) => {
                    if let Ok(n32) = i32::try_from(n) {
                        let idx = data.len();
                        data.push(n32);
                        if !nulls.is_empty() && (idx >> 6) >= nulls.len() {
                            nulls.push(0);
                        }
                        Some(0)
                    } else {
                        self.promote_int32_to_int64();
                        self.push(Value::Int64(n))
                    }
                }
                other => {
                    self.promote_to_values();
                    self.push(other)
                }
            },
            Self::Ints { kind, data, nulls } => {
                if let Some(opt) = kind.extract(&value) {
                    let idx = data.len();
                    match opt {
                        Some(n) => {
                            data.push(n);
                            if !nulls.is_empty() && (idx >> 6) >= nulls.len() {
                                nulls.push(0);
                            }
                        }
                        None => {
                            data.push(0);
                            let word = idx >> 6;
                            if nulls.len() <= word {
                                nulls.resize(word + 1, 0);
                            }
                            nulls[word] |= 1u64 << (idx & 63);
                        }
                    }
                    Some(0)
                } else {
                    self.promote_to_values();
                    self.push(value)
                }
            }
            Self::Values(v) => {
                let bytes = allocated(&value)?;
                v.push(value);
                Some(bytes)
            }
            Self::Empty => Some(0),
        }
    }

    #[cold]
    fn promote_int32_to_int64(&mut self) {
        if !matches!(self, Self::Int32s { .. }) {
            return;
        }
        if let Self::Int32s { data, nulls } = std::mem::replace(self, Self::Empty) {
            let wide: Vec<i64> = data.into_iter().map(i64::from).collect();
            *self = Self::Ints {
                kind: CompactIntKind::Int64,
                data: wide,
                nulls,
            };
        }
    }

    #[cold]
    fn promote_to_values(&mut self) {
        match self {
            Self::Int32s { .. } => {
                if let Self::Int32s { data, nulls } = std::mem::replace(self, Self::Empty) {
                    let mut values = Vec::with_capacity(data.len());
                    for (i, n) in data.into_iter().enumerate() {
                        let is_null = !nulls.is_empty() && ((nulls[i >> 6] >> (i & 63)) & 1 != 0);
                        values.push(if is_null {
                            Value::Null
                        } else {
                            Value::Int64(i64::from(n))
                        });
                    }
                    *self = Self::Values(values);
                }
            }
            Self::Ints { .. } => {
                if let Self::Ints { kind, data, nulls } = std::mem::replace(self, Self::Empty) {
                    let mut values = Vec::with_capacity(data.len());
                    for (i, n) in data.into_iter().enumerate() {
                        let is_null = !nulls.is_empty() && ((nulls[i >> 6] >> (i & 63)) & 1 != 0);
                        values.push(if is_null { Value::Null } else { kind.value(n) });
                    }
                    *self = Self::Values(values);
                }
            }
            Self::Values(_) | Self::Empty => {}
        }
    }

    /// Append all rows from `other`, promoting to a wider representation if needed.
    pub(super) fn extend_from(&mut self, mut other: Self) {
        if other.len() == 0 {
            return;
        }
        match (&*self, &other) {
            (Self::Int32s { .. }, Self::Int32s { .. }) => {}
            (
                Self::Int32s { .. },
                Self::Ints {
                    kind: CompactIntKind::Int64,
                    ..
                },
            ) => {
                self.promote_int32_to_int64();
            }
            (
                Self::Ints {
                    kind: CompactIntKind::Int64,
                    ..
                },
                Self::Int32s { .. },
            ) => {
                other.promote_int32_to_int64();
            }
            (Self::Ints { kind: a, .. }, Self::Ints { kind: b, .. }) if a == b => {}
            (Self::Values(_), Self::Values(_)) => {}
            (Self::Empty, _) => {
                *self = other;
                return;
            }
            _ => {
                self.promote_to_values();
                other.promote_to_values();
            }
        }
        fn extend_nulls(
            dst_nulls: &mut Vec<u64>,
            src_nulls: &[u64],
            offset: usize,
            src_len: usize,
        ) {
            if !src_nulls.is_empty() || !dst_nulls.is_empty() {
                let words = (offset + src_len).div_ceil(64);
                dst_nulls.resize(words, 0);
                if !src_nulls.is_empty() {
                    for i in 0..src_len {
                        if (src_nulls[i >> 6] >> (i & 63)) & 1 != 0 {
                            let idx = offset + i;
                            dst_nulls[idx >> 6] |= 1u64 << (idx & 63);
                        }
                    }
                }
            }
        }
        match (self, other) {
            (
                Self::Int32s {
                    data: dst,
                    nulls: dst_nulls,
                },
                Self::Int32s {
                    data: src,
                    nulls: src_nulls,
                },
            ) => {
                let offset = dst.len();
                let src_len = src.len();
                dst.extend(src);
                extend_nulls(dst_nulls, &src_nulls, offset, src_len);
            }
            (
                Self::Ints {
                    data: dst,
                    nulls: dst_nulls,
                    ..
                },
                Self::Ints {
                    data: src,
                    nulls: src_nulls,
                    ..
                },
            ) => {
                let offset = dst.len();
                let src_len = src.len();
                dst.extend(src);
                extend_nulls(dst_nulls, &src_nulls, offset, src_len);
            }
            (Self::Values(dst), Self::Values(src)) => dst.extend(src),
            _ => {}
        }
    }

    #[inline]
    pub(super) fn get(&self, row: u32) -> Value {
        let i = row as usize;
        match self {
            Self::Int32s { data, nulls } => {
                if !nulls.is_empty() && ((nulls[i >> 6] >> (i & 63)) & 1 != 0) {
                    Value::Null
                } else {
                    Value::Int64(i64::from(data[i]))
                }
            }
            Self::Ints { kind, data, nulls } => {
                if !nulls.is_empty() && ((nulls[i >> 6] >> (i & 63)) & 1 != 0) {
                    Value::Null
                } else {
                    kind.value(data[i])
                }
            }
            Self::Values(v) => v[i].clone(),
            Self::Empty => {
                debug_assert!(false, "read omitted join-key column");
                Value::Null
            }
        }
    }

    #[inline]
    pub(super) fn copy_to(&self, row: u32, dst: &mut Value) {
        let i = row as usize;
        match self {
            Self::Int32s { data, nulls } => {
                *dst = if !nulls.is_empty() && ((nulls[i >> 6] >> (i & 63)) & 1 != 0) {
                    Value::Null
                } else {
                    Value::Int64(i64::from(data[i]))
                };
            }
            Self::Ints { kind, data, nulls } => {
                *dst = if !nulls.is_empty() && ((nulls[i >> 6] >> (i & 63)) & 1 != 0) {
                    Value::Null
                } else {
                    kind.value(data[i])
                };
            }
            Self::Values(v) => dst.clone_from(&v[i]),
            Self::Empty => {
                debug_assert!(false, "read omitted join-key column");
                *dst = Value::Null;
            }
        }
    }
}

/// Key type for [`HashedRows::first`]. Typed only when there is a single join key whose sides
/// share the exact same key kind (`Int2/4`, `Int8/Oid`, `Text`, or `Uuid`).
#[derive(Clone, Copy)]
pub(super) enum HashedKeyKind {
    Int32(usize),
    Int(usize),
    Text(usize),
    Uuid(usize),
    Any,
}

impl HashedKeyKind {
    pub(super) fn of(keys: &[(usize, JoinKeys)], col_types: &[DataType]) -> Self {
        match keys {
            [(col, _)] => match col_types[*col] {
                DataType::Int2 | DataType::Int4 => Self::Int32(*col),
                DataType::Int8 | DataType::Oid => Self::Int(*col),
                DataType::Text => Self::Text(*col),
                DataType::Uuid => Self::Uuid(*col),
                _ => Self::Any,
            },
            _ => Self::Any,
        }
    }

    /// Column index for single-column typed keys.
    pub(super) fn key_col(self) -> Option<usize> {
        match self {
            Self::Int32(c) | Self::Int(c) | Self::Text(c) | Self::Uuid(c) => Some(c),
            Self::Any => None,
        }
    }

    /// Bytes per hash table slot (for pre-scan bound and capacity reservation).
    pub(super) fn slot_bytes(self) -> usize {
        match self {
            Self::Int32(_) => size_of::<(i32, u32)>() + 1,
            Self::Int(_) => size_of::<(i64, u32)>() + 1,
            Self::Text(_) => size_of::<(String, u32)>() + 1,
            Self::Uuid(_) => size_of::<([u8; 16], u32)>() + 1,
            Self::Any => size_of::<(HashableValue, u32)>() + 1,
        }
    }

    /// Estimated bucket-array size in bytes for `rows` distinct keys.
    pub(super) fn est_index_bytes(self, rows: u64) -> u64 {
        if rows == 0 {
            return 0;
        }
        rows.saturating_add(rows / 7)
            .saturating_add(1)
            .checked_next_power_of_two()
            .unwrap_or(u64::MAX)
            .saturating_mul(self.slot_bytes() as u64)
    }
}

/// Hash index from join key to the first matching row in [`HashedRows`].
pub(super) enum HashedIndex {
    Int32s(FastMap<i32, u32>),
    Ints(FastMap<i64, u32>),
    Texts(FastMap<String, u32>),
    Uuids(FastMap<[u8; 16], u32>),
    Any(FastMap<HashableValue, u32>),
}

impl HashedIndex {
    pub(super) fn len(&self) -> usize {
        match self {
            Self::Int32s(m) => m.len(),
            Self::Ints(m) => m.len(),
            Self::Texts(m) => m.len(),
            Self::Uuids(m) => m.len(),
            Self::Any(m) => m.len(),
        }
    }

    pub(super) fn map_bytes(&self) -> usize {
        match self {
            Self::Int32s(m) => map_bytes(m),
            Self::Ints(m) => map_bytes(m),
            Self::Texts(m) => map_bytes(m),
            Self::Uuids(m) => map_bytes(m),
            Self::Any(m) => map_bytes(m),
        }
    }
}

/// The rows of a table by their key, without those that have NULL there.
pub(super) struct HashedRows {
    /// How many rows are stored.
    pub(super) len: usize,
    /// Columnar values (`cols.len() == wanted.len()`). Columns only needed for the join key are
    /// replaced with [`HashedCol::Empty`] after building `first`.
    pub(super) cols: Vec<HashedCol>,
    /// The first row with each key.
    pub(super) first: HashedIndex,
    /// For each row, the next one with the same key, or `NONE`. Empty when all keys are unique.
    pub(super) next: Vec<u32>,
    /// Heap bytes allocated by keys in `first` and values in `cols`.
    pub(super) allocated: usize,
}

impl HashedRows {
    /// How many rows there are.
    #[inline]
    pub(super) fn len(&self) -> usize {
        self.len
    }

    /// Next row with the same join key, or `NONE`.
    #[inline]
    pub(super) fn next_of(&self, row: u32) -> u32 {
        self.next.get(row as usize).copied().unwrap_or(NONE)
    }

    /// True if column `col` is retained (not omitted as a join-key-only column).
    #[inline]
    pub(super) fn has_col(&self, col: usize) -> bool {
        !matches!(self.cols[col], HashedCol::Empty)
    }

    /// Copy column `col` of `row` into `dst`.
    #[inline]
    pub(super) fn copy_value(&self, row: u32, col: usize, dst: &mut Value) {
        self.cols[col].copy_to(row, dst);
    }

    /// Read column `col` of `row` as an owned `Value`.
    #[inline]
    pub(super) fn get_value(&self, row: u32, col: usize) -> Value {
        self.cols[col].get(row)
    }

    /// Exact memory footprint counted in [`Held`] / [`JOIN_MEMORY`].
    pub(super) fn size(&self) -> usize {
        self.first.map_bytes()
            + self.next.capacity() * size_of::<u32>()
            + self.cols.iter().map(HashedCol::mem_bytes).sum::<usize>()
            + self.allocated
    }

    /// Values of key column `col` (used only when the table has few keys for index-probe checks).
    pub(super) fn key_values(&self, col: usize) -> Vec<Value> {
        if !matches!(self.cols[col], HashedCol::Empty) {
            return (0..self.len)
                .map(|i| self.cols[col].get(i as u32))
                .collect();
        }
        match &self.first {
            HashedIndex::Int32s(m) => m.keys().map(|&k| Value::Int64(i64::from(k))).collect(),
            HashedIndex::Ints(m) => m.keys().map(|&k| Value::Int64(k)).collect(),
            HashedIndex::Texts(m) => m.keys().map(|s| Value::Text(s.clone())).collect(),
            HashedIndex::Uuids(m) => m
                .keys()
                .map(|&b| Value::Uuid(uuid::Uuid::from_bytes(b)))
                .collect(),
            HashedIndex::Any(_) => Vec::new(),
        }
    }
}

/// Heap bytes of an owned `String` key stored in [`HashedIndex::Texts`].
pub(super) fn text_key_size(s: &String) -> usize {
    s.capacity() + PER_ALLOCATION
}

/// What a key has allocated.
pub(super) fn key_size(key: &HashableValue) -> usize {
    match key {
        HashableValue::Text(s) => s.capacity() + PER_ALLOCATION,
        HashableValue::Bytes(b) => b.capacity() + PER_ALLOCATION,
        HashableValue::List(items) => {
            let own = items.capacity() * size_of::<HashableValue>() + PER_ALLOCATION;
            own + items.iter().map(key_size).sum::<usize>()
        }
        _ => 0,
    }
}
