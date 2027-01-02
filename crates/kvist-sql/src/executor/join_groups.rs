//! Aggregates and `GROUP BY` over a large join, without making the joined rows.
//!
//! The usual way joins all rows first and groups them after that, on one core. Here, the threads that
//! read the largest table look up its matches in hash tables of the others, and add them to the groups
//! right away. Each part of the table has its own groups, which are put together at the end in the order
//! of the table. So the result does not depend on which thread was faster.
//!
//! The usual way takes over whenever something is uncertain or fails, or takes too much memory.

use std::sync::atomic::{AtomicUsize, Ordering::Relaxed};

use foldhash::fast::RandomState as GroupHasher;

type GroupMap<K, V> = HashMap<K, V, GroupHasher>;

fn new_group_map<K, V>() -> GroupMap<K, V> {
    HashMap::with_hasher(GroupHasher::default())
}

fn group_map_with_capacity<K, V>(cap: usize) -> GroupMap<K, V> {
    HashMap::with_capacity_and_hasher(cap, GroupHasher::default())
}

use super::first_table::{and, max_lookup_cost};
use super::hashed_rows::{
    COUNTED_BYTES, Held, JOIN_MEMORY, NONE, PER_ALLOCATION, allocated, key_size,
};
use super::parallel_filter::{ROW_COST, is_row_condition};
use super::select::{
    check_unambiguous, contains_srf, contains_window, has_grouping_funcs, resolve_group_by,
};
use super::stream::{Check, all_hold, mark_columns, only_needs_row, scan_error};
use super::stream_join::{
    JoinPlan, JoinTable, Matches, ROWS_PER_RESULT, Step, Steps, may_stream_join,
};
use super::*;

/// With fewer rows in the largest table, planning takes longer than what it saves.
const LEAST_ROWS: u64 = 2_000;

/// Into how many parts a long scan is cut, about.
const PARTS: usize = 8;

/// The threads look at how fast the groups grow for the first time after one in this many rows.
const FIRST_LOOK: usize = 32;

/// A part with fewer rows does not look at it.
const LEAST_ROWS_TO_LOOK: usize = 8_000;

/// How many rows of each part to look at before the scan.
const SAMPLED_ROWS: usize = 250;

/// The same to see whether a filter leaves almost none. The usual way is often fast then.
const FEW_SAMPLED_ROWS: usize = 64;

/// With fewer rows in the largest table, [`Session::has_many_groups`] is not worth it.
const ROWS_TO_SAMPLE: u64 = 100_000;

/// Up to this many integer groups are kept in a small list before switching to a hash map.
const SMALL_INT_GROUPS: usize = 32;

/// Up to this many text groups are kept in a small list before switching to a hash map.
const SMALL_TEXT_GROUPS: usize = 16;

/// What to compute for each group.
pub(super) struct Aggregate {
    /// `None` for `count(*)`.
    arg: Option<Check>,
    /// Optional `FILTER (WHERE ...)` predicate evaluated per row before updating the aggregate.
    filter: Option<Box<Check>>,
    what: What,
}

enum What {
    /// `count`
    Rows,
    /// `sum` or `avg` of a column that only has whole numbers.
    Ints {
        is_avg: bool,
    },
    Any(AggState),
}

/// One aggregate for all groups.
pub(super) enum Totals {
    Rows(Vec<i64>),
    /// How many there are, and their sum.
    Ints(Vec<(i64, i128)>),
    Any(Vec<AggState>),
}

impl Totals {
    fn new(of: &Aggregate) -> Self {
        match of.what {
            What::Rows => Self::Rows(Vec::new()),
            What::Ints { .. } => Self::Ints(Vec::new()),
            What::Any(_) => Self::Any(Vec::new()),
        }
    }

    fn add_group(&mut self, of: &Aggregate) {
        match (self, &of.what) {
            (Self::Rows(all), _) => all.push(0),
            (Self::Ints(all), _) => all.push((0, 0)),
            (Self::Any(all), What::Any(state)) => all.push(state.clone()),
            (Self::Any(all), What::Ints { is_avg }) => all.push(AggState::of_ints(*is_avg, 0, 0)),
            (Self::Any(_), What::Rows) => {}
        }
    }

    #[cold]
    fn promote_to_any(&mut self, is_avg: bool) {
        if let Self::Ints(all) = self {
            let states = std::mem::take(all)
                .into_iter()
                .map(|(count, sum)| AggState::of_ints(is_avg, count, sum))
                .collect();
            *self = Self::Any(states);
        }
    }

    /// What the groups take, without what [`held_by`] counts.
    fn size(&self) -> usize {
        match self {
            Self::Rows(all) => all.capacity() * size_of::<i64>(),
            Self::Ints(all) => all.capacity() * size_of::<(i64, i128)>(),
            Self::Any(all) => all.capacity() * size_of::<AggState>(),
        }
    }

    /// Add `row` to a group. Returns by how much more memory that takes, and by how much less.
    fn add(
        &mut self,
        group: usize,
        of: &Aggregate,
        row: &[Value],
        env: &RowEnv<'_>,
        strict_size: bool,
        track_size: bool,
    ) -> SqlResult<(usize, usize)> {
        if let Some(filter) = of.filter.as_deref()
            && !eval_agg_filter(filter, row, env)?
        {
            return Ok((0, 0));
        }
        match self {
            Self::Rows(all) => {
                all[group] += match &of.arg {
                    None => 1,
                    Some((Some(CompiledExpr::Col(c)), _)) => {
                        i64::from(!row[*c].loaded()?.is_null())
                    }
                    Some(arg) => i64::from(!value_of(arg, row, env)?.is_null()),
                };
            }
            Self::Ints(all) => {
                let Some((Some(CompiledExpr::Col(c)), _)) = &of.arg else {
                    return Err(SqlError::internal("this is not a column"));
                };
                match row[*c].loaded()? {
                    Value::Null => {}
                    Value::Int64(n) => {
                        let (count, sum) = &mut all[group];
                        *sum = sum
                            .checked_add(i128::from(*n))
                            .ok_or_else(|| SqlError::out_of_range("bigint"))?;
                        *count += 1;
                    }
                    _ => {
                        let is_avg = matches!(of.what, What::Ints { is_avg: true });
                        self.promote_to_any(is_avg);
                        return self.add(group, of, row, env, strict_size, track_size);
                    }
                }
            }
            Self::Any(all) => {
                let state = &mut all[group];
                let before = if track_size {
                    held_by(state, strict_size)?
                } else {
                    0
                };
                match &of.arg {
                    None => state.update(&Value::Int64(1))?,
                    Some((Some(CompiledExpr::Col(c)), _)) => state.update(row[*c].loaded()?)?,
                    Some(arg) => match arg.0.as_ref().and_then(|a| a.eval_i64(row)) {
                        Some(n) => state.update(&Value::Int64(n))?,
                        None => state.update(&value_of(arg, row, env)?)?,
                    },
                }
                if track_size {
                    return Ok((held_by(state, strict_size)?, before));
                }
            }
        }
        Ok((0, 0))
    }

    /// Add group `from` of `other`, which comes later in the table. Returns `(after, before)`
    /// allocated bytes across the merged states so `Groups::allocated` tracks both growth and
    /// shrinkage accurately.
    fn merge(
        &mut self,
        group: usize,
        other: &mut Self,
        from: usize,
        of: &Aggregate,
        strict_size: bool,
    ) -> SqlResult<(usize, usize)> {
        if let What::Ints { is_avg } = of.what {
            match (&*self, &*other) {
                (Self::Ints(_), Self::Any(_)) => self.promote_to_any(is_avg),
                (Self::Any(_), Self::Ints(_)) => other.promote_to_any(is_avg),
                _ => {}
            }
        }
        match (self, other) {
            (Self::Rows(all), Self::Rows(other)) => all[group] += other[from],
            (Self::Ints(all), Self::Ints(other)) => {
                all[group].0 += other[from].0;
                all[group].1 = all[group]
                    .1
                    .checked_add(other[from].1)
                    .ok_or_else(|| SqlError::out_of_range("bigint"))?;
            }
            (Self::Any(all), Self::Any(other)) => {
                let other = std::mem::replace(&mut other[from], AggState::CountStar(0));
                let before = held_by(&all[group], strict_size)? + held_by(&other, strict_size)?;
                all[group].merge(other)?;
                return Ok((held_by(&all[group], strict_size)?, before));
            }
            _ => return Err(SqlError::internal("these are not the same aggregates")),
        }
        Ok((0, 0))
    }

    /// The state of `call` for a group.
    pub(super) fn take(&mut self, group: usize, call: &Expr) -> AggState {
        match self {
            Self::Rows(all) => AggState::CountStar(all[group]),
            Self::Ints(all) => AggState::of_ints(is_call(call, "avg"), all[group].0, all[group].1),
            Self::Any(all) => std::mem::replace(&mut all[group], AggState::CountStar(0)),
        }
    }

    /// Finalized value of `call` for a group without consuming its state (for `HAVING`).
    pub(super) fn peek(&self, group: usize, call: &Expr) -> SqlResult<Value> {
        match self {
            Self::Rows(all) => Ok(Value::Int64(all[group])),
            Self::Ints(all) => {
                AggState::of_ints(is_call(call, "avg"), all[group].0, all[group].1).finalize()
            }
            Self::Any(all) => all[group].finalize_ref(),
        }
    }
}

/// Out-of-line aggregate `FILTER (WHERE ...)` check so `Totals::add` stays small and register-lean
/// for unfiltered aggregates.
#[inline(never)]
fn eval_agg_filter(filter: &Check, row: &[Value], env: &RowEnv<'_>) -> SqlResult<bool> {
    super::stream::holds(filter.0.as_ref(), &filter.1, row, env)
}

/// What the state of an aggregate has allocated.
fn held_by(state: &AggState, strict: bool) -> SqlResult<usize> {
    match state {
        AggState::Min(Some(v)) | AggState::Max(Some(v)) => match allocated(v) {
            Some(bytes) => Ok(bytes),
            None if !strict => Ok(state.allocated_bytes()),
            None => Err(SqlError::internal("the size of this value is not known")),
        },
        _ => Ok(state.allocated_bytes()),
    }
}

fn value_size(value: &Value, strict: bool) -> SqlResult<usize> {
    match allocated(value) {
        Some(bytes) => Ok(bytes),
        None if !strict => Ok(0),
        None => Err(SqlError::internal("the size of this value is not known")),
    }
}

fn text_size(s: &String) -> usize {
    s.capacity() + PER_ALLOCATION
}

fn slice_key_size(items: &[HashableValue]) -> usize {
    let own = size_of_val(items) + PER_ALLOCATION;
    own + items.iter().map(key_size).sum::<usize>()
}

fn map_bytes<K, V, S>(map: &HashMap<K, V, S>) -> usize {
    // It has 1/8 more places than it says, and a byte for each.
    (map.capacity() + map.capacity() / 7) * (size_of::<(K, V)>() + 1)
}

fn is_call(expr: &Expr, of: &str) -> bool {
    matches!(expr, Expr::Function { name, .. } if name.eq_ignore_ascii_case(of))
}

/// An expression that the threads of a scan can compute. `None` for all others.
pub(super) fn row_expr(
    e: &Expr,
    names: &[(Option<String>, String)],
    params: &[Value],
) -> Option<Check> {
    let compiled = compile_expr(e, names, params).filter(|_| only_needs_row(e));
    (compiled.is_some() || is_row_condition(e, names)).then(|| (compiled, e.clone()))
}

pub(super) fn value_of(
    (compiled, expr): &Check,
    row: &[Value],
    env: &RowEnv<'_>,
) -> SqlResult<Value> {
    match compiled {
        Some(compiled) => compiled.eval_val(row),
        None => {
            let values = row;
            eval_expr(expr, &RowEnv { values, ..*env })
        }
    }
}

/// Exact `Value` variant stored inside [`Index::Ints`] so the key can be reconstructed without
/// keeping a duplicate `Value` copy in [`Groups::values`].
#[derive(Clone, Copy, PartialEq, Eq)]
pub(super) enum IntKind {
    Int64,
    Timestamp,
    LocalTimestamp,
}

impl IntKind {
    fn extract(self, value: &Value) -> Option<Option<i64>> {
        match (self, value) {
            (_, Value::Null) => Some(None),
            (Self::Int64, Value::Int64(n))
            | (Self::Timestamp, Value::Timestamp(n))
            | (Self::LocalTimestamp, Value::LocalTimestamp(n)) => Some(Some(*n)),
            _ => None,
        }
    }

    fn value(self, n: i64) -> Value {
        match self {
            Self::Int64 => Value::Int64(n),
            Self::Timestamp => Value::Timestamp(n),
            Self::LocalTimestamp => Value::LocalTimestamp(n),
        }
    }
}

/// How keys are stored and looked up for [`GroupBy::Values`].
pub(super) enum KeyKind {
    /// Single column of `Int2 | Int4 | Int8 | Timestamp | Timestamptz`.
    Int(usize, IntKind),
    /// Single column of `Text` (compared by exact bytes).
    Text(usize),
    /// Single column of `Uuid`.
    Uuid(usize),
    /// Two or more group-by expressions.
    Multi,
    /// Any other single expression or type.
    Any,
}

impl KeyKind {
    pub(super) fn of(exprs: &[Check], types: &[DataType]) -> Self {
        match exprs {
            [(Some(CompiledExpr::Col(c)), _)] => match types[*c] {
                DataType::Int2 | DataType::Int4 | DataType::Int8 => Self::Int(*c, IntKind::Int64),
                DataType::Timestamptz => Self::Int(*c, IntKind::Timestamp),
                DataType::Timestamp => Self::Int(*c, IntKind::LocalTimestamp),
                DataType::Text => Self::Text(*c),
                DataType::Uuid => Self::Uuid(*c),
                _ => Self::Any,
            },
            [_] => Self::Any,
            _ => Self::Multi,
        }
    }
}

/// How to find the group of a row.
pub(super) enum GroupBy {
    /// There is only one.
    All,
    /// It follows from the row of one joined table: the number of the group for each of its rows, and
    /// at the end for the NULLs of a `LEFT JOIN`.
    Row {
        step: usize,
        numbers: Vec<u32>,
        count: usize,
        /// Where the values for the select list are in a hashed row.
        kept: Vec<usize>,
    },
    /// The columns that the select list needs are those of the first row.
    Values {
        exprs: Vec<Check>,
        kept: Vec<usize>,
        kind: KeyKind,
    },
}

/// Finds a group.
enum Index {
    All,
    /// For each number, where the group is, and the reverse.
    Numbers(Vec<u32>, Vec<u32>),
    Ints {
        kind: IntKind,
        null: Option<u32>,
        small: Vec<(i64, u32)>,
        map: Option<GroupMap<i64, u32>>,
    },
    Texts {
        null: Option<u32>,
        small: Vec<(String, u32)>,
        map: Option<GroupMap<String, u32>>,
    },
    Uuids {
        null: Option<u32>,
        map: GroupMap<[u8; 16], u32>,
    },
    Multi {
        map: GroupMap<Box<[HashableValue]>, u32>,
        buf: Vec<HashableValue>,
    },
    Keys(GroupMap<HashableValue, u32>),
}

/// Batched memory reservation state for single-table streaming `GROUP BY` partitions.
/// Only touched on cold new-group inserts or when an aggregate state grows `Groups::allocated`.
pub(super) struct GroupMemory {
    reservation: crate::memory::MemoryReservation,
    next_sync_len: usize,
    next_sync_alloc: usize,
}

impl GroupMemory {
    const SYNC_GROUP_STRIDE: usize = 256;
    const SYNC_ALLOC_STRIDE: usize = 16 * 1024;

    pub(super) fn new() -> Self {
        Self {
            reservation: crate::memory::MemoryReservation::new(),
            next_sync_len: Self::SYNC_GROUP_STRIDE,
            next_sync_alloc: Self::SYNC_ALLOC_STRIDE,
        }
    }
}

trait GroupTracker {
    const TRACKS: bool;
    fn on_growth(&mut self, groups: &Groups) -> SqlResult<()>;
    fn on_alloc(&mut self, groups: &Groups) -> SqlResult<()>;
}

struct NoTrack;

impl GroupTracker for NoTrack {
    const TRACKS: bool = false;
    #[inline(always)]
    fn on_growth(&mut self, _groups: &Groups) -> SqlResult<()> {
        Ok(())
    }

    #[inline(always)]
    fn on_alloc(&mut self, _groups: &Groups) -> SqlResult<()> {
        Ok(())
    }
}

impl GroupTracker for GroupMemory {
    const TRACKS: bool = true;
    #[inline(always)]
    fn on_growth(&mut self, groups: &Groups) -> SqlResult<()> {
        if groups.len >= self.next_sync_len || groups.allocated >= self.next_sync_alloc {
            groups.sync_memory_cold(self)?;
        }
        Ok(())
    }

    #[inline(always)]
    fn on_alloc(&mut self, groups: &Groups) -> SqlResult<()> {
        if groups.allocated >= self.next_sync_alloc {
            groups.sync_memory_cold(self)?;
        }
        Ok(())
    }
}

/// The groups of one part of the table, in the order of their first rows.
pub(super) struct Groups {
    index: Index,
    pub(super) len: usize,
    /// True when `kept` is solely the typed single key column stored inside `index`, so `values`
    /// stays empty and keys are drained directly from `index` on output.
    key_only: bool,
    /// The first row of each group: the values that the select list needs, or the row of the joined
    /// table that has them.
    values: Vec<Value>,
    rows: Vec<u32>,
    pub(super) totals: Vec<Totals>,
    /// What keys and values have allocated.
    allocated: usize,
}

impl Groups {
    pub(super) fn new(by: &GroupBy, aggregates: &[Aggregate]) -> Self {
        let key_only = matches!(
            by,
            GroupBy::Values {
                kept,
                kind: KeyKind::Int(col, _) | KeyKind::Text(col) | KeyKind::Uuid(col),
                ..
            } if kept.as_slice() == [*col]
        );
        Self {
            index: match by {
                GroupBy::All => Index::All,
                GroupBy::Row { count, .. } => Index::Numbers(vec![NONE; *count], Vec::new()),
                GroupBy::Values { kind, exprs, .. } => match kind {
                    KeyKind::Int(_, int_kind) => Index::Ints {
                        kind: *int_kind,
                        null: None,
                        small: Vec::new(),
                        map: None,
                    },
                    KeyKind::Text(_) => Index::Texts {
                        null: None,
                        small: Vec::new(),
                        map: None,
                    },
                    KeyKind::Uuid(_) => Index::Uuids {
                        null: None,
                        map: new_group_map(),
                    },
                    KeyKind::Multi => Index::Multi {
                        map: new_group_map(),
                        buf: Vec::with_capacity(exprs.len()),
                    },
                    KeyKind::Any => Index::Keys(new_group_map()),
                },
            },
            len: 0,
            key_only,
            values: Vec::new(),
            rows: Vec::new(),
            totals: aggregates.iter().map(Totals::new).collect(),
            allocated: 0,
        }
    }

    /// Convert a typed single-column index to the general `Keys` index if a row holds an
    /// unexpected `Value` variant (legacy format, `ALTER TYPE` without rewrite, etc.).
    /// If `key_only` was set, materializes existing keys into `self.values` first.
    #[cold]
    fn promote_to_keys(&mut self) {
        let materialize = self.key_only;
        if materialize {
            self.values = vec![Value::Null; self.len];
            self.key_only = false;
        }
        let next = match std::mem::replace(&mut self.index, Index::All) {
            Index::Ints {
                kind,
                null,
                small,
                map,
            } => {
                let cap =
                    map.as_ref().map_or(small.len(), GroupMap::len) + usize::from(null.is_some());
                let mut keys = group_map_with_capacity(cap);
                if let Some(g) = null {
                    keys.insert(HashableValue::Null, g);
                }
                if let Some(m) = map {
                    for (k, g) in m {
                        if materialize {
                            self.values[g as usize] = kind.value(k);
                        }
                        keys.insert(HashableValue::Int64(k), g);
                    }
                } else {
                    for (k, g) in small {
                        if materialize {
                            self.values[g as usize] = kind.value(k);
                        }
                        keys.insert(HashableValue::Int64(k), g);
                    }
                }
                Index::Keys(keys)
            }
            Index::Texts { null, small, map } => {
                let cap =
                    map.as_ref().map_or(small.len(), GroupMap::len) + usize::from(null.is_some());
                let mut keys = group_map_with_capacity(cap);
                if let Some(g) = null {
                    keys.insert(HashableValue::Null, g);
                }
                if let Some(m) = map {
                    for (k, g) in m {
                        if materialize {
                            let val = Value::Text(k.clone());
                            self.allocated += allocated(&val).unwrap_or(0);
                            self.values[g as usize] = val;
                        }
                        keys.insert(HashableValue::Text(k), g);
                    }
                } else {
                    for (k, g) in small {
                        if materialize {
                            let val = Value::Text(k.clone());
                            self.allocated += allocated(&val).unwrap_or(0);
                            self.values[g as usize] = val;
                        }
                        keys.insert(HashableValue::Text(k), g);
                    }
                }
                Index::Keys(keys)
            }
            Index::Uuids { null, map } => {
                let mut keys = group_map_with_capacity(map.len() + usize::from(null.is_some()));
                if let Some(g) = null {
                    keys.insert(HashableValue::Null, g);
                }
                for (k, g) in map {
                    if materialize {
                        self.values[g as usize] = Value::Uuid(uuid::Uuid::from_bytes(k));
                    }
                    keys.insert(HashableValue::Uuid(k), g);
                }
                Index::Keys(keys)
            }
            other => other,
        };
        self.index = next;
    }

    /// Take the kept values in discovery order (`0..self.len`), dropping the hash index early so
    /// its bucket array is freed before projecting output rows. For `key_only` text groups this
    /// moves each `String` directly out of the index with zero clones.
    pub(super) fn take_values(&mut self) -> Vec<Value> {
        let index = std::mem::replace(&mut self.index, Index::All);
        if !self.key_only {
            return std::mem::take(&mut self.values);
        }
        self.key_only = false;
        let mut out = vec![Value::Null; self.len];
        match index {
            Index::Ints {
                kind, small, map, ..
            } => {
                if let Some(m) = map {
                    for (k, g) in m {
                        out[g as usize] = kind.value(k);
                    }
                } else {
                    for (k, g) in small {
                        out[g as usize] = kind.value(k);
                    }
                }
            }
            Index::Texts { small, map, .. } => {
                if let Some(m) = map {
                    for (k, g) in m {
                        out[g as usize] = Value::Text(k);
                    }
                } else {
                    for (k, g) in small {
                        out[g as usize] = Value::Text(k);
                    }
                }
            }
            Index::Uuids { map, .. } => {
                for (k, g) in map {
                    out[g as usize] = Value::Uuid(uuid::Uuid::from_bytes(k));
                }
            }
            _ => {}
        }
        out
    }

    /// Synchronize `mem` with this table's current live [`Self::size`] (growing or shrinking).
    pub(super) fn sync_group_memory(&self, mem: &mut GroupMemory) -> SqlResult<()> {
        let current = self.size();
        let tracked = mem.reservation.bytes();
        if current > tracked {
            mem.reservation.try_grow(current - tracked)?;
        } else if current < tracked {
            mem.reservation.shrink(tracked - current);
        }
        mem.next_sync_len = self.len.saturating_add(GroupMemory::SYNC_GROUP_STRIDE);
        mem.next_sync_alloc = self
            .allocated
            .saturating_add(GroupMemory::SYNC_ALLOC_STRIDE);
        Ok(())
    }

    #[cold]
    #[inline(never)]
    fn sync_memory_cold(&self, mem: &mut GroupMemory) -> SqlResult<()> {
        self.sync_group_memory(mem)
    }

    pub(super) fn size(&self) -> usize {
        let index = match &self.index {
            Index::All => 0,
            Index::Numbers(of, numbers) => (of.capacity() + numbers.capacity()) * size_of::<u32>(),
            Index::Ints { small, map, .. } => {
                small.capacity() * size_of::<(i64, u32)>() + map.as_ref().map_or(0, map_bytes)
            }
            Index::Texts { small, map, .. } => {
                small.capacity() * size_of::<(String, u32)>() + map.as_ref().map_or(0, map_bytes)
            }
            Index::Uuids { map, .. } => map_bytes(map),
            Index::Multi { map, buf } => {
                buf.capacity() * size_of::<HashableValue>() + map_bytes(map)
            }
            Index::Keys(keys) => map_bytes(keys),
        };
        index
            + self.values.capacity() * size_of::<Value>()
            + self.rows.capacity() * size_of::<u32>()
            + self.totals.iter().map(Totals::size).sum::<usize>()
            + self.allocated
    }

    /// What it takes for any number of groups.
    fn fixed_size(&self) -> usize {
        match &self.index {
            Index::Numbers(of, _) => of.capacity() * size_of::<u32>(),
            _ => 0,
        }
    }

    fn add_group(&mut self, aggregates: &[Aggregate]) -> usize {
        for (totals, of) in self.totals.iter_mut().zip(aggregates) {
            totals.add_group(of);
        }
        self.len += 1;
        self.len - 1
    }

    fn push_kept(&mut self, kept: &[usize], row: &[Value], strict_size: bool) -> SqlResult<()> {
        for c in kept {
            let value = row[*c].loaded()?;
            self.allocated += value_size(value, strict_size)?;
            self.values.push(value.clone());
        }
        Ok(())
    }

    /// The group of a single-table row (no join matches).
    pub(super) fn find_row(
        &mut self,
        by: &GroupBy,
        aggregates: &[Aggregate],
        row: &[Value],
        env: &RowEnv<'_>,
    ) -> SqlResult<usize> {
        self.find_inner(by, aggregates, None, row, env, false, &mut NoTrack)
    }

    /// Like [`Self::find_row`], charging `mem` only on the cold new-group insertion path.
    pub(super) fn find_row_tracked(
        &mut self,
        by: &GroupBy,
        aggregates: &[Aggregate],
        row: &[Value],
        env: &RowEnv<'_>,
        mem: &mut GroupMemory,
    ) -> SqlResult<usize> {
        self.find_inner(by, aggregates, None, row, env, false, mem)
    }

    /// The group of the current match, whose row is in `row`.
    fn find(
        &mut self,
        by: &GroupBy,
        aggregates: &[Aggregate],
        matches: &Matches,
        row: &[Value],
        env: &RowEnv<'_>,
    ) -> SqlResult<usize> {
        self.find_inner(by, aggregates, Some(matches), row, env, true, &mut NoTrack)
    }

    #[allow(clippy::too_many_arguments)]
    fn find_inner<T: GroupTracker>(
        &mut self,
        by: &GroupBy,
        aggregates: &[Aggregate],
        matches: Option<&Matches>,
        row: &[Value],
        env: &RowEnv<'_>,
        strict_size: bool,
        tracker: &mut T,
    ) -> SqlResult<usize> {
        match (by, &mut self.index) {
            (GroupBy::Row { step, numbers, .. }, Index::Numbers(places, known)) => {
                let found = matches.expect("row grouping needs matches").row_of(*step);
                let number = match found {
                    NONE => numbers[numbers.len() - 1],
                    row => numbers[row as usize],
                };
                let place = &mut places[number as usize];
                if *place != NONE {
                    return Ok(*place as usize);
                }
                *place = self.len as u32;
                known.push(number);
                self.rows.push(found);
            }
            (
                GroupBy::Values {
                    kept,
                    kind: KeyKind::Int(col, int_kind),
                    ..
                },
                Index::Ints {
                    null, small, map, ..
                },
            ) => {
                let Some(val) = int_kind.extract(row[*col].loaded()?) else {
                    self.promote_to_keys();
                    return self.find_inner(
                        by,
                        aggregates,
                        matches,
                        row,
                        env,
                        strict_size,
                        tracker,
                    );
                };
                let next = self.len as u32;
                if let Some(existing) = lookup_or_insert_int(null, small, map, val, next) {
                    return Ok(existing as usize);
                }
                if !self.key_only {
                    self.push_kept(kept, row, strict_size)?;
                }
            }
            (
                GroupBy::Values {
                    kept,
                    kind: KeyKind::Text(col),
                    ..
                },
                Index::Texts { null, small, map },
            ) => {
                let val = match row[*col].loaded()? {
                    Value::Null => None,
                    Value::Text(s) => Some(s.as_str()),
                    _ => {
                        self.promote_to_keys();
                        return self.find_inner(
                            by,
                            aggregates,
                            matches,
                            row,
                            env,
                            strict_size,
                            tracker,
                        );
                    }
                };
                let next = self.len as u32;
                let (existing, added_bytes) = lookup_or_insert_text(null, small, map, val, next);
                if let Some(group) = existing {
                    return Ok(group as usize);
                }
                self.allocated += added_bytes;
                if !self.key_only {
                    self.push_kept(kept, row, strict_size)?;
                }
            }
            (
                GroupBy::Values {
                    kept,
                    kind: KeyKind::Uuid(col),
                    ..
                },
                Index::Uuids { null, map },
            ) => {
                let val = match row[*col].loaded()? {
                    Value::Null => None,
                    Value::Uuid(u) => Some(*u.as_bytes()),
                    _ => {
                        self.promote_to_keys();
                        return self.find_inner(
                            by,
                            aggregates,
                            matches,
                            row,
                            env,
                            strict_size,
                            tracker,
                        );
                    }
                };
                match val {
                    None => {
                        if let Some(g) = *null {
                            return Ok(g as usize);
                        }
                        *null = Some(self.len as u32);
                    }
                    Some(bytes) => {
                        if let Some(&g) = map.get(&bytes) {
                            return Ok(g as usize);
                        }
                        map.insert(bytes, self.len as u32);
                    }
                }
                if !self.key_only {
                    self.push_kept(kept, row, strict_size)?;
                }
            }
            (GroupBy::Values { exprs, kept, .. }, Index::Multi { map, buf }) => {
                buf.clear();
                for expr in exprs {
                    buf.push(single_key(expr, row, env)?);
                }
                if let Some(&group) = map.get(buf.as_slice()) {
                    return Ok(group as usize);
                }
                let key: Box<[HashableValue]> = buf.drain(..).collect();
                self.allocated += slice_key_size(&key);
                map.insert(key, self.len as u32);
                self.push_kept(kept, row, strict_size)?;
            }
            (GroupBy::Values { exprs, kept, .. }, Index::Keys(keys)) => {
                let key = group_key(exprs, row, env)?;
                if let Some(group) = keys.get(&key) {
                    return Ok(*group as usize);
                }
                self.allocated += key_size(&key);
                keys.insert(key, self.len as u32);
                self.push_kept(kept, row, strict_size)?;
            }
            _ if self.len > 0 => return Ok(0),
            _ => {}
        }
        let idx = self.add_group(aggregates);
        tracker.on_growth(self)?;
        Ok(idx)
    }

    /// Look up or insert the group index of `row` when `Groups` is used as a key-to-group map
    /// without aggregates or kept row copies.
    pub(super) fn group_of(
        &mut self,
        by: &GroupBy,
        row: &[Value],
        env: &RowEnv<'_>,
    ) -> SqlResult<usize> {
        self.find_inner(by, &[], None, row, env, false, &mut NoTrack)
    }

    pub(super) fn add_row(
        &mut self,
        group: usize,
        aggregates: &[Aggregate],
        row: &[Value],
        env: &RowEnv<'_>,
    ) -> SqlResult<()> {
        self.add_inner(group, aggregates, row, env, false, &mut NoTrack)
    }

    /// Like [`Self::add_row`], charging `mem` only when an aggregate state actually grows `allocated`.
    pub(super) fn add_row_tracked(
        &mut self,
        group: usize,
        aggregates: &[Aggregate],
        row: &[Value],
        env: &RowEnv<'_>,
        mem: &mut GroupMemory,
    ) -> SqlResult<()> {
        self.add_inner(group, aggregates, row, env, false, mem)
    }

    fn add(
        &mut self,
        group: usize,
        aggregates: &[Aggregate],
        row: &[Value],
        env: &RowEnv<'_>,
    ) -> SqlResult<()> {
        self.add_inner(group, aggregates, row, env, true, &mut NoTrack)
    }

    fn add_inner<T: GroupTracker>(
        &mut self,
        group: usize,
        aggregates: &[Aggregate],
        row: &[Value],
        env: &RowEnv<'_>,
        strict_size: bool,
        tracker: &mut T,
    ) -> SqlResult<()> {
        let track_size = strict_size || T::TRACKS;
        let mut grew = false;
        for (totals, of) in self.totals.iter_mut().zip(aggregates) {
            let (more, less) = totals.add(group, of, row, env, strict_size, track_size)?;
            if more != 0 || less != 0 {
                self.allocated = self.allocated.saturating_add(more).saturating_sub(less);
                grew |= more != 0;
            }
        }
        if grew {
            tracker.on_alloc(self)?;
        }
        Ok(())
    }

    /// Add the groups of the next part of the table.
    pub(super) fn merge(
        &mut self,
        other: Self,
        aggregates: &[Aggregate],
        interrupt: &Interrupt,
        strict_size: bool,
    ) -> SqlResult<()> {
        self.merge_inner(other, aggregates, interrupt, strict_size, |_, _, _| Ok(()))
    }

    /// Merge keys of a non-empty later part `other` into a non-empty earlier `self`, calling
    /// `on_group(dst_group, src_group, is_new)` in `other`'s discovery order.
    pub(super) fn merge_keys(
        &mut self,
        other: Self,
        interrupt: &Interrupt,
        on_group: impl FnMut(usize, usize, bool) -> SqlResult<()>,
    ) -> SqlResult<()> {
        debug_assert!(self.len > 0 && other.len > 0);
        self.merge_inner(other, &[], interrupt, false, on_group)
    }

    fn merge_inner(
        &mut self,
        mut other: Self,
        aggregates: &[Aggregate],
        interrupt: &Interrupt,
        strict_size: bool,
        mut on_group: impl FnMut(usize, usize, bool) -> SqlResult<()>,
    ) -> SqlResult<()> {
        if other.len == 0 {
            return Ok(());
        }
        if self.len == 0 {
            *self = other;
            return Ok(());
        }
        let same_index = match (&self.index, &other.index) {
            (Index::Ints { kind: a, .. }, Index::Ints { kind: b, .. }) => a == b,
            (a, b) => std::mem::discriminant(a) == std::mem::discriminant(b),
        };
        if !same_index {
            self.promote_to_keys();
            other.promote_to_keys();
        }
        // Extract keys from `other` in its discovery order (`0..other.len`).
        let mut int_keys: Vec<Option<i64>> = Vec::new();
        let mut text_keys: Vec<Option<String>> = Vec::new();
        let mut uuid_keys: Vec<Option<[u8; 16]>> = Vec::new();
        let mut multi_keys: Vec<Option<Box<[HashableValue]>>> = Vec::new();
        let mut keys: Vec<Option<HashableValue>> = Vec::new();
        match &mut other.index {
            Index::Ints { small, map, .. } => {
                int_keys.resize(other.len, None);
                if let Some(of) = map.as_mut() {
                    for (k, g) in of.drain() {
                        int_keys[g as usize] = Some(k);
                    }
                } else {
                    for (k, g) in small.drain(..) {
                        int_keys[g as usize] = Some(k);
                    }
                }
            }
            Index::Texts { small, map, .. } => {
                text_keys.resize_with(other.len, || None);
                if let Some(of) = map.as_mut() {
                    for (k, g) in of.drain() {
                        text_keys[g as usize] = Some(k);
                    }
                } else {
                    for (k, g) in small.drain(..) {
                        text_keys[g as usize] = Some(k);
                    }
                }
            }
            Index::Uuids { map, .. } => {
                uuid_keys.resize(other.len, None);
                for (k, g) in map.drain() {
                    uuid_keys[g as usize] = Some(k);
                }
            }
            Index::Multi { map, .. } => {
                multi_keys.resize_with(other.len, || None);
                for (k, g) in map.drain() {
                    multi_keys[g as usize] = Some(k);
                }
            }
            Index::Keys(of) => {
                keys.resize_with(other.len, || None);
                for (key, group) in of.drain() {
                    keys[group as usize] = Some(key);
                }
            }
            Index::All | Index::Numbers(..) => {}
        }
        self.allocated += other.allocated;
        let kept = other.values.len().checked_div(other.len).unwrap_or(0);
        let mut values = other.values.into_iter();
        for from in 0..other.len {
            interrupt.tick()?;
            let first = values.by_ref().take(kept);
            let known = match (&mut self.index, &other.index) {
                (Index::Numbers(places, known), Index::Numbers(_, numbers)) => {
                    let place = &mut places[numbers[from] as usize];
                    let is_known = (*place != NONE).then_some(*place);
                    if is_known.is_none() {
                        *place = self.len as u32;
                        known.push(numbers[from]);
                        self.rows.push(other.rows[from]);
                    }
                    is_known
                }
                (
                    Index::Ints {
                        null, small, map, ..
                    },
                    Index::Ints { .. },
                ) => {
                    let next = self.len as u32;
                    match lookup_or_insert_int(null, small, map, int_keys[from], next) {
                        Some(group) => {
                            let freed: usize = first.filter_map(|v| allocated(&v)).sum();
                            self.allocated = self.allocated.saturating_sub(freed);
                            Some(group)
                        }
                        None => {
                            self.values.extend(first);
                            None
                        }
                    }
                }
                (Index::Texts { null, small, map }, Index::Texts { .. }) => {
                    let next = self.len as u32;
                    let key = text_keys[from].take();
                    let size = key.as_ref().map_or(0, text_size);
                    match lookup_or_insert_owned_text(null, small, map, key, next) {
                        Some(group) => {
                            let freed: usize =
                                size + first.filter_map(|v| allocated(&v)).sum::<usize>();
                            self.allocated = self.allocated.saturating_sub(freed);
                            Some(group)
                        }
                        None => {
                            self.values.extend(first);
                            None
                        }
                    }
                }
                (Index::Uuids { null, map }, Index::Uuids { .. }) => {
                    let existing = match uuid_keys[from] {
                        None => match *null {
                            Some(g) => Some(g),
                            None => {
                                *null = Some(self.len as u32);
                                None
                            }
                        },
                        Some(bytes) => match map.entry(bytes) {
                            Entry::Occupied(g) => Some(*g.get()),
                            Entry::Vacant(new) => {
                                new.insert(self.len as u32);
                                None
                            }
                        },
                    };
                    if existing.is_some() {
                        let freed: usize = first.filter_map(|v| allocated(&v)).sum();
                        self.allocated = self.allocated.saturating_sub(freed);
                    } else {
                        self.values.extend(first);
                    }
                    existing
                }
                (Index::Multi { map, .. }, Index::Multi { .. }) => {
                    let key = multi_keys[from].take().unwrap_or_default();
                    let size = slice_key_size(&key);
                    match map.entry(key) {
                        Entry::Occupied(group) => {
                            let freed: usize =
                                size + first.filter_map(|v| allocated(&v)).sum::<usize>();
                            self.allocated = self.allocated.saturating_sub(freed);
                            Some(*group.get())
                        }
                        Entry::Vacant(new) => {
                            new.insert(self.len as u32);
                            self.values.extend(first);
                            None
                        }
                    }
                }
                (Index::Keys(all), Index::Keys(_)) => {
                    let key = keys[from].take().unwrap_or(HashableValue::Null);
                    let size = key_size(&key);
                    match all.entry(key) {
                        Entry::Occupied(group) => {
                            // This part has them as well.
                            let freed: usize =
                                size + first.filter_map(|v| allocated(&v)).sum::<usize>();
                            self.allocated = self.allocated.saturating_sub(freed);
                            Some(*group.get())
                        }
                        Entry::Vacant(new) => {
                            new.insert(self.len as u32);
                            self.values.extend(first);
                            None
                        }
                    }
                }
                _ => (self.len > 0).then_some(0),
            };
            let (group, is_new) = match known {
                Some(group) => (group as usize, false),
                None => (self.add_group(aggregates), true),
            };
            on_group(group, from, is_new)?;
            for ((totals, other), of) in self
                .totals
                .iter_mut()
                .zip(&mut other.totals)
                .zip(aggregates)
            {
                let (after, before) = totals.merge(group, other, from, of, strict_size)?;
                self.allocated = self.allocated.saturating_add(after).saturating_sub(before);
            }
        }
        Ok(())
    }
}

fn lookup_or_insert_int(
    null: &mut Option<u32>,
    small: &mut Vec<(i64, u32)>,
    map: &mut Option<GroupMap<i64, u32>>,
    val: Option<i64>,
    next: u32,
) -> Option<u32> {
    let Some(n) = val else {
        if let Some(g) = *null {
            return Some(g);
        }
        *null = Some(next);
        return None;
    };
    if let Some(m) = map.as_mut() {
        return match m.entry(n) {
            Entry::Occupied(g) => Some(*g.get()),
            Entry::Vacant(v) => {
                v.insert(next);
                None
            }
        };
    }
    for &(k, g) in small.iter() {
        if k == n {
            return Some(g);
        }
    }
    if small.len() < SMALL_INT_GROUPS {
        small.push((n, next));
    } else {
        let mut m = group_map_with_capacity(SMALL_INT_GROUPS * 2);
        for (k, g) in small.drain(..) {
            m.insert(k, g);
        }
        m.insert(n, next);
        *map = Some(m);
    }
    None
}

fn lookup_or_insert_text(
    null: &mut Option<u32>,
    small: &mut Vec<(String, u32)>,
    map: &mut Option<GroupMap<String, u32>>,
    val: Option<&str>,
    next: u32,
) -> (Option<u32>, usize) {
    let Some(s) = val else {
        if let Some(g) = *null {
            return (Some(g), 0);
        }
        *null = Some(next);
        return (None, 0);
    };
    if let Some(m) = map.as_mut() {
        if let Some(&g) = m.get(s) {
            return (Some(g), 0);
        }
        let owned = s.to_string();
        let bytes = text_size(&owned);
        m.insert(owned, next);
        return (None, bytes);
    }
    for (k, g) in small.iter() {
        if k.as_str() == s {
            return (Some(*g), 0);
        }
    }
    let owned = s.to_string();
    let bytes = text_size(&owned);
    if small.len() < SMALL_TEXT_GROUPS {
        small.push((owned, next));
    } else {
        let mut m = group_map_with_capacity(SMALL_TEXT_GROUPS * 2);
        for (k, g) in small.drain(..) {
            m.insert(k, g);
        }
        m.insert(owned, next);
        *map = Some(m);
    }
    (None, bytes)
}

fn lookup_or_insert_owned_text(
    null: &mut Option<u32>,
    small: &mut Vec<(String, u32)>,
    map: &mut Option<GroupMap<String, u32>>,
    val: Option<String>,
    next: u32,
) -> Option<u32> {
    let Some(s) = val else {
        if let Some(g) = *null {
            return Some(g);
        }
        *null = Some(next);
        return None;
    };
    if let Some(m) = map.as_mut() {
        return match m.entry(s) {
            Entry::Occupied(g) => Some(*g.get()),
            Entry::Vacant(v) => {
                v.insert(next);
                None
            }
        };
    }
    for (k, g) in small.iter() {
        if k == &s {
            return Some(*g);
        }
    }
    if small.len() < SMALL_TEXT_GROUPS {
        small.push((s, next));
    } else {
        let mut m = group_map_with_capacity(SMALL_TEXT_GROUPS * 2);
        for (k, g) in small.drain(..) {
            m.insert(k, g);
        }
        m.insert(s, next);
        *map = Some(m);
    }
    None
}

fn single_key(expr: &Check, row: &[Value], env: &RowEnv<'_>) -> SqlResult<HashableValue> {
    match expr {
        (Some(CompiledExpr::Col(c)), _) => Ok(HashableValue::from_value(row[*c].loaded()?)),
        expr => Ok(HashableValue::from_value(&value_of(expr, row, env)?)),
    }
}

fn group_key(exprs: &[Check], row: &[Value], env: &RowEnv<'_>) -> SqlResult<HashableValue> {
    match exprs {
        [expr] => single_key(expr, row, env),
        exprs => (exprs
            .iter()
            .map(|e| single_key(e, row, env))
            .collect::<SqlResult<_>>())
        .map(HashableValue::List),
    }
}

/// How many groups there will be after `all` rows, if there were `half` after half of the first `read`
/// rows and `now` after them.
pub(super) fn expected_groups(read: usize, half: usize, now: usize, all: usize) -> f64 {
    let [read, half, now, all] = [read, half, now, all].map(|n| n as f64);
    // If each row has one of `of` groups by chance.
    let after = |rows: f64, of: f64| of * (1.0 - (-rows / of).exp());
    let (mut low, mut high) = (now.max(1.0), 1e12);
    for _ in 0..60 {
        let middle = (low * high).sqrt();
        match after(read, middle) < now {
            true => low = middle,
            false => high = middle,
        }
    }
    // Rows of the same group may come one after the other. Then there are always new ones.
    let by_chance = now - after(read / 2.0, low);
    let new = now - half;
    match new > 2.0 * by_chance {
        true => now + new / (read / 2.0) * (all - read),
        false => after(all, low),
    }
}

/// What one part of the scan has.
struct Part {
    /// The joined row, only with the columns that something needs.
    row: Vec<Value>,
    matches: Matches,
    groups: Groups,
    /// What of the groups was counted in [`Held`].
    counted: usize,
    read: usize,
    /// When to look at how the groups grow, and how many there were the last time.
    look_at: usize,
    before: usize,
}

/// The columns and rows of a result.
type Rows = (Vec<ColumnInfo>, Vec<Vec<Value>>);

impl Session {
    /// The result of `sel` if it groups the rows of a large join. `None` if it has to run as usual.
    #[inline(never)]
    pub(super) fn try_join_groups(
        &self,
        sel: &SelectStmt,
        params: &[Value],
        ctes: &CteMap,
    ) -> SqlResult<Option<Rows>> {
        #[cfg(test)]
        if tests::IS_OFF.get() {
            return Ok(None);
        }
        // This is before all other work, which a join of a few rows would notice.
        if self.needs_ctid.get()
            || self.is_tracking_reads()
            || !self.outer().is_empty()
            || !may_stream_join(&sel.from, &sel.joins)
            || !sel.is_plain_group_by()
            || has_grouping_funcs(sel)
            || self.finds_few_rows(sel, params)?
        {
            return Ok(None);
        }
        let run = || match self.join_groups(sel, params, ctes) {
            // The usual way tells what is wrong, if anything is.
            Err(e) => self.if_retry_may_help(e).map(|()| None),
            found => found,
        };
        // The select list may have effects, such as `nextval`. So it does not run again if it fails.
        self.try_plan(run)?
            .map(|found| self.rows_of_joined(found, params, ctes))
            .transpose()
    }

    fn rows_of_joined(
        &self,
        found: JoinGroups<'_>,
        params: &[Value],
        ctes: &CteMap,
    ) -> SqlResult<Rows> {
        let JoinGroups {
            sel,
            names,
            types,
            calls,
            kept,
            by,
            steps,
            mut groups,
            held: _held,
        } = found;
        let mut values = groups.take_values().into_iter();
        let width = kept.len();
        let rows = (0..groups.len).map(|group| {
            let row: Vec<Value> = match &by {
                GroupBy::Row { step, kept, .. } => match groups.rows[group] {
                    NONE => vec![Value::Null; width],
                    row => {
                        let rows = &steps.steps[*step].rows;
                        kept.iter().map(|c| rows.get_value(row, *c)).collect()
                    }
                },
                _ => values.by_ref().take(width).collect(),
            };
            let states = (groups.totals.iter_mut().zip(&calls))
                .map(|(totals, call)| totals.take(group, call))
                .collect();
            Ok((row, states))
        });
        let calls = (&calls[..], calls.len());
        let from = (&names[..], &types[..]);
        let (columns, rows) =
            self.rows_of_groups(&sel, calls, from, Some(&kept), rows, params, ctes)?;
        Ok((columns, apply_distinct(&sel, rows)?))
    }

    fn join_groups<'s>(
        &self,
        sel: &'s SelectStmt,
        params: &[Value],
        ctes: &CteMap,
    ) -> SqlResult<Option<JoinGroups<'s>>> {
        let Some(tables) = self.tables_of_join(sel, ctes)? else {
            return Ok(None);
        };
        let Some(driving) = largest_table(&tables) else {
            return Ok(None);
        };
        // What the select list needs of a group.
        let mut own_exprs: Vec<&Expr> = Vec::new();
        for item in &sel.projection {
            match item {
                SelectItem::Expr { expr, .. } => own_exprs.push(expr),
                _ => return Ok(None),
            }
        }
        if self.select_may_contain_srf(sel) {
            return Ok(None);
        }
        own_exprs.extend(&sel.having);
        let is_other = |e: &&Expr| contains_srf(e) || contains_subquery(e);
        if own_exprs.iter().any(is_other) || sel.having.as_ref().is_some_and(contains_window) {
            return Ok(None);
        }

        let Some(mut plan) = self.plan_join(sel, tables, driving, params, ctes)? else {
            return Ok(None);
        };
        plan.is_grouped = true;
        let table = &plan.tables[driving];
        let own = table.columns.clone();
        let (names, types) = (&plan.names[..], &plan.types[..]);
        sel.for_each_group_expr(&mut |e| own_exprs.push(e));
        for e in own_exprs {
            check_unambiguous(e, names)?;
        }
        let is_serializable =
            (self.tx.as_ref()).is_some_and(|tx| tx.isolation == IsolationLevel::Serializable);
        if is_serializable && !self.reads_all_rows(&plan, params)? {
            return Ok(None);
        }
        // With a `LEFT JOIN`, the plan does not know that `ON` alone may leave a few rows of a table.
        let on = plan.left_of_on();
        for (t, table) in plan.tables.iter().enumerate() {
            let of_table = on.iter().filter(|(of, _)| *of == t);
            let Some(condition) = of_table.map(|(_, c)| c.clone()).fold(None, and) else {
                continue;
            };
            match self.few_rows(table, Some(condition), params)? {
                Some((ScanPlan::SeqScan { .. }, _)) => {}
                Some(_) if !is_serializable => {}
                _ => return Ok(None),
            }
        }

        let resolved = self.resolve_select(sel, names, types, ctes)?;
        let sel = &*resolved;
        let group_by = resolve_group_by(sel, names)?;
        self.check_grouping(sel, &group_by, &group_by, &[], names, ctes)?;
        let mut calls: Vec<Expr> = Vec::new();
        for item in &sel.projection {
            if let SelectItem::Expr { expr, .. } = item {
                collect_aggregates(expr, &mut calls);
            }
        }
        if let Some(h) = &sel.having {
            collect_aggregates(h, &mut calls);
        }
        let env = RowEnv::empty(params, &self.branch);
        let mut aggregates = Vec::with_capacity(calls.len());
        for call in &calls {
            let Some(aggregate) = aggregate_of(call, (names, types), params, &env) else {
                return Ok(None);
            };
            aggregates.push(aggregate);
        }
        let mut exprs = Vec::with_capacity(group_by.len());
        for e in &group_by {
            match row_expr(e, names, params) {
                Some(expr) => exprs.push(expr),
                None => return Ok(None),
            }
        }
        // The conditions of the scan run on its threads.
        let own_names = &names[own.clone()];
        let conditions: Vec<Check> = (table.own.iter())
            .map(|c| (compile_expr(c, own_names, params), c.clone()))
            .collect();
        let may_run = |(compiled, c): &Check| compiled.is_some() || is_row_condition(c, names);
        if !plan.checks().chain(&conditions).all(may_run) {
            return Ok(None);
        }

        // The columns of the first row of a group that the select list uses.
        let mut with_calls = names.to_vec();
        with_calls.extend((0..calls.len()).map(|i| (None, placeholder("agg", i))));
        let mut kept = vec![false; with_calls.len()];
        let items = sel.projection.iter().filter_map(|item| match item {
            SelectItem::Expr { expr, .. } => Some(expr),
            _ => None,
        });
        for e in items.chain(&sel.having) {
            mark_columns(&rewrite_aggregates(e, &calls), &with_calls, &mut kept);
        }
        let kept: Vec<usize> = (0..names.len()).filter(|c| kept[*c]).collect();
        let mut grouped = vec![false; names.len()];
        (exprs.iter()).for_each(|(_, e)| mark_columns(e, names, &mut grouped));

        // Can the group be known from the row of one joined table?
        let is_of = |(at, columns): (usize, std::ops::Range<usize>)| {
            let twins = plan.twins(at);
            let is_in = |c: usize| columns.contains(&c) || twins.iter().any(|(l, _)| *l == c);
            let is_it =
                (0..names.len()).all(|c| !grouped[c] || is_in(c)) && kept.iter().all(|c| is_in(*c));
            is_it.then_some((at, twins))
        };
        let of_row = (grouped.contains(&true))
            .then(|| plan.columns_of_steps().enumerate().find_map(is_of))
            .flatten();

        let mut needed = plan.needed();
        for agg in &aggregates {
            if let Some(arg) = &agg.arg {
                mark_columns(&arg.1, names, &mut needed);
            }
            if let Some(filter) = &agg.filter {
                mark_columns(&filter.1, names, &mut needed);
            }
        }
        if of_row.is_none() {
            (exprs.iter()).for_each(|(_, e)| mark_columns(e, names, &mut needed));
            kept.iter().for_each(|c| needed[*c] = true);
        }
        if self.read_all_columns.get() {
            needed.fill(true);
        }
        let mut wanted = plan.wanted(&needed);
        (wanted.iter_mut().zip(&grouped)).for_each(|(w, used)| *w |= used);
        kept.iter().for_each(|c| wanted[*c] = true);
        #[cfg(test)]
        if let Some(name) = (self.forget_column.as_ref()).filter(|_| !self.read_all_columns.get()) {
            (wanted.iter_mut().zip(names)).for_each(|(w, (_, n))| *w &= n != name);
        }

        let condition = table.own.iter().cloned().fold(None, and);
        let range =
            self.primary_key_range((table.qual, &table.table), condition.as_ref(), params)?;
        let driving = Driving {
            table: table.table.clone(),
            range,
            rows: table.rows,
            own: own.clone(),
            wanted: wanted[own].to_vec(),
            condition,
            conditions,
        };
        // For a few rows, it is faster to look up those of the other tables.
        if !driving.conditions.is_empty() && !self.keeps_many(&driving, (names, types), params)? {
            return Ok(None);
        }
        for (t, rows) in plan.filtered_first() {
            if self.finds_few(t, rows, params)? {
                return Ok(None);
            }
        }
        if of_row.is_none() && self.has_many_groups(&driving, &exprs, (&kept, &aggregates))? {
            return Ok(None);
        }
        let held = Held::default();
        let (names, types) = (plan.names.clone(), plan.types.clone());
        let scratch: Vec<Value> = (plan.tables.iter())
            .flat_map(|t| row_not_loaded(t.table.id, t.table.columns.len()))
            .collect();
        for t in &plan.tables {
            self.with_view(|view| self.count_read(view, t.table.id, None))?;
        }
        let mut keep = needed.clone();
        (keep.iter_mut().zip(&grouped)).for_each(|(k, used)| *k |= used);
        kept.iter().for_each(|c| keep[*c] = true);
        if let Some((_, twins)) = &of_row {
            for &(_, r) in twins {
                keep[r] = true;
            }
        }
        if self.read_all_columns.get() {
            keep.fill(true);
        }
        let hashed = self.hash_tables(plan, (&mut needed, &wanted, &keep), params, &held)?;
        let Some(steps) = hashed else {
            return Ok(None);
        };
        let env = RowEnv {
            col_names: &names,
            types: &types,
            ..env
        };
        let by = match of_row {
            _ if exprs.is_empty() => GroupBy::All,
            None => {
                let kind = KeyKind::of(&exprs, &types);
                GroupBy::Values {
                    exprs,
                    kept: kept.clone(),
                    kind,
                }
            }
            Some((at, twins)) => {
                let (step, by) = (&steps.steps[at], (&exprs[..], &twins[..]));
                let Some((numbers, count)) = self.number_rows(step, by, &scratch, &env, &held)?
                else {
                    return Ok(None);
                };
                GroupBy::Row {
                    step: at,
                    numbers,
                    count,
                    kept: (kept.iter())
                        .map(|c| twins.iter().find(|(l, _)| l == c).map_or(c, |(_, r)| r))
                        .filter_map(|c| step.columns.iter().position(|s| s == c))
                        .collect(),
                }
            }
        };
        let fixed_parts =
            join_aggregates_need_fixed_parts(self, &calls, &aggregates, (&names, &types), ctes);
        let what = (&by, &aggregates[..]);
        let groups = match steps.have_no_match() {
            true => Some(Groups::new(&by, &aggregates)),
            false => self.fold_groups(driving, &steps, what, &scratch, &env, &held, fixed_parts)?,
        };
        let Some(mut groups) = groups else {
            return Ok(None);
        };
        // Without `GROUP BY`, there is one group even if there are no rows.
        if matches!(by, GroupBy::All) && groups.len == 0 {
            groups.add_group(&aggregates);
        }
        #[cfg(test)]
        tests::GROUPED.set(tests::GROUPED.get() + 1);

        Ok(Some(JoinGroups {
            sel: resolved,
            names,
            types,
            calls,
            kept,
            by,
            steps,
            groups,
            held,
        }))
    }

    /// Do the conditions on the largest table leave more than a few of its rows?
    fn keeps_many(
        &self,
        driving: &Driving,
        (names, types): (&[(Option<String>, String)], &[DataType]),
        params: &[Value],
    ) -> SqlResult<bool> {
        let of = driving.own.clone();
        let of = (&*driving.table, &names[of.clone()], &types[of]);
        let range = &driving.range;
        let parts = self.sample_filter(of, range, &driving.conditions, params, SAMPLED_ROWS)?;
        let read: usize = parts.iter().map(|p| p.0).sum();
        let kept: usize = parts.iter().map(|p| p.1).sum();
        // If they are all in one part, there may be only a few.
        let found_in = parts.iter().filter(|p| p.1 > 0).count();
        Ok(kept >= read / ROWS_PER_RESULT && found_in >= parts.len().min(2))
    }

    /// Does the filter of a joined table leave so few rows that the usual way looks up those of another
    /// one, which has `rows`?
    fn finds_few(&self, table: &JoinTable<'_>, rows: u64, params: &[Value]) -> SqlResult<bool> {
        // To read all of it does not take long, and then it is known.
        if table.rows < LEAST_ROWS_TO_LOOK as u64 {
            return Ok(false);
        }
        let names = column_bindings(&table.table, table.qual);
        let types = column_types(&table.table);
        let conditions: Vec<Check> = (table.own.iter())
            .map(|c| (compile_expr(c, &names, params), c.clone()))
            .collect();
        let condition = table.own.iter().cloned().fold(None, and);
        let range =
            self.primary_key_range((table.qual, &table.table), condition.as_ref(), params)?;
        let parts = self.sample_filter(
            (&table.table, &names, &types),
            &range,
            &conditions,
            params,
            FEW_SAMPLED_ROWS,
        )?;
        let read: usize = parts.iter().map(|p| p.0).sum();
        let kept: usize = parts.iter().map(|p| p.1).sum();
        let left = table.rows as f64 * (kept + 1) as f64 / (read + 1) as f64;
        let each = (rows as f64 / table.rows as f64).max(1.0);
        Ok(left * each <= max_lookup_cost(rows) as f64)
    }

    /// How many rows of each part were read, and how many of them meet the conditions.
    #[allow(clippy::type_complexity)]
    fn sample_filter(
        &self,
        (table, names, types): (&TableSchema, &[(Option<String>, String)], &[DataType]),
        range: &EncodedRange,
        conditions: &[Check],
        params: &[Value],
        rows: usize,
    ) -> SqlResult<Vec<(usize, usize)>> {
        let mut used = vec![false; names.len()];
        for (_, c) in conditions {
            mark_columns(c, names, &mut used);
        }
        let env = RowEnv {
            col_names: names,
            types,
            ..RowEnv::empty(params, &self.branch)
        };
        let interrupt = &*self.interrupt;
        self.sample(table, range, used, rows, |kept, row| {
            *kept += usize::from(match all_hold(conditions, row, &env) {
                Ok(is_kept) => is_kept,
                Err(
                    e @ (SqlError::ColumnNotRead { .. }
                    | SqlError::Store(_)
                    | SqlError::OutOfMemory(_)),
                ) => return Err(e),
                // Maybe there is no match for it.
                Err(_) => {
                    interrupt.check()?;
                    true
                }
            });
            Ok(())
        })
    }

    /// Does nearly every row of the largest table have a group of its own, and are these too many? Then
    /// the scan would be in vain. Only known if the groups follow from that table alone.
    fn has_many_groups(
        &self,
        driving: &Driving,
        exprs: &[Check],
        (kept, aggregates): (&[usize], &[Aggregate]),
    ) -> SqlResult<bool> {
        let own = driving.own.clone();
        let mut used = vec![false; own.end];
        (exprs.iter()).for_each(|(c, _)| {
            if let Some(c) = c {
                c.mark_cols(&mut used)
            }
        });
        let is_known = |(c, _): &Check| matches!(c, Some(CompiledExpr::Col(c)) if own.contains(c));
        if exprs.is_empty()
            || !exprs.iter().all(is_known)
            || !kept.iter().all(|c| own.contains(c))
            || !driving.conditions.is_empty()
            || driving.rows < ROWS_TO_SAMPLE
        {
            return Ok(false);
        }
        let look = |keys: &mut Vec<HashableValue>, row: &[Value]| {
            let key = |(c, _): &Check| match c {
                Some(CompiledExpr::Col(c)) => {
                    Ok(HashableValue::from_value(row[*c - own.start].loaded()?))
                }
                _ => Err(SqlError::internal("this is not a column")),
            };
            keys.push(match exprs {
                [expr] => key(expr)?,
                exprs => HashableValue::List(exprs.iter().map(key).collect::<SqlResult<_>>()?),
            });
            Ok(())
        };
        let used = used.split_off(own.start);
        let parts = self.sample(&driving.table, &driving.range, used, SAMPLED_ROWS, look)?;
        let read: usize = parts.iter().map(|p| p.1.len()).sum();
        let bytes: usize = parts.iter().flat_map(|p| &p.1).map(key_size).sum();
        let found: HashSet<&HashableValue> = parts.iter().flat_map(|p| &p.1).collect();
        // If rows have one of `n` groups by chance, about `read * read / 2n` have one that was there.
        let again = (read - found.len()).max(1) as f64;
        let groups = (read as f64 * read as f64 / 2.0 / again).min(driving.rows as f64);
        let each = size_of::<(HashableValue, u32)>()
            + bytes / read.max(1)
            + kept.len() * size_of::<Value>()
            + aggregates.len() * size_of::<i64>();
        // They need more than this, as a hash table is never full.
        Ok(groups * each as f64 > JOIN_MEMORY.per_query.load(Relaxed) as f64)
    }

    /// Look at the first `rows` of each part of a table, as similar ones may be next to each other. Returns
    /// how many were read. Of a row, only the `used` columns are there.
    fn sample<T: Default + Send>(
        &self,
        table: &TableSchema,
        range: &EncodedRange,
        used: Vec<bool>,
        rows: usize,
        look: impl Fn(&mut T, &[Value]) -> SqlResult<()> + Sync,
    ) -> SqlResult<Vec<(usize, T)>> {
        let width = used.len();
        let columns = Columns::new(table.id, used);
        let shorten = |row: &mut ValueReader<'_>| columns.shorten(row);
        let decoder = RowDecoder::new(table);
        let [start, end] =
            [&range.0, &range.1].map(|k| k.as_ref().map(|k| self.scope_physical_key(k)));
        let share_worker = thread_state::share_worker();
        let new_part = || (row_not_loaded(table.id, width), 0, T::default());
        let read = |(row, read, found): &mut (Vec<Value>, usize, T), _: &[u8], raw: &[u8]| {
            decoder.decode_into_mask(raw, &columns.wanted, columns.end, row)?;
            *read += 1;
            look(found, row)?;
            Ok::<_, SqlError>(*read < rows)
        };
        // What a transaction has not committed does not matter here.
        let source = self.read_source()?;
        let snapshot = source.snapshot();
        let range = (start.as_deref(), end.as_deref());
        let parts = snapshot
            .parallel_for_each_in_range_with_worker(
                range,
                Some(&shorten),
                ROW_COST,
                share_worker,
                new_part,
                read,
            )
            .map_err(scan_error)?;
        Ok(parts.into_iter().map(|p| (p.1, p.2)).collect())
    }

    /// Would the usual way read all rows of each table, or a range of its primary key? For
    /// `SERIALIZABLE`, it matters what was read, as another transaction may write the rest.
    fn reads_all_rows(&self, plan: &JoinPlan<'_>, params: &[Value]) -> SqlResult<bool> {
        if plan.has_lookup_key() {
            return Ok(false);
        }
        for t in plan.tables.iter().filter(|t| !t.own.is_empty()) {
            let reads_all = match self.few_rows(t, None, params)? {
                Some((ScanPlan::SeqScan { .. }, _)) => true,
                Some((ScanPlan::IndexRangeScan { index, .. }, _)) => index.is_none(),
                _ => false,
            };
            if !reads_all {
                return Ok(false);
            }
        }
        Ok(true)
    }

    /// The number of the group for each row of `step` and for its NULLs, and how many groups there are.
    /// `None` if that takes too much memory.
    fn number_rows(
        &self,
        step: &Step,
        (exprs, twins): (&[Check], &[(usize, usize)]),
        scratch: &[Value],
        env: &RowEnv<'_>,
        held: &Held,
    ) -> SqlResult<Option<(Vec<u32>, usize)>> {
        let count = step.rows.len();
        if !held.add((count + 1) * size_of::<u32>()) {
            return Ok(None);
        }
        let mut groups: GroupMap<HashableValue, u32> = new_group_map();
        let mut numbers = Vec::with_capacity(count + 1);
        let mut row = scratch.to_vec();
        let (mut bytes, mut all_bytes) = (0, 0);
        for i in 0..count + usize::from(step.keeps_all) {
            self.interrupt.tick()?;
            for (place, &c) in step.columns.iter().enumerate() {
                if !step.rows.has_col(place) {
                    continue;
                }
                match i < count {
                    true => step.rows.copy_value(i as u32, place, &mut row[c]),
                    false => row[c] = Value::Null,
                }
            }
            for &(l, r) in twins {
                row[l] = row[r].clone();
            }
            let key = group_key(exprs, &row, env)?;
            let next = groups.len() as u32;
            let number = *groups.entry(key).or_insert_with_key(|key| {
                bytes += key_size(key) + 2 * size_of::<(HashableValue, u32)>();
                next
            });
            numbers.push(number);
            if bytes >= COUNTED_BYTES {
                all_bytes += bytes;
                if !held.add(std::mem::take(&mut bytes)) {
                    return Ok(None);
                }
            }
        }
        held.free(all_bytes);
        Ok(Some((numbers, groups.len())))
    }

    /// Read the largest table and put its rows with their matches in groups. `None` if that takes too much
    /// memory.
    #[allow(clippy::too_many_arguments)]
    fn fold_groups(
        &self,
        driving: Driving,
        steps: &Steps,
        (by, aggregates): (&GroupBy, &[Aggregate]),
        scratch: &[Value],
        env: &RowEnv<'_>,
        held: &Held,
        fixed_parts: bool,
    ) -> SqlResult<Option<Groups>> {
        let own = driving.own.clone();
        let own_env = RowEnv {
            col_names: &env.col_names[own.clone()],
            types: &env.types[own.clone()],
            ..*env
        };
        let mut columns = Columns::new(driving.table.id, driving.wanted.clone());
        if let Some(where_clause) = &driving.condition {
            columns = columns.with_filter(LazyFilter {
                where_clause,
                table: &driving.table,
                names: own_env.col_names,
                params: env.params,
                made: OnceLock::new(),
            });
        }
        let decoder = RowDecoder::new(&driving.table);
        let interrupt = &*self.interrupt;
        let too_large = || SqlError::internal("these groups take too much memory");
        // About how many rows the scan reads in total and per part.
        let total_rows = match &driving.condition {
            None => driving.rows,
            Some(_) => {
                let (start, end) = (driving.range.0.as_deref(), driving.range.1.as_deref());
                self.with_view(|v| rough_size(v, start, end, FEW_PENDING_WRITES))?
            }
        };
        let total_rows = usize::try_from(total_rows).unwrap_or(usize::MAX);
        let rows_per_part = total_rows / PARTS;
        let most = JOIN_MEMORY.per_query.load(Relaxed) as f64;
        let tables = held.now();
        let live_parts = AtomicUsize::new(0);
        let new_part = || {
            live_parts.fetch_add(1, Relaxed);
            Part {
                row: scratch.to_vec(),
                matches: Matches::default(),
                groups: Groups::new(by, aggregates),
                counted: 0,
                read: 0,
                look_at: match rows_per_part >= LEAST_ROWS_TO_LOOK {
                    true => rows_per_part / FIRST_LOOK,
                    false => usize::MAX,
                },
                before: 0,
            }
        };
        let read = |part: &mut Part, raw: &[u8]| {
            if part.read == part.look_at {
                let now = part.groups.len;
                let live = if fixed_parts {
                    PARTS
                } else {
                    live_parts.load(Relaxed).max(1)
                };
                let est_rows = total_rows / live;
                if part.before > 0 && part.read < est_rows {
                    let groups = expected_groups(part.read, part.before, now, est_rows);
                    let fixed = part.groups.fixed_size() as f64;
                    let each = (part.groups.size() as f64 - fixed) / now as f64;
                    // The number of rows is an estimate, so this has to be clear.
                    if tables as f64 + (fixed + groups * each) * live as f64 > most * 1.25 {
                        return Err(too_large());
                    }
                }
                (part.before, part.look_at) = (now, 2 * part.read);
            }
            part.read += 1;
            let own_row = &mut part.row[own.clone()];
            decoder.decode_into_mask(raw, &columns.wanted, columns.end, own_row)?;
            let failed = match all_hold(&driving.conditions, own_row, &own_env) {
                Ok(true) => false,
                Ok(false) => return Ok(()),
                Err(
                    e @ (SqlError::ColumnNotRead { .. }
                    | SqlError::Store(_)
                    | SqlError::OutOfMemory(_)),
                ) => return Err(e),
                // Maybe there is no match for it.
                Err(_) => {
                    interrupt.check()?;
                    true
                }
            };
            part.matches.begin(failed);
            while part.matches.next(steps, &mut part.row, env, interrupt)? {
                let (groups, row) = (&mut part.groups, &part.row[..]);
                let (count, bytes) = (groups.len, groups.allocated);
                let group = groups.find(by, aggregates, &part.matches, row, env)?;
                groups.add(group, aggregates, row, env)?;
                if (count, bytes) != (groups.len, groups.allocated) {
                    let size = groups.size();
                    if size > part.counted + COUNTED_BYTES {
                        if !held.add(size - part.counted) {
                            return Err(too_large());
                        }
                        part.counted = size;
                    }
                }
            }
            Ok(())
        };
        // If one part fails, the others are of no use.
        let failure = OnceLock::new();
        let read = |part: &mut Part, raw: &[u8]| {
            if failure.get().is_some() {
                return Err(SqlError::internal("another thread has failed"));
            }
            read(part, raw).map_err(|e| {
                let _ = failure.set(e);
                SqlError::internal("this thread has failed")
            })
        };
        if !fixed_parts {
            let merged = self.fold_keyed_range_merged(
                driving.range,
                Some(&columns),
                ROW_COST,
                new_part,
                |part, _, raw| read(part, raw),
                |dst, src| {
                    if failure.get().is_some() {
                        return Err(SqlError::internal("another thread has failed"));
                    }
                    let res = (|| {
                        dst.groups.merge(src.groups, aggregates, interrupt, true)?;
                        live_parts.fetch_sub(1, Relaxed);
                        // Only what is left of both parts counts.
                        dst.counted += src.counted;
                        let size = dst.groups.size();
                        if size > dst.counted && !held.add(size - dst.counted) {
                            return Err(too_large());
                        }
                        held.free(dst.counted.saturating_sub(size));
                        dst.counted = size;
                        Ok(())
                    })();
                    res.map_err(|e| {
                        let _ = failure.set(e);
                        SqlError::internal("this thread has failed")
                    })
                },
            );
            if let Some(e) = failure.into_inner() {
                return Err(e);
            }
            return Ok(Some(match merged? {
                Some(part) => part.groups,
                None => Groups::new(by, aggregates),
            }));
        }
        let parts = self.fold_keyed_range(
            driving.range,
            None,
            Some(&columns),
            ROW_COST,
            new_part,
            |part, _, raw| read(part, raw),
        );
        if let Some(e) = failure.into_inner() {
            return Err(e);
        }
        let mut parts = parts?.into_iter();
        let Some(first) = parts.next() else {
            return Ok(Some(Groups::new(by, aggregates)));
        };
        let (mut groups, mut counted) = (first.groups, first.counted);
        for part in parts {
            groups.merge(part.groups, aggregates, interrupt, true)?;
            // Only what is left of both parts counts.
            counted += part.counted;
            let size = groups.size();
            if size > counted && !held.add(size - counted) {
                return Ok(None);
            }
            held.free(counted.saturating_sub(size));
            counted = size;
        }
        Ok(Some(groups))
    }
}

/// The groups of a join, and what is needed to make rows of them.
struct JoinGroups<'s> {
    sel: Cow<'s, SelectStmt>,
    /// The columns of a joined row, and which of them `groups` have.
    names: Vec<(Option<String>, String)>,
    types: Vec<DataType>,
    kept: Vec<usize>,
    /// The aggregates.
    calls: Vec<Expr>,
    by: GroupBy,
    steps: Steps,
    groups: Groups,
    held: Held,
}

/// How to read the largest table.
struct Driving {
    table: Arc<TableSchema>,
    range: EncodedRange,
    /// Roughly how many it has.
    rows: u64,
    /// Where its columns are in a joined row, and which of them to read.
    own: std::ops::Range<usize>,
    wanted: Vec<bool>,
    condition: Option<Expr>,
    conditions: Vec<Check>,
}

/// True if any aggregate in a grouped join can vary with part boundaries (float/interval/untyped
/// `sum`/`avg`), so it keeps the fixed 8-part merge order regardless of load.
fn join_aggregates_need_fixed_parts(
    session: &Session,
    calls: &[Expr],
    aggregates: &[Aggregate],
    (names, types): (&[(Option<String>, String)], &[DataType]),
    ctes: &CteMap,
) -> bool {
    for (call, agg) in calls.iter().zip(aggregates) {
        if matches!(agg.what, What::Rows | What::Ints { .. }) {
            continue;
        }
        if is_call(call, "sum") || is_call(call, "avg") {
            let ty = agg.arg.as_ref().and_then(|(_, e)| {
                session.with_types(names, types, ctes, |env| static_type(e, env))
            });
            if !matches!(
                ty,
                Some(DataType::Int2 | DataType::Int4 | DataType::Int8 | DataType::Numeric)
            ) {
                return true;
            }
        }
    }
    false
}

/// The table to read: the largest one, or with a `LEFT JOIN` the first one if that is the largest.
fn largest_table(tables: &[JoinTable<'_>]) -> Option<usize> {
    // The first one of the same size.
    let largest = (0..tables.len()).max_by_key(|&t| (tables[t].rows, std::cmp::Reverse(t)))?;
    let has_left = tables.iter().any(|t| t.keeps_all);
    (tables[largest].rows >= LEAST_ROWS && (largest == 0 || !has_left)).then_some(largest)
}

/// `None` for those that the usual way has to compute.
fn aggregate_of(
    call: &Expr,
    (names, types): (&[(Option<String>, String)], &[DataType]),
    params: &[Value],
    env: &RowEnv<'_>,
) -> Option<Aggregate> {
    let Expr::Function {
        name,
        args,
        distinct: false,
        over: None,
        filter,
        order_by,
        function_id: None,
    } = call
    else {
        return None;
    };
    let is_known = [
        "count", "sum", "avg", "min", "max", "bool_and", "bool_or", "every", "bit_and", "bit_or",
        "bit_xor",
    ]
    .contains(&&*name.to_ascii_lowercase());
    if !is_known || !order_by.is_empty() || args.len() > 1 {
        return None;
    }
    let is_count = is_call(call, "count");
    let arg = match args.first() {
        None | Some(Expr::Wildcard) if is_count => None,
        None => return None,
        Some(arg) => Some(row_expr(arg, names, params)?),
    };
    let filter = match filter {
        None => None,
        Some(f) => Some(Box::new(row_expr(f, names, params)?)),
    };
    let is_int = |c: &usize| {
        use DataType::{Int2, Int4, Int8};
        matches!(types[*c], Int2 | Int4 | Int8)
    };
    let what = match &arg {
        _ if is_count => What::Rows,
        Some((Some(CompiledExpr::Col(c)), _))
            if is_int(c) && (is_call(call, "sum") || is_call(call, "avg")) =>
        {
            What::Ints {
                is_avg: is_call(call, "avg"),
            }
        }
        _ => What::Any(make_agg_state(call, env)),
    };
    Some(Aggregate { arg, filter, what })
}

/// Build an [`Aggregate`] for a single-table streaming aggregate whose argument is a pure row
/// expression (or `None` for `count(*)`).
pub(super) fn streaming_aggregate_of(
    call: &Expr,
    arg: Option<Check>,
    filter: Option<Check>,
    types: &[DataType],
    env: &RowEnv<'_>,
) -> Aggregate {
    let distinct = matches!(call, Expr::Function { distinct: true, .. });
    let is_int = |c: &usize| {
        use DataType::{Int2, Int4, Int8};
        matches!(types[*c], Int2 | Int4 | Int8)
    };
    let what = if !distinct && is_call(call, "count") {
        What::Rows
    } else if !distinct
        && (is_call(call, "sum") || is_call(call, "avg"))
        && matches!(&arg, Some((Some(CompiledExpr::Col(c)), _)) if is_int(c))
    {
        What::Ints {
            is_avg: is_call(call, "avg"),
        }
    } else {
        What::Any(make_streaming_agg_state(call, env))
    };
    Aggregate {
        arg,
        filter: filter.map(Box::new),
        what,
    }
}

#[cfg(test)]
#[path = "join_groups_tests.rs"]
mod tests;
