//! Streaming parallel top-k per group (`k = 1` and `2 <= k <= 8`) for unindexed `DISTINCT ON`
//! and `row_number() OVER (PARTITION BY ... ORDER BY ...) ... WHERE rn <= k` queries.
//!
//! Pass 1 scans the table via [`Session::fold_keyed_range_merged`] (reusing [`join_groups::Groups`]
//! for key -> group_id mapping with `foldhash`), decoding only `WHERE`, partition, and order
//! columns and keeping at most `k` compact `(order_key, KeySlot)` winners per group. Because parts
//! scan and merge in strictly ascending physical `row_key` order, strict `<` reproduces exact
//! stable tie-breaking without sequence numbers.
//!
//! When every projected column is covered by canonical partition/order columns, winning rows are
//! reconstructed directly from Pass 1 (`Groups::take_values()` + `Winners`) with zero Pass 2
//! lookups. Otherwise Pass 2 drops the hash index, sorts winning keys ascending, and fetches
//! projected columns from the same snapshot + overlay via [`Session::with_scan_view`] and
//! [`ReadAhead`].

use std::sync::atomic::{AtomicU8, AtomicUsize, Ordering::Relaxed};

use super::group_skip::{GroupRow, GroupSkipResult};
use super::hashed_rows::{COUNTED_BYTES, Held, PER_ALLOCATION, allocated};
use super::join_groups::{GroupBy, Groups, KeyKind, expected_groups, row_expr};
use super::parallel_filter::ROW_COST;
use super::stream::{Check, all_hold, mark_columns};
use super::window_order_limit::table_col;
use super::*;

/// Minimum estimated rows before using streaming per-group top-k (small tables stay on general path).
pub(super) const MIN_TABLE_ROWS: u64 = 2_000;
/// Maximum per-group rank `k` handled by streaming top-k (sorted list; larger `k` uses general path).
pub(super) const MAX_PER_GROUP: usize = 8;

/// Maximum inline `KeySlot` bytes (15 bytes fits 5-byte `row_prefix` + Int2/4/8, Date, Timestamp,
/// Timestamptz, Oid, or no-PK rowid with zero heap allocations).
const INLINE_KEY_MAX: usize = 15;
const SPILL_TAG: u8 = u8::MAX;

/// Periodic live-check stride in matched rows (must be a power of two).
const SUB_WINDOW: usize = 16_384;
/// Minimum matched rows before checking the recent-window uniqueness rate (112k rows lets strided
/// 100k-group tables finish their first 100k-row cycle so their recent-window growth drops to ~10%,
/// while strided 200k+/1M/worst-order tails stay >80% new and bail out immediately).
const RECENT_CHECK_MIN_ROWS: usize = 7 * SUB_WINDOW;
/// Group count above which a >80% recent-window growth rate triggers an immediate high-cardinality
/// bail-out.
const HIGH_CARD_GROUPS_CUTOFF: usize = 105_000;

const BAIL_NONE: u8 = 0;
const BAIL_LIMIT: u8 = 1;
const BAIL_ERROR: u8 = 2;

#[cfg(test)]
thread_local! {
    /// Counts executions completed by the streaming top-k per group path.
    pub(crate) static GROUP_TOPK_HITS: Cell<usize> = const { Cell::new(0) };
    /// Forces streaming top-k off so tests can compare against the general path.
    pub(crate) static DISABLE_GROUP_TOPK: Cell<bool> = const { Cell::new(false) };
    /// Optional test hook invoked right before Pass 1 starts.
    pub(crate) static BEFORE_GROUP_TOPK_SCAN: RefCell<Option<Box<dyn FnMut()>>> = const { RefCell::new(None) };
    /// Optional per-thread memory limit override for race-free bail-out tests.
    pub(crate) static GROUP_TOPK_MEM_LIMIT: Cell<usize> = const { Cell::new(usize::MAX) };
}

/// Request for a streaming unindexed top-k per group scan.
pub(super) struct GroupTopKSpec<'a> {
    pub(super) table: &'a TableSchema,
    pub(super) alias: Option<&'a str>,
    pub(super) qual: &'a str,
    pub(super) partition_cols: &'a [usize],
    pub(super) order_by: &'a [OrderByExpr],
    pub(super) where_clause: Option<&'a Expr>,
    pub(super) per_group: usize,
    pub(super) base: &'a ScanPlan,
    pub(super) out_mask: &'a [bool],
    pub(super) params: &'a [Value],
    pub(super) rough_rows: u64,
}

/// Compact 16-byte `Copy` handle for a logical `row_key`. Keys up to 15 bytes (including all
/// integer, timestamp, date, and no-PK tables) stay inline with zero heap allocations; longer keys
/// (UUID or wide `TEXT` primary keys) spill into [`KeyArena`].
#[derive(Clone, Copy)]
struct KeySlot {
    tag: u8,
    data: [u8; INLINE_KEY_MAX],
}

const _: () = assert!(size_of::<KeySlot>() == 16);

impl KeySlot {
    const EMPTY: Self = Self {
        tag: 0,
        data: [0; INLINE_KEY_MAX],
    };

    #[inline]
    fn is_spilled(self) -> bool {
        self.tag == SPILL_TAG
    }

    #[inline]
    fn spill_idx(self) -> u32 {
        u32::from_ne_bytes([self.data[0], self.data[1], self.data[2], self.data[3]])
    }

    #[inline]
    fn from_inline(bytes: &[u8]) -> Self {
        let mut data = [0u8; INLINE_KEY_MAX];
        data[..bytes.len()].copy_from_slice(bytes);
        Self {
            tag: bytes.len() as u8,
            data,
        }
    }

    #[inline]
    fn from_spill(idx: u32) -> Self {
        let mut data = [0u8; INLINE_KEY_MAX];
        data[0..4].copy_from_slice(&idx.to_ne_bytes());
        Self {
            tag: SPILL_TAG,
            data,
        }
    }
}

/// Side arena storing logical keys longer than [`INLINE_KEY_MAX`] bytes, with a freelist so
/// repeated replacements (e.g. rising `b` on a wide `TEXT` PK) never accumulate dead slots.
#[derive(Default)]
struct KeyArena {
    spilled: Vec<Box<[u8]>>,
    free: Vec<u32>,
    alloc: usize,
}

impl KeyArena {
    #[inline]
    fn byte_size(&self) -> usize {
        self.spilled.capacity() * size_of::<Box<[u8]>>()
            + self.free.capacity() * size_of::<u32>()
            + self.alloc
    }

    #[inline]
    fn intern(&mut self, bytes: &[u8]) -> KeySlot {
        if bytes.len() <= INLINE_KEY_MAX {
            return KeySlot::from_inline(bytes);
        }
        let boxed: Box<[u8]> = bytes.to_vec().into_boxed_slice();
        self.alloc += boxed.len() + PER_ALLOCATION;
        if let Some(idx) = self.free.pop() {
            self.spilled[idx as usize] = boxed;
            KeySlot::from_spill(idx)
        } else {
            let idx = self.spilled.len() as u32;
            self.spilled.push(boxed);
            KeySlot::from_spill(idx)
        }
    }

    #[inline]
    fn free_slot(&mut self, slot: KeySlot) {
        if !slot.is_spilled() {
            return;
        }
        let idx = slot.spill_idx();
        let old = std::mem::replace(&mut self.spilled[idx as usize], Box::new([]));
        if !old.is_empty() {
            self.alloc = self.alloc.saturating_sub(old.len() + PER_ALLOCATION);
        }
        self.free.push(idx);
    }

    #[inline]
    fn replace(&mut self, slot: &mut KeySlot, bytes: &[u8]) {
        if !slot.is_spilled() && bytes.len() <= INLINE_KEY_MAX {
            *slot = KeySlot::from_inline(bytes);
            return;
        }
        self.free_slot(*slot);
        *slot = self.intern(bytes);
    }

    #[inline]
    fn get<'a>(&'a self, slot: &'a KeySlot) -> &'a [u8] {
        if slot.is_spilled() {
            &self.spilled[slot.spill_idx() as usize]
        } else {
            &slot.data[..usize::from(slot.tag)]
        }
    }

    #[inline]
    fn import(&mut self, slot: KeySlot, src: &Self) -> KeySlot {
        if !slot.is_spilled() {
            return slot;
        }
        self.intern(src.get(&slot))
    }
}

/// Exact `Value` variant whose ordering is provably equal to `i64::cmp` in [`Value::cmp_sql`].
#[derive(Clone, Copy, PartialEq, Eq)]
enum I64OrderKind {
    Int64,
    Timestamp,
    LocalTimestamp,
    Date,
}

impl I64OrderKind {
    fn of(dt: &DataType) -> Option<Self> {
        match dt {
            DataType::Int2 | DataType::Int4 | DataType::Int8 | DataType::Oid => Some(Self::Int64),
            DataType::Timestamptz => Some(Self::Timestamp),
            DataType::Timestamp => Some(Self::LocalTimestamp),
            DataType::Date => Some(Self::Date),
            _ => None,
        }
    }

    #[inline]
    fn extract(self, v: &Value) -> Option<Option<i64>> {
        match (self, v) {
            (_, Value::Null) => Some(None),
            (Self::Int64, Value::Int64(n))
            | (Self::Timestamp, Value::Timestamp(n))
            | (Self::LocalTimestamp, Value::LocalTimestamp(n)) => Some(Some(*n)),
            (Self::Date, Value::Date(d)) => Some(Some(i64::from(*d))),
            _ => None,
        }
    }

    #[inline]
    fn to_value(self, v: Option<i64>) -> Value {
        match (self, v) {
            (_, None) => Value::Null,
            (Self::Int64, Some(n)) => Value::Int64(n),
            (Self::Timestamp, Some(n)) => Value::Timestamp(n),
            (Self::LocalTimestamp, Some(n)) => Value::LocalTimestamp(n),
            (Self::Date, Some(n)) => Value::Date(n as i32),
        }
    }
}

#[derive(Clone, Copy)]
struct I64Order {
    col: usize,
    kind: I64OrderKind,
    asc: bool,
    nulls_first: bool,
}

impl I64Order {
    #[inline]
    fn cmp(self, a: Option<i64>, b: Option<i64>) -> Ordering {
        match (a, b) {
            (None, None) => Ordering::Equal,
            (None, Some(_)) => {
                if self.nulls_first {
                    Ordering::Less
                } else {
                    Ordering::Greater
                }
            }
            (Some(_), None) => {
                if self.nulls_first {
                    Ordering::Greater
                } else {
                    Ordering::Less
                }
            }
            (Some(x), Some(y)) => {
                let o = x.cmp(&y);
                if self.asc { o } else { o.reverse() }
            }
        }
    }

    #[inline]
    fn is_better(self, cand: Option<i64>, cur: Option<i64>) -> bool {
        self.cmp(cand, cur) == Ordering::Less
    }

    fn as_general(self) -> GeneralOrderCol {
        GeneralOrderCol {
            col: self.col,
            asc: self.asc,
            nulls_first: Some(self.nulls_first),
        }
    }
}

#[derive(Clone, Copy)]
struct GeneralOrderCol {
    col: usize,
    asc: bool,
    nulls_first: Option<bool>,
}

#[inline]
fn cmp_row_vs_order(row: &[Value], cur: &[Value], specs: &[GeneralOrderCol]) -> Ordering {
    for (spec, cur_v) in specs.iter().zip(cur) {
        let ord = compare_order_values(&row[spec.col], cur_v, spec.asc, spec.nulls_first);
        if ord.is_ne() {
            return ord;
        }
    }
    Ordering::Equal
}

#[inline]
fn cmp_orders(a: &[Value], b: &[Value], specs: &[GeneralOrderCol]) -> Ordering {
    for ((av, bv), spec) in a.iter().zip(b).zip(specs) {
        let ord = compare_order_values(av, bv, spec.asc, spec.nulls_first);
        if ord.is_ne() {
            return ord;
        }
    }
    Ordering::Equal
}

fn order_alloc_bytes(vals: &[Value]) -> usize {
    std::mem::size_of_val(vals)
        + PER_ALLOCATION
        + vals
            .iter()
            .map(|v| allocated(v).unwrap_or(64))
            .sum::<usize>()
}

/// True when equal values of `dt` always have identical `Value` spelling, so Pass 1's key map
/// preserves the winning row's exact display value without needing Pass 2 to re-read it.
fn is_canonical_key_type(dt: &DataType) -> bool {
    matches!(
        dt,
        DataType::Bool
            | DataType::Int2
            | DataType::Int4
            | DataType::Int8
            | DataType::Oid
            | DataType::Date
            | DataType::Timestamp
            | DataType::Timestamptz
            | DataType::Uuid
            | DataType::Text
    )
}

fn extract_order_box(row: &[Value], specs: &[GeneralOrderCol]) -> (Box<[Value]>, usize) {
    let vals: Box<[Value]> = specs.iter().map(|s| row[s.col].clone()).collect();
    let bytes = order_alloc_bytes(&vals);
    (vals, bytes)
}

/// Grow group-aligned flat buffers for [`Winners::ManyI64`] in power-of-2 group steps so `orders`
/// and `keys` (stride `k`) never overshoot to `next_power_of_two(groups * k)`.
#[inline]
fn grow_many_i64(
    k: usize,
    orders: &mut Vec<i64>,
    keys: &mut Vec<KeySlot>,
    lens: &mut Vec<u8>,
    null_masks: &mut Vec<u8>,
) {
    if lens.len() < lens.capacity() {
        return;
    }
    let next_groups = (lens.capacity() * 2).max(16);
    lens.reserve_exact(next_groups - lens.len());
    null_masks.reserve_exact(next_groups - null_masks.len());
    let next_slots = next_groups * k;
    if next_slots > orders.capacity() {
        orders.reserve_exact(next_slots - orders.len());
    }
    if next_slots > keys.capacity() {
        keys.reserve_exact(next_slots - keys.len());
    }
}

/// Estimate per-group bytes in one worker's `Groups` + `Winners` for upfront stats pruning.
fn estimated_bytes_per_group(
    kind: &KeyKind,
    per_group: usize,
    order_cols: &[GeneralOrderCol],
    types: &[DataType],
) -> usize {
    let group_entry = match kind {
        KeyKind::Int(..) => 22,
        KeyKind::Uuid(_) => 26,
        KeyKind::Text(_) => 64,
        KeyKind::Multi | KeyKind::Any => 96,
    };
    let i64_order = matches!(order_cols, [one] if I64OrderKind::of(&types[one.col]).is_some());
    let winner_entry = if order_cols.is_empty() {
        if per_group == 1 {
            size_of::<KeySlot>()
        } else {
            size_of::<Vec<KeySlot>>() + per_group * size_of::<KeySlot>() + PER_ALLOCATION
        }
    } else if i64_order {
        if per_group == 1 {
            size_of::<i64>() + size_of::<u8>() + size_of::<KeySlot>()
        } else {
            per_group * (size_of::<i64>() + size_of::<KeySlot>()) + 2
        }
    } else if per_group == 1 {
        size_of::<Box<[Value]>>()
            + size_of::<KeySlot>()
            + order_cols.len() * size_of::<Value>()
            + PER_ALLOCATION
    } else {
        size_of::<Vec<(Box<[Value]>, KeySlot)>>()
            + per_group
                * (size_of::<(Box<[Value]>, KeySlot)>()
                    + order_cols.len() * size_of::<Value>()
                    + PER_ALLOCATION)
            + PER_ALLOCATION
    };
    group_entry + winner_entry
}

/// Per-group winner storage indexed by `group_id` from [`Groups`].
enum Winners {
    /// Empty inner `ORDER BY`, `k = 1`: first row per group in ascending `row_key` order.
    FirstOnly { keys: Vec<KeySlot> },
    /// Empty inner `ORDER BY`, `2 <= k <= 8`: first `k` rows per group in ascending `row_key` order.
    FirstK {
        k: usize,
        slots: Vec<Vec<KeySlot>>,
        alloc: usize,
    },
    /// `k = 1`, single i64-order-equivalent column (flat arrays, 25 B/group).
    OneI64 {
        spec: I64Order,
        orders: Vec<i64>,
        nulls: Vec<u8>,
        keys: Vec<KeySlot>,
    },
    /// `k = 1`, general order columns (flat arrays, zero per-group Vecs).
    OneGeneral {
        specs: Vec<GeneralOrderCol>,
        orders: Vec<Box<[Value]>>,
        keys: Vec<KeySlot>,
        alloc: usize,
    },
    /// `2 <= k <= 8`, single i64-order-equivalent column (flat stride-`k` arrays, zero per-group
    /// heap allocations; `null_masks[g]` bit `j` is set iff slot `j` is `NULL`).
    ManyI64 {
        k: usize,
        spec: I64Order,
        orders: Vec<i64>,
        keys: Vec<KeySlot>,
        lens: Vec<u8>,
        null_masks: Vec<u8>,
    },
    /// `2 <= k <= 8`, general order columns (sorted list per group).
    ManyGeneral {
        k: usize,
        specs: Vec<GeneralOrderCol>,
        slots: Vec<Vec<(Box<[Value]>, KeySlot)>>,
        alloc: usize,
    },
}

impl Winners {
    fn new(per_group: usize, order_cols: &[GeneralOrderCol], types: &[DataType]) -> Self {
        if order_cols.is_empty() {
            return if per_group == 1 {
                Self::FirstOnly { keys: Vec::new() }
            } else {
                Self::FirstK {
                    k: per_group,
                    slots: Vec::new(),
                    alloc: 0,
                }
            };
        }
        let i64_spec = match order_cols {
            [one] => I64OrderKind::of(&types[one.col]).map(|kind| I64Order {
                col: one.col,
                kind,
                asc: one.asc,
                nulls_first: one.nulls_first.unwrap_or(!one.asc),
            }),
            _ => None,
        };
        match (per_group, i64_spec) {
            (1, Some(spec)) => Self::OneI64 {
                spec,
                orders: Vec::new(),
                nulls: Vec::new(),
                keys: Vec::new(),
            },
            (1, None) => Self::OneGeneral {
                specs: order_cols.to_vec(),
                orders: Vec::new(),
                keys: Vec::new(),
                alloc: 0,
            },
            (k, Some(spec)) => Self::ManyI64 {
                k,
                spec,
                orders: Vec::new(),
                keys: Vec::new(),
                lens: Vec::new(),
                null_masks: Vec::new(),
            },
            (k, None) => Self::ManyGeneral {
                k,
                specs: order_cols.to_vec(),
                slots: Vec::new(),
                alloc: 0,
            },
        }
    }

    /// Real allocated capacity across all owned buffers (excluding [`KeyArena`], counted on `Part`).
    fn byte_size(&self) -> usize {
        match self {
            Self::FirstOnly { keys } => keys.capacity() * size_of::<KeySlot>(),
            Self::FirstK { slots, alloc, .. } => {
                slots.capacity() * size_of::<Vec<KeySlot>>() + *alloc
            }
            Self::OneI64 {
                orders,
                nulls,
                keys,
                ..
            } => {
                orders.capacity() * size_of::<i64>()
                    + nulls.capacity() * size_of::<u8>()
                    + keys.capacity() * size_of::<KeySlot>()
            }
            Self::OneGeneral {
                orders,
                keys,
                alloc,
                ..
            } => {
                orders.capacity() * size_of::<Box<[Value]>>()
                    + keys.capacity() * size_of::<KeySlot>()
                    + *alloc
            }
            Self::ManyI64 {
                orders,
                keys,
                lens,
                null_masks,
                ..
            } => {
                orders.capacity() * size_of::<i64>()
                    + keys.capacity() * size_of::<KeySlot>()
                    + lens.capacity() * size_of::<u8>()
                    + null_masks.capacity() * size_of::<u8>()
            }
            Self::ManyGeneral { slots, alloc, .. } => {
                slots.capacity() * size_of::<Vec<(Box<[Value]>, KeySlot)>>() + *alloc
            }
        }
    }

    #[cold]
    fn promote_to_general(&mut self) {
        let placeholder = Self::FirstOnly { keys: Vec::new() };
        let next = match std::mem::replace(self, placeholder) {
            Self::OneI64 {
                spec,
                orders,
                nulls,
                keys,
            } => {
                let mut alloc = 0usize;
                let mut g_orders = Vec::with_capacity(orders.len());
                for (o, is_null) in orders.into_iter().zip(nulls) {
                    let ord = (is_null == 0).then_some(o);
                    let b: Box<[Value]> = Box::new([spec.kind.to_value(ord)]);
                    alloc += order_alloc_bytes(&b);
                    g_orders.push(b);
                }
                Self::OneGeneral {
                    specs: vec![spec.as_general()],
                    orders: g_orders,
                    keys,
                    alloc,
                }
            }
            Self::ManyI64 {
                k,
                spec,
                orders,
                keys,
                lens,
                null_masks,
            } => {
                let mut alloc = 0usize;
                let mut g_slots = Vec::with_capacity(lens.len());
                for (g, (&len, &mask)) in lens.iter().zip(&null_masks).enumerate() {
                    let n = usize::from(len);
                    let base = g * k;
                    let mut glist = Vec::with_capacity(n);
                    alloc +=
                        glist.capacity() * size_of::<(Box<[Value]>, KeySlot)>() + PER_ALLOCATION;
                    for j in 0..n {
                        let ord = ((mask & (1u8 << j)) == 0).then_some(orders[base + j]);
                        let b: Box<[Value]> = Box::new([spec.kind.to_value(ord)]);
                        alloc += order_alloc_bytes(&b);
                        glist.push((b, keys[base + j]));
                    }
                    g_slots.push(glist);
                }
                Self::ManyGeneral {
                    k,
                    specs: vec![spec.as_general()],
                    slots: g_slots,
                    alloc,
                }
            }
            other => other,
        };
        *self = next;
    }

    /// Observe `row` at `logical_key` for group `g` (strictly ascending `logical_key` order).
    #[inline]
    fn observe(&mut self, arena: &mut KeyArena, g: usize, row: &[Value], logical_key: &[u8]) {
        match self {
            Self::FirstOnly { keys } => {
                if g == keys.len() {
                    keys.push(arena.intern(logical_key));
                }
            }
            Self::FirstK { k, slots, alloc } => {
                if g == slots.len() {
                    let list = vec![arena.intern(logical_key)];
                    *alloc += list.capacity() * size_of::<KeySlot>() + PER_ALLOCATION;
                    slots.push(list);
                } else if slots[g].len() < *k {
                    let list = &mut slots[g];
                    let old_cap = list.capacity();
                    list.push(arena.intern(logical_key));
                    *alloc += list.capacity().saturating_sub(old_cap) * size_of::<KeySlot>();
                }
            }
            Self::OneI64 {
                spec,
                orders,
                nulls,
                keys,
            } => {
                let Some(ord) = spec.kind.extract(&row[spec.col]) else {
                    self.promote_to_general();
                    self.observe(arena, g, row, logical_key);
                    return;
                };
                if g == orders.len() {
                    orders.push(ord.unwrap_or(0));
                    nulls.push(u8::from(ord.is_none()));
                    keys.push(arena.intern(logical_key));
                } else {
                    let cur = (nulls[g] == 0).then_some(orders[g]);
                    if spec.is_better(ord, cur) {
                        orders[g] = ord.unwrap_or(0);
                        nulls[g] = u8::from(ord.is_none());
                        arena.replace(&mut keys[g], logical_key);
                    }
                }
            }
            Self::OneGeneral {
                specs,
                orders,
                keys,
                alloc,
            } => {
                if g == orders.len() {
                    let (ob, oa) = extract_order_box(row, specs);
                    *alloc += oa;
                    orders.push(ob);
                    keys.push(arena.intern(logical_key));
                } else if cmp_row_vs_order(row, &orders[g], specs) == Ordering::Less {
                    let old_oa = order_alloc_bytes(&orders[g]);
                    for (dst, s) in orders[g].iter_mut().zip(specs.iter()) {
                        dst.clone_from(&row[s.col]);
                    }
                    let new_oa = order_alloc_bytes(&orders[g]);
                    arena.replace(&mut keys[g], logical_key);
                    *alloc = alloc.saturating_sub(old_oa).saturating_add(new_oa);
                }
            }
            Self::ManyI64 {
                k,
                spec,
                orders,
                keys,
                lens,
                null_masks,
            } => {
                let Some(ord) = spec.kind.extract(&row[spec.col]) else {
                    self.promote_to_general();
                    self.observe(arena, g, row, logical_key);
                    return;
                };
                let k = *k;
                if g == lens.len() {
                    grow_many_i64(k, orders, keys, lens, null_masks);
                    let base = orders.len();
                    orders.resize(base + k, 0);
                    keys.resize(base + k, KeySlot::EMPTY);
                    orders[base] = ord.unwrap_or(0);
                    keys[base] = arena.intern(logical_key);
                    lens.push(1);
                    null_masks.push(u8::from(ord.is_none()));
                    return;
                }
                let len = usize::from(lens[g]);
                let base = g * k;
                let mask = null_masks[g];
                let slot_val = |j: usize| -> Option<i64> {
                    ((mask & (1u8 << j)) == 0).then_some(orders[base + j])
                };
                if len == k && !spec.is_better(ord, slot_val(k - 1)) {
                    return;
                }
                let mut pos = len;
                while pos > 0 && spec.is_better(ord, slot_val(pos - 1)) {
                    pos -= 1;
                }
                let new_len = if len == k {
                    arena.free_slot(keys[base + k - 1]);
                    k
                } else {
                    lens[g] = (len + 1) as u8;
                    len + 1
                };
                for j in (pos + 1..new_len).rev() {
                    orders[base + j] = orders[base + j - 1];
                    keys[base + j] = keys[base + j - 1];
                }
                orders[base + pos] = ord.unwrap_or(0);
                keys[base + pos] = arena.intern(logical_key);
                let low_mask = (1u8 << pos) - 1;
                let low = u16::from(mask & low_mask);
                let high = u16::from(mask & !low_mask) << 1;
                let bit = u16::from(ord.is_none()) << pos;
                let keep_mask = ((1u16 << new_len) - 1) as u8;
                null_masks[g] = ((low | high | bit) as u8) & keep_mask;
            }
            Self::ManyGeneral {
                k,
                specs,
                slots,
                alloc,
            } => {
                if g == slots.len() {
                    let (ob, oa) = extract_order_box(row, specs);
                    let list = vec![(ob, arena.intern(logical_key))];
                    *alloc += list.capacity() * size_of::<(Box<[Value]>, KeySlot)>()
                        + PER_ALLOCATION
                        + oa;
                    slots.push(list);
                    return;
                }
                let list = &mut slots[g];
                if list.len() == *k
                    && cmp_row_vs_order(row, &list[*k - 1].0, specs) != Ordering::Less
                {
                    return;
                }
                let mut pos = list.len();
                while pos > 0 && cmp_row_vs_order(row, &list[pos - 1].0, specs) == Ordering::Less {
                    pos -= 1;
                }
                let (ob, oa) = extract_order_box(row, specs);
                let rk = arena.intern(logical_key);
                if list.len() == *k {
                    let evicted = list.pop().expect("len == k >= 2");
                    arena.free_slot(evicted.1);
                    *alloc = alloc.saturating_sub(order_alloc_bytes(&evicted.0));
                    list.insert(pos, (ob, rk));
                    *alloc += oa;
                } else {
                    let old_cap = list.capacity();
                    list.insert(pos, (ob, rk));
                    let cap_diff = list.capacity().saturating_sub(old_cap)
                        * size_of::<(Box<[Value]>, KeySlot)>();
                    *alloc += cap_diff + oa;
                }
            }
        }
    }

    /// Merge winner(s) at `src` from later part `other` into earlier part `self` at `dst`.
    /// On ties, `self` (the earlier part in ascending `row_key` order) always wins.
    fn merge_slot(
        &mut self,
        dst_arena: &mut KeyArena,
        other: &mut Self,
        src_arena: &KeyArena,
        dst: usize,
        src: usize,
        is_new: bool,
    ) {
        if std::mem::discriminant(self) != std::mem::discriminant(other) {
            self.promote_to_general();
            other.promote_to_general();
        }
        match (self, other) {
            (Self::FirstOnly { keys }, Self::FirstOnly { keys: o_keys }) => {
                if is_new {
                    keys.push(dst_arena.import(o_keys[src], src_arena));
                }
            }
            (Self::FirstK { k, slots, alloc }, Self::FirstK { slots: o_slots, .. }) => {
                let mut olist = std::mem::take(&mut o_slots[src]);
                if is_new {
                    for rk in &mut olist {
                        *rk = dst_arena.import(*rk, src_arena);
                    }
                    *alloc += olist.capacity() * size_of::<KeySlot>() + PER_ALLOCATION;
                    slots.push(olist);
                } else if slots[dst].len() < *k {
                    let list = &mut slots[dst];
                    let old_cap = list.capacity();
                    let need = *k - list.len();
                    for rk in olist.drain(..olist.len().min(need)) {
                        list.push(dst_arena.import(rk, src_arena));
                    }
                    *alloc += list.capacity().saturating_sub(old_cap) * size_of::<KeySlot>();
                }
            }
            (
                Self::OneI64 {
                    spec,
                    orders,
                    nulls,
                    keys,
                },
                Self::OneI64 {
                    orders: o_orders,
                    nulls: o_nulls,
                    keys: o_keys,
                    ..
                },
            ) => {
                let o_null = o_nulls[src];
                let o_ord = (o_null == 0).then_some(o_orders[src]);
                if is_new {
                    orders.push(o_orders[src]);
                    nulls.push(o_null);
                    keys.push(dst_arena.import(o_keys[src], src_arena));
                } else {
                    let cur = (nulls[dst] == 0).then_some(orders[dst]);
                    if spec.is_better(o_ord, cur) {
                        orders[dst] = o_orders[src];
                        nulls[dst] = o_null;
                        dst_arena.free_slot(keys[dst]);
                        keys[dst] = dst_arena.import(o_keys[src], src_arena);
                    }
                }
            }
            (
                Self::OneGeneral {
                    specs,
                    orders,
                    keys,
                    alloc,
                },
                Self::OneGeneral {
                    orders: o_orders,
                    keys: o_keys,
                    ..
                },
            ) => {
                if is_new {
                    let ob = std::mem::take(&mut o_orders[src]);
                    *alloc += order_alloc_bytes(&ob);
                    orders.push(ob);
                    keys.push(dst_arena.import(o_keys[src], src_arena));
                } else if cmp_orders(&o_orders[src], &orders[dst], specs) == Ordering::Less {
                    let ob = std::mem::take(&mut o_orders[src]);
                    let old_b = order_alloc_bytes(&orders[dst]);
                    let new_b = order_alloc_bytes(&ob);
                    orders[dst] = ob;
                    dst_arena.free_slot(keys[dst]);
                    keys[dst] = dst_arena.import(o_keys[src], src_arena);
                    *alloc = alloc.saturating_sub(old_b).saturating_add(new_b);
                }
            }
            (
                Self::ManyI64 {
                    k,
                    spec,
                    orders,
                    keys,
                    lens,
                    null_masks,
                },
                Self::ManyI64 {
                    orders: o_orders,
                    keys: o_keys,
                    lens: o_lens,
                    null_masks: o_masks,
                    ..
                },
            ) => {
                let k = *k;
                let olen = usize::from(o_lens[src]);
                let obase = src * k;
                let omask = o_masks[src];
                if is_new {
                    grow_many_i64(k, orders, keys, lens, null_masks);
                    let base = orders.len();
                    orders.resize(base + k, 0);
                    keys.resize(base + k, KeySlot::EMPTY);
                    for j in 0..olen {
                        orders[base + j] = o_orders[obase + j];
                        keys[base + j] = dst_arena.import(o_keys[obase + j], src_arena);
                    }
                    lens.push(olen as u8);
                    null_masks.push(omask);
                } else {
                    let dlen = usize::from(lens[dst]);
                    let dbase = dst * k;
                    let dmask = null_masks[dst];
                    let cap = (dlen + olen).min(k);
                    let mut m_ord = [0i64; MAX_PER_GROUP];
                    let mut m_key = [KeySlot::EMPTY; MAX_PER_GROUP];
                    let mut m_mask = 0u8;
                    let (mut ai, mut bi) = (0usize, 0usize);
                    for m in 0..cap {
                        let pick_b = if ai < dlen && bi < olen {
                            let av = ((dmask & (1u8 << ai)) == 0).then_some(orders[dbase + ai]);
                            let bv = ((omask & (1u8 << bi)) == 0).then_some(o_orders[obase + bi]);
                            spec.is_better(bv, av)
                        } else {
                            ai >= dlen
                        };
                        if pick_b {
                            let is_null = (omask & (1u8 << bi)) != 0;
                            m_ord[m] = o_orders[obase + bi];
                            m_key[m] = dst_arena.import(o_keys[obase + bi], src_arena);
                            if is_null {
                                m_mask |= 1u8 << m;
                            }
                            bi += 1;
                        } else {
                            let is_null = (dmask & (1u8 << ai)) != 0;
                            m_ord[m] = orders[dbase + ai];
                            m_key[m] = keys[dbase + ai];
                            if is_null {
                                m_mask |= 1u8 << m;
                            }
                            ai += 1;
                        }
                    }
                    // Free any evicted dst slots that were not carried into the top `cap`.
                    for j in ai..dlen {
                        dst_arena.free_slot(keys[dbase + j]);
                    }
                    orders[dbase..dbase + cap].copy_from_slice(&m_ord[..cap]);
                    keys[dbase..dbase + cap].copy_from_slice(&m_key[..cap]);
                    lens[dst] = cap as u8;
                    null_masks[dst] = m_mask;
                }
            }
            (
                Self::ManyGeneral {
                    k,
                    specs,
                    slots,
                    alloc,
                },
                Self::ManyGeneral { slots: o_slots, .. },
            ) => {
                let mut olist = std::mem::take(&mut o_slots[src]);
                if is_new {
                    let mut a =
                        olist.capacity() * size_of::<(Box<[Value]>, KeySlot)>() + PER_ALLOCATION;
                    for (ob, rk) in &mut olist {
                        *rk = dst_arena.import(*rk, src_arena);
                        a += order_alloc_bytes(ob);
                    }
                    *alloc += a;
                    slots.push(olist);
                } else {
                    let cur = std::mem::take(&mut slots[dst]);
                    let old_b = cur.capacity() * size_of::<(Box<[Value]>, KeySlot)>()
                        + PER_ALLOCATION
                        + cur
                            .iter()
                            .map(|(ob, _)| order_alloc_bytes(ob))
                            .sum::<usize>();
                    let (merged, evicted_dst) =
                        merge_sorted_k_general(cur, olist, *k, dst_arena, src_arena, |a, b| {
                            cmp_orders(&a.0, &b.0, specs)
                        });
                    for rk in evicted_dst {
                        dst_arena.free_slot(rk);
                    }
                    let new_b = merged.capacity() * size_of::<(Box<[Value]>, KeySlot)>()
                        + PER_ALLOCATION
                        + merged
                            .iter()
                            .map(|(ob, _)| order_alloc_bytes(ob))
                            .sum::<usize>();
                    slots[dst] = merged;
                    *alloc = alloc.saturating_sub(old_b).saturating_add(new_b);
                }
            }
            _ => unreachable!("discriminants matched above"),
        }
    }

    /// Consume all winning `(KeySlot, 1-based rn)` pairs across all groups.
    fn into_winning_keys(self) -> Vec<(KeySlot, i64)> {
        match self {
            Self::FirstOnly { keys }
            | Self::OneI64 { keys, .. }
            | Self::OneGeneral { keys, .. } => keys.into_iter().map(|rk| (rk, 1)).collect(),
            Self::FirstK { slots, .. } => {
                let mut out = Vec::with_capacity(slots.len());
                for list in slots {
                    for (idx, rk) in list.into_iter().enumerate() {
                        out.push((rk, idx as i64 + 1));
                    }
                }
                out
            }
            Self::ManyI64 { k, keys, lens, .. } => {
                let mut out = Vec::with_capacity(lens.len());
                for (g, len) in lens.into_iter().enumerate() {
                    let base = g * k;
                    for j in 0..usize::from(len) {
                        out.push((keys[base + j], j as i64 + 1));
                    }
                }
                out
            }
            Self::ManyGeneral { slots, .. } => {
                let mut out = Vec::with_capacity(slots.len());
                for list in slots {
                    for (idx, (_, rk)) in list.into_iter().enumerate() {
                        out.push((rk, idx as i64 + 1));
                    }
                }
                out
            }
        }
    }

    /// Reconstruct winning [`GroupRow`]s directly from Pass 1's `part_vals` (drained from
    /// [`Groups::take_values`]) and `Winners` order values, avoiding Pass 2 completely.
    fn into_covered_rows(
        self,
        arena: &KeyArena,
        table_id: u32,
        num_cols: usize,
        kept_part_cols: &[usize],
        mut part_vals: Vec<Value>,
        out_mem: &mut crate::memory::MemoryReservation,
    ) -> SqlResult<Vec<GroupRow>> {
        let stride = kept_part_cols.len();
        let make_row = |part_vals: &mut [Value], g: usize, move_vals: bool| {
            let mut row = row_not_loaded(table_id, num_cols);
            let base = g * stride;
            for (j, &c) in kept_part_cols.iter().enumerate() {
                row[c] = if move_vals {
                    std::mem::replace(&mut part_vals[base + j], Value::Null)
                } else {
                    part_vals[base + j].clone()
                };
            }
            row
        };
        let mut push_row = |out: &mut Vec<GroupRow>,
                            key_bytes: &[u8],
                            row: Vec<Value>,
                            rn: i64|
         -> SqlResult<()> {
            out_mem.try_grow_with(|| {
                crate::memory::estimate_row_bytes(&row) + key_bytes.len() + size_of::<GroupRow>()
            })?;
            out.push(GroupRow {
                row_key: key_bytes.to_vec(),
                row,
                rn,
            });
            Ok(())
        };
        match self {
            Self::FirstOnly { keys } => {
                let mut out = Vec::with_capacity(keys.len());
                for (g, rk) in keys.into_iter().enumerate() {
                    let row = make_row(&mut part_vals, g, true);
                    push_row(&mut out, arena.get(&rk), row, 1)?;
                }
                Ok(out)
            }
            Self::FirstK { slots, .. } => {
                let mut out = Vec::with_capacity(slots.len());
                for (g, list) in slots.into_iter().enumerate() {
                    let last = list.len().saturating_sub(1);
                    for (idx, rk) in list.into_iter().enumerate() {
                        let row = make_row(&mut part_vals, g, idx == last);
                        push_row(&mut out, arena.get(&rk), row, idx as i64 + 1)?;
                    }
                }
                Ok(out)
            }
            Self::OneI64 {
                spec,
                orders,
                nulls,
                keys,
            } => {
                let mut out = Vec::with_capacity(keys.len());
                for (g, ((ord, is_null), rk)) in orders.into_iter().zip(nulls).zip(keys).enumerate()
                {
                    let mut row = make_row(&mut part_vals, g, true);
                    row[spec.col] = spec.kind.to_value((is_null == 0).then_some(ord));
                    push_row(&mut out, arena.get(&rk), row, 1)?;
                }
                Ok(out)
            }
            Self::OneGeneral {
                specs,
                orders,
                keys,
                ..
            } => {
                let mut out = Vec::with_capacity(keys.len());
                for (g, (ob, rk)) in orders.into_iter().zip(keys).enumerate() {
                    let mut row = make_row(&mut part_vals, g, true);
                    for (s, v) in specs.iter().zip(ob.into_vec()) {
                        row[s.col] = v;
                    }
                    push_row(&mut out, arena.get(&rk), row, 1)?;
                }
                Ok(out)
            }
            Self::ManyI64 {
                k,
                spec,
                orders,
                keys,
                lens,
                null_masks,
            } => {
                let mut out = Vec::with_capacity(lens.len());
                for (g, (len, mask)) in lens.into_iter().zip(null_masks).enumerate() {
                    let n = usize::from(len);
                    let last = n.saturating_sub(1);
                    let base = g * k;
                    for j in 0..n {
                        let mut row = make_row(&mut part_vals, g, j == last);
                        let ord = ((mask & (1u8 << j)) == 0).then_some(orders[base + j]);
                        row[spec.col] = spec.kind.to_value(ord);
                        push_row(&mut out, arena.get(&keys[base + j]), row, j as i64 + 1)?;
                    }
                }
                Ok(out)
            }
            Self::ManyGeneral { specs, slots, .. } => {
                let mut out = Vec::with_capacity(slots.len());
                for (g, list) in slots.into_iter().enumerate() {
                    let last = list.len().saturating_sub(1);
                    for (idx, (ob, rk)) in list.into_iter().enumerate() {
                        let mut row = make_row(&mut part_vals, g, idx == last);
                        for (s, v) in specs.iter().zip(ob.into_vec()) {
                            row[s.col] = v;
                        }
                        push_row(&mut out, arena.get(&rk), row, idx as i64 + 1)?;
                    }
                }
                Ok(out)
            }
        }
    }
}

type GeneralSlot = (Box<[Value]>, KeySlot);

/// Merge two sorted [`GeneralSlot`] lists into at most `k` items (ties keep `earlier`),
/// importing winning slots from `src_arena` into `dst_arena` and returning any evicted `earlier`
/// slots so the caller can free them in `dst_arena`.
fn merge_sorted_k_general(
    earlier: Vec<GeneralSlot>,
    later: Vec<GeneralSlot>,
    k: usize,
    dst_arena: &mut KeyArena,
    src_arena: &KeyArena,
    cmp: impl Fn(&GeneralSlot, &GeneralSlot) -> Ordering,
) -> (Vec<GeneralSlot>, Vec<KeySlot>) {
    let cap = (earlier.len() + later.len()).min(k);
    let mut out = Vec::with_capacity(cap);
    let mut a = earlier.into_iter().peekable();
    let mut b = later.into_iter().peekable();
    while out.len() < cap {
        match (a.peek(), b.peek()) {
            (Some(av), Some(bv)) => {
                if cmp(bv, av) == Ordering::Less {
                    let (ob, rk) = b.next().unwrap();
                    out.push((ob, dst_arena.import(rk, src_arena)));
                } else {
                    out.push(a.next().unwrap());
                }
            }
            (Some(_), None) => out.push(a.next().unwrap()),
            (None, Some(_)) => {
                let (ob, rk) = b.next().unwrap();
                out.push((ob, dst_arena.import(rk, src_arena)));
            }
            (None, None) => break,
        }
    }
    let evicted_dst: Vec<KeySlot> = a.map(|(_, rk)| rk).collect();
    (out, evicted_dst)
}

/// Try executing an unindexed streaming top-k per group scan for `spec`.
/// Returns `Ok(None)` cleanly (rolling back any test counters and freeing `Held`) if the query is
/// ineligible or exceeds memory/cardinality bounds.
pub(super) fn run(
    session: &Session,
    spec: GroupTopKSpec<'_>,
) -> SqlResult<Option<GroupSkipResult>> {
    #[cfg(test)]
    if DISABLE_GROUP_TOPK.get() {
        return Ok(None);
    }
    session.interrupt.check()?;
    if spec.per_group == 0 {
        return Ok(Some(GroupSkipResult {
            rows: Vec::new(),
            seen: 0,
            _mem: crate::memory::MemoryReservation::new(),
        }));
    }
    if spec.per_group > MAX_PER_GROUP || limits_scans() {
        return Ok(None);
    }

    let schema = spec.table;
    let empty_env = RowEnv::empty(spec.params, &session.branch);

    // Only run when `base` scans the table directly (SeqScan or PK range), so we never beat a
    // selective secondary index or expand SERIALIZABLE read ranges beyond `base`.
    let (range, total_rows): (EncodedRange, u64) = match spec.base {
        ScanPlan::NoRows { .. } => {
            return Ok(Some(GroupSkipResult {
                rows: Vec::new(),
                seen: 0,
                _mem: crate::memory::MemoryReservation::new(),
            }));
        }
        ScanPlan::SeqScan { .. } => {
            let p = row_prefix(schema.id);
            let end = next_prefix(&p);
            let r = (Some(p), end);
            let rows = if spec.rough_rows > 0 {
                spec.rough_rows
            } else {
                session.with_scan_view(|view| {
                    rough_size(view, r.0.as_deref(), r.1.as_deref(), FEW_PENDING_WRITES)
                })?
            };
            (r, rows)
        }
        ScanPlan::IndexRangeScan {
            index: None,
            eq,
            low,
            high,
            ..
        } => match index_range(schema, None, eq, low, high, &empty_env) {
            Ok(r) => {
                let checked = session.with_scan_view(|view| {
                    if has_odd_entries(view, schema, (None, eq), &r, &empty_env)? {
                        return Ok(None);
                    }
                    Ok(Some(rough_size(
                        view,
                        r.0.as_deref(),
                        r.1.as_deref(),
                        FEW_PENDING_WRITES,
                    )?))
                })?;
                let Some(rows) = checked else {
                    return Ok(None);
                };
                (r, rows)
            }
            Err(e) if e.is_needs_offload() => return Err(e),
            Err(_) => {
                session.interrupt.check()?;
                return Ok(None);
            }
        },
        _ => return Ok(None),
    };
    if total_rows < MIN_TABLE_ROWS {
        return Ok(None);
    }

    let names = column_bindings(schema, spec.qual);
    let types = column_types(schema);

    // Compile WHERE conjuncts into worker-safe pure checks (same gate as #424 / join_groups).
    let mut where_checks: Vec<Check> = Vec::new();
    let mut scan_mask = vec![false; names.len()];
    if let Some(wc) = spec.where_clause {
        let mut conjuncts = Vec::new();
        split_and_conjuncts(wc, &mut conjuncts);
        for c in conjuncts {
            let Some(check) = row_expr(c, &names, spec.params) else {
                return Ok(None);
            };
            mark_columns(c, &names, &mut scan_mask);
            where_checks.push(check);
        }
    }

    // Resolve inner ORDER BY columns first so we know whether Pass 1 alone covers `out_mask`.
    let mut order_cols = Vec::with_capacity(spec.order_by.len());
    for ob in spec.order_by {
        let Some(c) = table_col(&ob.expr, schema, spec.alias) else {
            return Ok(None);
        };
        let col = &schema.columns[c];
        if session
            .enum_type(col.type_display.as_ref(), &col.data_type)?
            .is_some()
        {
            return Ok(None);
        }
        scan_mask[c] = true;
        order_cols.push(GeneralOrderCol {
            col: c,
            asc: ob.asc,
            nulls_first: ob.nulls_first,
        });
    }

    // Check if every projected output column is already available from Pass 1 (`Groups` + `Winners`)
    // without losing winning-row spelling (e.g., `SELECT DISTINCT ON (k) k, id ... ORDER BY k, id`).
    let mut kept_part_cols = Vec::new();
    let mut can_cover_pass1 = true;
    for (c, &needed) in spec.out_mask.iter().enumerate() {
        if !needed || order_cols.iter().any(|o| o.col == c) {
            continue;
        }
        if spec.partition_cols.contains(&c) && is_canonical_key_type(&types[c]) {
            kept_part_cols.push(c);
        } else {
            can_cover_pass1 = false;
            kept_part_cols.clear();
            break;
        }
    }

    // Build partition checks for `Groups` (reusing `join_groups::Groups` typed key maps + foldhash).
    let mut part_checks: Vec<Check> = Vec::with_capacity(spec.partition_cols.len());
    for &c in spec.partition_cols {
        scan_mask[c] = true;
        let expr = Expr::Identifier(schema.columns[c].name.clone());
        part_checks.push((Some(CompiledExpr::Col(c)), expr));
    }
    let kind = KeyKind::of(&part_checks, &types);
    let est_per_group = estimated_bytes_per_group(&kind, spec.per_group, &order_cols, &types);
    let by = GroupBy::Values {
        exprs: part_checks,
        kept: kept_part_cols.clone(),
        kind,
    };

    let held = Held::default();
    #[cfg(test)]
    let mem_cap = GROUP_TOPK_MEM_LIMIT.get();
    #[cfg(not(test))]
    let mem_cap = usize::MAX;
    let k = spec.per_group;

    // Upfront statistics prune (zero-I/O when cached): reject high-cardinality or over-budget
    // tables immediately when ANALYZE stats are present. Any store/catalog error or NeedsOffload
    // propagates unchanged via `?`. Because stats can be stale, the live check in `fold_row`
    // always runs as well.
    if where_checks.is_empty()
        && spec.partition_cols.len() == 1
        && session.tx.as_ref().is_none_or(|tx| tx.overlay.is_empty())
        && let Some(ts) = session.stats_lookup()(schema.id)?
    {
        let col_name = &schema.columns[spec.partition_cols[0]].name;
        if let Some(cs) = ts.columns.iter().find(|c| c.column_name == *col_name)
            && cs.n_distinct != 0.0
        {
            let est_groups = cs.effective_n_distinct(total_rows);
            if est_groups * (k as f64) > (total_rows as f64) * 0.45 {
                return Ok(None);
            }
            let est_workers = if total_rows >= 32_768 { 4.0 } else { 1.0 };
            let avail = held.available().min(mem_cap) as f64;
            if est_groups * (est_per_group as f64) * 1.35 * est_workers > avail {
                return Ok(None);
            }
        }
    }

    let scan_end = scan_mask.iter().rposition(|&b| b).map_or(0, |i| i + 1);
    let scan_columns = Columns::new(schema.id, scan_mask.clone());
    let decoder = RowDecoder::new(schema);
    let row_env = RowEnv {
        col_names: &names,
        types: &types,
        ..empty_env
    };

    #[cfg(test)]
    BEFORE_GROUP_TOPK_SCAN.with_borrow_mut(|hook| {
        if let Some(f) = hook.as_mut() {
            f();
        }
    });

    #[cfg(test)]
    let saved_folded = super::subquery::FOLDED.get();

    let bail = AtomicU8::new(BAIL_NONE);
    let first_err: OnceLock<SqlError> = OnceLock::new();
    let live_parts = Arc::new(AtomicUsize::new(0));
    let db_prefix_len = session.db_prefix.len();
    let total_rows_usize = usize::try_from(total_rows).unwrap_or(usize::MAX);

    struct LivePart(Arc<AtomicUsize>);

    impl Drop for LivePart {
        fn drop(&mut self) {
            self.0.fetch_sub(1, Relaxed);
        }
    }

    struct Part {
        scratch: Vec<Value>,
        groups: Groups,
        winners: Winners,
        arena: KeyArena,
        counted: usize,
        read: usize,
        matched: usize,
        half_groups: usize,
        next_proj: usize,
        sub_groups: usize,
        _live: LivePart,
    }

    impl Part {
        #[inline]
        fn byte_size(&self) -> usize {
            self.groups.size() + self.winners.byte_size() + self.arena.byte_size()
        }
    }

    let bail_err = || SqlError::internal("group_topk bailout");
    let new_part = || {
        live_parts.fetch_add(1, Relaxed);
        Part {
            scratch: row_not_loaded(schema.id, names.len()),
            groups: Groups::new(&by, &[]),
            winners: Winners::new(k, &order_cols, &types),
            arena: KeyArena::default(),
            counted: 0,
            read: 0,
            matched: 0,
            half_groups: 0,
            next_proj: SUB_WINDOW,
            sub_groups: 0,
            _live: LivePart(Arc::clone(&live_parts)),
        }
    };

    let fold_row = |part: &mut Part, key: &[u8], raw: &[u8]| -> SqlResult<()> {
        if bail.load(Relaxed) != BAIL_NONE {
            return Err(bail_err());
        }
        part.read += 1;
        decoder.decode_into_mask(raw, &scan_mask, scan_end, &mut part.scratch)?;
        if !where_checks.is_empty() {
            match all_hold(&where_checks, &part.scratch, &row_env) {
                Ok(true) => {}
                Ok(false) => return Ok(()),
                Err(e) if e.is_needs_offload() => return Err(e),
                Err(e) => {
                    let _ = first_err.set(e);
                    let _ = bail.compare_exchange(BAIL_NONE, BAIL_ERROR, Relaxed, Relaxed);
                    return Err(bail_err());
                }
            }
        }
        part.matched += 1;
        let g = match part.groups.group_of(&by, &part.scratch, &row_env) {
            Ok(g) => g,
            Err(e) if e.is_needs_offload() => return Err(e),
            Err(e) => {
                let _ = first_err.set(e);
                let _ = bail.compare_exchange(BAIL_NONE, BAIL_ERROR, Relaxed, Relaxed);
                return Err(bail_err());
            }
        };
        let logical_key = &key[db_prefix_len..];
        part.winners
            .observe(&mut part.arena, g, &part.scratch, logical_key);

        let size = part.byte_size();
        if size > mem_cap || (size > part.counted + COUNTED_BYTES && !held.add(size - part.counted))
        {
            let _ = bail.compare_exchange(BAIL_NONE, BAIL_LIMIT, Relaxed, Relaxed);
            return Err(bail_err());
        }
        if size > part.counted + COUNTED_BYTES {
            part.counted = size;
        }

        // Live cardinality & memory projection check (once every SUB_WINDOW matched rows).
        // Always runs even when ANALYZE stats were present, catching stale stats, un-analyzed
        // high-cardinality tables (strided or random), worst-order tails, and late memory limits.
        if (part.matched & (SUB_WINDOW - 1)) == 0 {
            let now = part.groups.len;
            let sub_delta = now.saturating_sub(part.sub_groups);
            part.sub_groups = now;

            let live = live_parts.load(Relaxed).max(1);
            let est_part_rows = (total_rows_usize / live).max(part.read);
            let avail_total = (held.now().saturating_add(held.available())).min(mem_cap) as f64;
            let bpg = (size as f64) / (now.max(1) as f64);

            // 1. Random/clustered projection via `expected_groups` once duplicates are observed
            // (skips pure 100%-unique strided prefixes, which are handled by the recent-window check).
            if part.matched == part.next_proj {
                if part.half_groups > 0
                    && part.matched < est_part_rows
                    && now.saturating_mul(100) < part.matched.saturating_mul(95)
                {
                    let proj_total =
                        expected_groups(part.matched, part.half_groups, now, total_rows_usize);
                    let proj_part =
                        expected_groups(part.matched, part.half_groups, now, est_part_rows);
                    if proj_total * (k as f64) > (total_rows_usize as f64) * 0.45
                        || proj_part * bpg * (live as f64) > avail_total * 1.15
                    {
                        let _ = bail.compare_exchange(BAIL_NONE, BAIL_LIMIT, Relaxed, Relaxed);
                        return Err(bail_err());
                    }
                }
                part.half_groups = now;
                part.next_proj = part.next_proj.saturating_mul(2);
            }

            // 2. Strided & worst-order recent-window check: if the latest 16k rows are still >80%
            // brand-new groups once past 112k rows, bail early instead of scanning the whole table.
            if part.matched >= RECENT_CHECK_MIN_ROWS
                && sub_delta.saturating_mul(10) > SUB_WINDOW * 8
            {
                let rem_part = est_part_rows.saturating_sub(part.matched) as f64;
                let rate = (sub_delta as f64) / (SUB_WINDOW as f64);
                let proj_part = (now as f64) + rate * rem_part;
                if now > HIGH_CARD_GROUPS_CUTOFF
                    || proj_part * bpg * (live as f64) > avail_total * 1.15
                    || proj_part * (k as f64) > (total_rows_usize as f64) * 0.55
                {
                    let _ = bail.compare_exchange(BAIL_NONE, BAIL_LIMIT, Relaxed, Relaxed);
                    return Err(bail_err());
                }
            }
        }
        Ok(())
    };

    let merge_parts = |dst: &mut Part, mut src: Part| -> SqlResult<()> {
        if bail.load(Relaxed) != BAIL_NONE {
            return Err(bail_err());
        }
        dst.read += src.read;
        dst.matched += src.matched;
        if src.groups.len == 0 {
            held.free(src.counted);
            return Ok(());
        }
        if dst.groups.len == 0 {
            held.free(dst.counted);
            src.read = dst.read;
            src.matched = dst.matched;
            *dst = src;
            return Ok(());
        }
        let combined_counted = dst.counted + src.counted;
        dst.groups
            .merge_keys(src.groups, &session.interrupt, |d, s, is_new| {
                dst.winners
                    .merge_slot(&mut dst.arena, &mut src.winners, &src.arena, d, s, is_new);
                Ok(())
            })?;
        let new_size = dst.byte_size();
        if new_size > mem_cap {
            let _ = bail.compare_exchange(BAIL_NONE, BAIL_LIMIT, Relaxed, Relaxed);
            return Err(bail_err());
        }
        if new_size > combined_counted {
            if !held.add(new_size - combined_counted) {
                let _ = bail.compare_exchange(BAIL_NONE, BAIL_LIMIT, Relaxed, Relaxed);
                return Err(bail_err());
            }
        } else {
            held.free(combined_counted - new_size);
        }
        dst.counted = new_size;
        Ok(())
    };

    let merged = session.fold_keyed_range_merged(
        range,
        Some(&scan_columns),
        ROW_COST,
        new_part,
        fold_row,
        merge_parts,
    );

    let part = match merged {
        Ok(Some(part)) => part,
        Ok(None) => {
            #[cfg(test)]
            GROUP_TOPK_HITS.set(GROUP_TOPK_HITS.get() + 1);
            return Ok(Some(GroupSkipResult {
                rows: Vec::new(),
                seen: 0,
                _mem: crate::memory::MemoryReservation::new(),
            }));
        }
        Err(e) => {
            #[cfg(test)]
            super::subquery::FOLDED.set(saved_folded);
            if e.is_needs_offload() || e.sqlstate() == "57014" {
                return Err(e);
            }
            if kvist_store::offload_triggered() {
                return Err(SqlError::needs_offload());
            }
            match bail.load(Relaxed) {
                BAIL_LIMIT => return Ok(None),
                BAIL_ERROR => {
                    if let Some(orig) = first_err.into_inner() {
                        session.if_retry_may_help(orig)?;
                    }
                    return Ok(None);
                }
                _ => {
                    session.if_retry_may_help(e)?;
                    return Ok(None);
                }
            }
        }
    };

    let seen = part.read;
    let matched = part.matched;
    let total_groups = part.groups.len;
    let mut groups = part.groups;
    let winners = part.winners;
    let arena = part.arena;

    if total_groups == 0 {
        drop(groups);
        drop(held);
        #[cfg(test)]
        GROUP_TOPK_HITS.set(GROUP_TOPK_HITS.get() + 1);
        return Ok(Some(GroupSkipResult {
            rows: Vec::new(),
            seen,
            _mem: crate::memory::MemoryReservation::new(),
        }));
    }

    let mut out_mem = crate::memory::MemoryReservation::new();
    if can_cover_pass1 {
        let part_vals = groups.take_values();
        drop(groups);
        drop(held);
        let mut rows = winners.into_covered_rows(
            &arena,
            schema.id,
            schema.columns.len(),
            &kept_part_cols,
            part_vals,
            &mut out_mem,
        )?;
        rows.sort_unstable_by(|a, b| a.row_key.cmp(&b.row_key));
        session.with_scan_view(|view| session.count_read(view, schema.id, Some(seen)))?;
        #[cfg(test)]
        GROUP_TOPK_HITS.set(GROUP_TOPK_HITS.get() + 1);
        return Ok(Some(GroupSkipResult {
            rows,
            seen,
            _mem: out_mem,
        }));
    }

    // Drop the hash index before Pass 2 to release its memory early.
    drop(groups);
    drop(held);

    let mut winning = winners.into_winning_keys();
    // Final cardinality check (catches small-to-medium tables that never hit `SUB_WINDOW`):
    // if winners exceed half of matched rows (and > 1,024 winners), bail out cleanly.
    if winning.len() > 1_024 && winning.len().saturating_mul(2) > matched {
        #[cfg(test)]
        super::subquery::FOLDED.set(saved_folded);
        return Ok(None);
    }

    // Sort winning keys ascending so Pass 2 reads B-tree leaf pages sequentially (with ReadAhead)
    // and preserves exact table `row_key` order for unordered `row_number()` queries.
    winning.sort_unstable_by(|a, b| arena.get(&a.0).cmp(arena.get(&b.0)));

    // Pass 2: fetch projected output columns from the EXACT same snapshot + overlay as Pass 1.
    let rows = session.with_scan_view(|view| {
        let out_cols = Columns::new(schema.id, spec.out_mask.to_vec());
        let row_view = RowColumnsView::new(view, schema, out_cols);
        let mut ahead = ReadAhead::default();
        let mut out = Vec::with_capacity(winning.len());
        for i in 0..winning.len() {
            session.interrupt.tick()?;
            ahead.before(&row_view, winning[i..].iter().map(|(rk, _)| arena.get(rk)));
            let (rk, rn) = (&winning[i].0, winning[i].1);
            let key_bytes = arena.get(rk);
            if let Some(raw) = row_view.kv_get(key_bytes)? {
                let row = decoder.decode(&raw)?;
                out_mem.try_grow_with(|| {
                    crate::memory::estimate_row_bytes(&row)
                        + key_bytes.len()
                        + size_of::<GroupRow>()
                })?;
                out.push(GroupRow {
                    row_key: key_bytes.to_vec(),
                    row,
                    rn,
                });
            }
        }
        session.count_read(view, schema.id, Some(seen))?;
        Ok(out)
    })?;

    #[cfg(test)]
    GROUP_TOPK_HITS.set(GROUP_TOPK_HITS.get() + 1);
    Ok(Some(GroupSkipResult {
        rows,
        seen,
        _mem: out_mem,
    }))
}

#[cfg(test)]
mod tests {
    use super::super::distinct_on::{DISABLE_DISTINCT_ON, DISTINCT_ON_HITS};
    use super::super::window_topn::{DISABLE_WINDOW_TOPN, WINDOW_TOPN_HITS};
    use super::*;
    use kvist_store::{SimIo, StoreConfig, SystemClock, with_single_scan_thread};

    fn new_store() -> KvistStore {
        KvistStore::open_with_io(
            Arc::new(SimIo::new()),
            Arc::new(SimIo::new()),
            Arc::new(SystemClock),
            StoreConfig::default(),
        )
        .unwrap()
    }

    fn exec(s: &mut Session, sql: &str) -> QueryResult {
        s.execute_sql(sql).unwrap().pop().unwrap()
    }

    fn text_rows(res: &QueryResult) -> Vec<Vec<String>> {
        res.rows
            .iter()
            .map(|r| r.iter().map(Value::to_pg_text).collect())
            .collect()
    }

    fn assert_matches_old(s: &mut Session, sql: &str, expect_hit: bool) {
        GROUP_TOPK_HITS.set(0);
        let got = exec(s, sql);
        let hits = GROUP_TOPK_HITS.get();
        assert_eq!(
            hits,
            usize::from(expect_hit),
            "GROUP_TOPK_HITS mismatch for: {sql}"
        );
        DISABLE_DISTINCT_ON.set(true);
        DISABLE_WINDOW_TOPN.set(true);
        let want = exec(s, sql);
        DISABLE_DISTINCT_ON.set(false);
        DISABLE_WINDOW_TOPN.set(false);
        assert_eq!(got.columns, want.columns, "columns mismatch: {sql}");
        assert_eq!(got.rows, want.rows, "rows mismatch: {sql}");
        // Also compare textual spelling (`-0.0` vs `0.0`, `1.0` vs `1.00`, `±infinity`).
        assert_eq!(
            text_rows(&got),
            text_rows(&want),
            "spelling mismatch: {sql}"
        );
    }

    #[test]
    fn group_topk_core_types_spelling_ties_and_k_bounds() {
        let store = new_store();
        let mut s = Session::new(store, "main");
        // 3,000-row unindexed table covering Int8, Text, Uuid, Timestamp/Timestamptz (±infinity),
        // Date, Float8 (-0.0/+0.0/NaN), Numeric (1.0/1.00), NULLs, ties, rising b.
        s.execute_sql(
            "CREATE TABLE u (
                id INT8 PRIMARY KEY,
                a INT8,
                b INT8,
                b_rise INT8,
                grp TEXT,
                u_key UUID,
                f FLOAT8,
                f_grp FLOAT8,
                n NUMERIC,
                n_grp NUMERIC,
                ts TIMESTAMPTZ,
                lts TIMESTAMP,
                d DATE,
                payload TEXT
            );
            INSERT INTO u SELECT
                i,
                CASE WHEN i % 37 = 0 THEN NULL ELSE (i - 1) % 25 END,
                CASE WHEN i % 29 = 0 THEN NULL ELSE ((i * 7919) % 200) / 4 END,
                i,
                CASE WHEN i % 31 = 0 THEN NULL ELSE 'g' || ((i % 20)::text) END,
                CASE WHEN i % 41 = 0 THEN NULL
                     ELSE ('00000000-0000-0000-0000-' || lpad((i % 15)::text, 12, '0'))::uuid END,
                CASE i % 13
                    WHEN 0 THEN NULL
                    WHEN 1 THEN 'NaN'::float8
                    WHEN 2 THEN '-0.0'::float8
                    WHEN 3 THEN '0.0'::float8
                    ELSE ((i * 17) % 100)::float8 / 3.0
                END,
                CASE WHEN i % 2 = 0 THEN '-0.0'::float8 ELSE '0.0'::float8 END,
                CASE i % 7
                    WHEN 0 THEN NULL
                    WHEN 1 THEN '1.0'::numeric
                    WHEN 2 THEN '1.00'::numeric
                    ELSE ((i * 13) % 80)::numeric / 4.0
                END,
                CASE WHEN i % 2 = 0 THEN '1.0'::numeric ELSE '1.00'::numeric END,
                CASE i % 19
                    WHEN 0 THEN NULL
                    WHEN 1 THEN '-infinity'::timestamptz
                    WHEN 2 THEN 'infinity'::timestamptz
                    ELSE '2025-01-01 00:00:00+00'::timestamptz + ((i * 53) % 300) * INTERVAL '1 minute'
                END,
                CASE i % 17
                    WHEN 0 THEN NULL
                    WHEN 1 THEN '-infinity'::timestamp
                    WHEN 2 THEN 'infinity'::timestamp
                    ELSE '2025-01-01 00:00:00'::timestamp + ((i * 41) % 300) * INTERVAL '1 minute'
                END,
                CASE WHEN i % 23 = 0 THEN NULL ELSE DATE '2025-01-01' + ((i * 7) % 120) END,
                'p' || i::text
            FROM generate_series(1, 3000) i;",
        )
        .unwrap();

        for sql in [
            // k = 1 Int8, rising b, NULLS FIRST/LAST, empty inner ORDER BY
            "SELECT DISTINCT ON (a) id, a, b, payload FROM u ORDER BY a, b DESC",
            "SELECT DISTINCT ON (a) id, a, b, payload FROM u ORDER BY a, b ASC NULLS FIRST",
            "SELECT DISTINCT ON (a) id, a, b, payload FROM u ORDER BY a, b DESC NULLS LAST",
            "SELECT DISTINCT ON (a) id, a, b_rise, payload FROM u ORDER BY a, b_rise DESC",
            "SELECT DISTINCT ON (a) id, a, b, payload FROM u ORDER BY a",
            "SELECT DISTINCT ON (a) id, a, b, payload FROM u ORDER BY a DESC NULLS LAST, b DESC LIMIT 7 OFFSET 2",
            // Text, Uuid, multi-column partition & order
            "SELECT DISTINCT ON (grp) id, grp, ts, payload FROM u ORDER BY grp, ts DESC",
            "SELECT DISTINCT ON (grp) id, grp, ts, payload FROM u ORDER BY grp, ts ASC NULLS FIRST",
            "SELECT DISTINCT ON (u_key) id, u_key, lts, payload FROM u ORDER BY u_key, lts DESC",
            "SELECT DISTINCT ON (u_key) id, u_key, d, payload FROM u ORDER BY u_key, d ASC",
            "SELECT DISTINCT ON (a, grp) id, a, grp, b, payload FROM u ORDER BY a, grp, b DESC, id DESC",
            // Winning row spelling: -0.0 vs 0.0 and 1.0 vs 1.00 (winning row has b_rise max -> odd/even id!)
            "SELECT DISTINCT ON (f_grp) id, f_grp, b_rise FROM u ORDER BY f_grp, b_rise DESC",
            "SELECT DISTINCT ON (f_grp) id, f_grp, b_rise FROM u ORDER BY f_grp, b_rise ASC",
            "SELECT DISTINCT ON (n_grp) id, n_grp, b_rise FROM u ORDER BY n_grp, b_rise DESC",
            "SELECT DISTINCT ON (n_grp) id, n_grp, b_rise FROM u ORDER BY n_grp, b_rise ASC",
            // Float (NaN, -0.0, 0.0) and Numeric (1.0, 1.00) in ORDER BY
            "SELECT DISTINCT ON (a) id, a, f FROM u ORDER BY a, f DESC",
            "SELECT DISTINCT ON (a) id, a, f FROM u ORDER BY a, f ASC NULLS FIRST",
            "SELECT DISTINCT ON (a) id, a, n FROM u ORDER BY a, n DESC",
            // row_number(): rn = 1, rn <= 3, rn < 4, rn <= 8, rn = 2, empty ORDER BY
            "SELECT id, a, b, payload FROM (SELECT id, a, b, payload, row_number() OVER (PARTITION BY a ORDER BY b DESC) rn FROM u) s WHERE rn = 1",
            "SELECT id, a, b, payload FROM (SELECT id, a, b, payload, row_number() OVER (PARTITION BY a ORDER BY b DESC) rn FROM u) s WHERE rn <= 3",
            "SELECT id, a, b, payload FROM (SELECT id, a, b, payload, row_number() OVER (PARTITION BY a ORDER BY b DESC) rn FROM u) s WHERE rn < 4",
            "SELECT id, a, b, payload FROM (SELECT id, a, b, payload, row_number() OVER (PARTITION BY a ORDER BY b DESC) rn FROM u) s WHERE rn <= 8",
            "SELECT id, a, b, payload FROM (SELECT id, a, b, payload, row_number() OVER (PARTITION BY a ORDER BY b DESC) rn FROM u) s WHERE rn = 2",
            "SELECT id, a, b_rise FROM (SELECT id, a, b_rise, row_number() OVER (PARTITION BY a ORDER BY b_rise DESC) rn FROM u) s WHERE rn <= 3",
            "SELECT id, a, f FROM (SELECT id, a, f, row_number() OVER (PARTITION BY a ORDER BY f DESC, id ASC) rn FROM u) s WHERE rn <= 3",
            "SELECT id, a, b FROM (SELECT id, a, b, row_number() OVER (PARTITION BY a) rn FROM u) s WHERE rn <= 3",
            "SELECT id, a, b FROM (SELECT id, a, b, row_number() OVER (PARTITION BY a ORDER BY b DESC) rn FROM u WHERE b IS NOT NULL AND id > 500) s WHERE rn <= 2 ORDER BY a LIMIT 10 OFFSET 1",
        ] {
            assert_matches_old(&mut s, sql, true);
        }

        // k > 8 stays on general path.
        assert_matches_old(
            &mut s,
            "SELECT id, a, b FROM (SELECT id, a, b, row_number() OVER (PARTITION BY a ORDER BY b DESC) rn FROM u) s WHERE rn <= 9",
            false,
        );

        // Wide TEXT primary key (> 15 bytes -> KeyArena spill + freelist on rising b) and no-PK table.
        s.execute_sql(
            "CREATE TABLE wide_pk (k TEXT PRIMARY KEY, a INT8, b INT8, b_rise INT8, v TEXT);
             INSERT INTO wide_pk SELECT 'prefix-long-primary-key-' || lpad(i::text, 10, '0'), i % 15, (i * 31) % 500, i, 'v' || i
             FROM generate_series(1, 2500) i;
             CREATE TABLE no_pk (a INT8, b INT8, v TEXT);
             INSERT INTO no_pk SELECT i % 15, (i * 29) % 500, 'n' || i FROM generate_series(1, 2500) i;",
        )
        .unwrap();
        assert_matches_old(
            &mut s,
            "SELECT DISTINCT ON (a) k, a, b, v FROM wide_pk ORDER BY a, b DESC",
            true,
        );
        assert_matches_old(
            &mut s,
            "SELECT k, a, b_rise, v FROM (SELECT k, a, b_rise, v, row_number() OVER (PARTITION BY a ORDER BY b_rise DESC) rn FROM wide_pk) s WHERE rn <= 3",
            true,
        );
        assert_matches_old(
            &mut s,
            "SELECT a, b, v FROM (SELECT a, b, v, row_number() OVER (PARTITION BY a ORDER BY b DESC) rn FROM no_pk) s WHERE rn <= 3",
            true,
        );

        // Table under 2,000 rows stays on general path.
        s.execute_sql(
            "CREATE TABLE small_t (id INT8 PRIMARY KEY, a INT8, b INT8);
             INSERT INTO small_t SELECT i, i % 10, i FROM generate_series(1, 1500) i;",
        )
        .unwrap();
        assert_matches_old(
            &mut s,
            "SELECT DISTINCT ON (a) id, a, b FROM small_t ORDER BY a, b DESC",
            false,
        );

        // Table WITH a fitting index uses group_skip, NOT group_topk.
        s.execute_sql("CREATE INDEX idx_u_ab ON u (a, b)").unwrap();
        assert_matches_old(
            &mut s,
            "SELECT DISTINCT ON (a) id, a, b FROM u ORDER BY a, b DESC",
            false,
        );
    }

    #[test]
    fn group_topk_open_tx_savepoints_bailout_memory_cancel_and_serializable() {
        let store = new_store();
        let mut s = Session::new(store, "main");
        s.execute_sql(
            "CREATE TABLE tx_t (id INT8 PRIMARY KEY, a INT8, b INT8, v TEXT);
             INSERT INTO tx_t SELECT i, i % 15, (i * 37) % 1000, 'orig' || i FROM generate_series(1, 3000) i;",
        )
        .unwrap();

        let don_sql = "SELECT DISTINCT ON (a) id, a, b, v FROM tx_t ORDER BY a, b DESC";
        let rn_sql = "SELECT id, a, b, v FROM (SELECT id, a, b, v, row_number() OVER (PARTITION BY a ORDER BY b DESC) rn FROM tx_t) s WHERE rn <= 3";

        // Open tx: insert new winners, update existing rows, delete winners, savepoint + rollback.
        s.execute_sql("BEGIN").unwrap();
        s.execute_sql(
            "INSERT INTO tx_t VALUES (9001, 0, 5000, 'new_win'), (9002, 1, 5000, 'new_win1');
             UPDATE tx_t SET b = 6000, v = 'promoted' WHERE id = 20;
             DELETE FROM tx_t WHERE id IN (SELECT id FROM tx_t WHERE a = 2 AND b > 950);",
        )
        .unwrap();
        assert_matches_old(&mut s, don_sql, true);
        assert_matches_old(&mut s, rn_sql, true);

        s.execute_sql("SAVEPOINT sp1").unwrap();
        s.execute_sql(
            "INSERT INTO tx_t VALUES (9003, 0, 9999, 'sp_win');
             DELETE FROM tx_t WHERE id = 20;",
        )
        .unwrap();
        assert_matches_old(&mut s, don_sql, true);
        assert_matches_old(&mut s, rn_sql, true);

        s.execute_sql("ROLLBACK TO SAVEPOINT sp1").unwrap();
        assert_matches_old(&mut s, don_sql, true);
        assert_matches_old(&mut s, rn_sql, true);
        s.execute_sql("ROLLBACK").unwrap();

        // Memory limit bail-out: clean fallback, zero leaked JOIN_MEMORY, FOLDED not doubled.
        GROUP_TOPK_MEM_LIMIT.set(256);
        super::super::subquery::FOLDED.set(0);
        GROUP_TOPK_HITS.set(0);
        let got = exec(&mut s, don_sql);
        let hits = GROUP_TOPK_HITS.get();
        let folded_bail = super::super::subquery::FOLDED.get();
        GROUP_TOPK_MEM_LIMIT.set(usize::MAX);
        assert_eq!(hits, 0, "expected memory bail-out");
        DISABLE_DISTINCT_ON.set(true);
        super::super::subquery::FOLDED.set(0);
        let want = exec(&mut s, don_sql);
        let folded_old = super::super::subquery::FOLDED.get();
        DISABLE_DISTINCT_ON.set(false);
        assert_eq!(got.rows, want.rows);
        assert_eq!(
            folded_bail, folded_old,
            "FOLDED must not be double-counted after bail-out"
        );

        // High cardinality (3,000 unique groups = 100%): bails out cleanly.
        s.execute_sql(
            "CREATE TABLE hi_card (id INT8 PRIMARY KEY, a INT8, b INT8);
             INSERT INTO hi_card SELECT i, i, i * 3 FROM generate_series(1, 3000) i;",
        )
        .unwrap();
        assert_matches_old(
            &mut s,
            "SELECT DISTINCT ON (a) id, a, b FROM hi_card ORDER BY a, b DESC",
            false,
        );

        // SERIALIZABLE: succeeds and also bails out cleanly without leaking extra reads.
        s.execute_sql("BEGIN ISOLATION LEVEL SERIALIZABLE").unwrap();
        assert_matches_old(&mut s, don_sql, true);
        assert_matches_old(
            &mut s,
            "SELECT DISTINCT ON (a) id, a, b FROM hi_card ORDER BY a, b DESC",
            false,
        );
        s.execute_sql("ROLLBACK").unwrap();

        // Real cancellation propagates as 57014.
        let intr = s.interrupt();
        let cancel_handle = Arc::clone(&intr);
        BEFORE_GROUP_TOPK_SCAN.set(Some(Box::new(move || {
            cancel_handle.cancel();
        })));
        let err = s.execute_sql(don_sql).unwrap_err();
        BEFORE_GROUP_TOPK_SCAN.set(None);
        assert_eq!(err.sqlstate(), "57014");

        // WHERE error falls back cleanly and reports exact 22012.
        let err = s
            .execute_sql(
                "SELECT DISTINCT ON (a) id, a, b FROM tx_t WHERE 1 / (id - 1500) > 0 ORDER BY a, b DESC",
            )
            .unwrap_err();
        assert_eq!(err.sqlstate(), "22012");
    }

    #[test]
    fn group_topk_stale_stats_mid_scan_bailout_nulls_ties_and_tiny_work_mem() {
        let store = new_store();
        let mut s = Session::new(store, "main");

        // 1. Stale statistics — Direction A (stats say unique / huge groups, actual table has 5).
        s.execute_sql(
            "CREATE TABLE stale_hi (id INT8 PRIMARY KEY, a INT8, b INT8, v TEXT);
             INSERT INTO stale_hi SELECT i, i, (i * 17) % 1000, 'x' || i FROM generate_series(1, 3000) i;
             ANALYZE stale_hi;
             UPDATE stale_hi SET a = id % 5;",
        )
        .unwrap();
        let hi_sql = "SELECT DISTINCT ON (a) id, a, b, v FROM stale_hi ORDER BY a, b DESC";
        // Upfront stats check sees stale n_distinct = -1.0 -> bails out cleanly, identical rows.
        assert_matches_old(&mut s, hi_sql, false);
        // After refreshing ANALYZE, stats now report 5 distinct groups -> group_topk hits!
        s.execute_sql("ANALYZE stale_hi").unwrap();
        assert_matches_old(&mut s, hi_sql, true);

        // 2. Stale statistics — Direction B (stats say 5 groups, actual table grows to 35k unique).
        s.execute_sql(
            "CREATE TABLE stale_lo (id INT8 PRIMARY KEY, a INT8, b INT8, v TEXT);
             INSERT INTO stale_lo SELECT i, i % 5, (i * 17) % 1000, 'y' || i FROM generate_series(1, 3000) i;
             ANALYZE stale_lo;
             INSERT INTO stale_lo SELECT i, i, (i * 23) % 10000, 'y' || i FROM generate_series(3001, 38000) i;",
        )
        .unwrap();
        let lo_sql = "SELECT DISTINCT ON (a) id, a, b, v FROM stale_lo ORDER BY a, b DESC";
        // Upfront stats accept (stale n_distinct = 5), then live/final guard bails out cleanly.
        assert_matches_old(&mut s, lo_sql, false);

        // 3. Mid-scan memory bail-out (limit big enough to enter Pass 1 and build many groups, small
        // enough to bail mid-scan) returns identical rows and does not double-count FOLDED.
        s.execute_sql(
            "CREATE TABLE mid_bail (id INT8 PRIMARY KEY, a INT8, b INT8, v TEXT);
             INSERT INTO mid_bail SELECT i, i % 2000, (i * 7919) % 10000, 'm' || i
             FROM generate_series(1, 20000) i;",
        )
        .unwrap();
        let mid_sql = "SELECT id, a, b, v FROM (SELECT id, a, b, v, row_number() OVER (PARTITION BY a ORDER BY b DESC) rn FROM mid_bail) s WHERE rn <= 3";
        GROUP_TOPK_MEM_LIMIT.set(32 * 1024);
        super::super::subquery::FOLDED.set(0);
        GROUP_TOPK_HITS.set(0);
        let got_mid = exec(&mut s, mid_sql);
        let hits_mid = GROUP_TOPK_HITS.get();
        let folded_mid = super::super::subquery::FOLDED.get();
        GROUP_TOPK_MEM_LIMIT.set(usize::MAX);
        assert_eq!(hits_mid, 0, "expected mid-scan memory bail-out");
        DISABLE_WINDOW_TOPN.set(true);
        super::super::subquery::FOLDED.set(0);
        let want_mid = exec(&mut s, mid_sql);
        let folded_old = super::super::subquery::FOLDED.get();
        DISABLE_WINDOW_TOPN.set(false);
        assert_eq!(got_mid.rows, want_mid.rows);
        assert_eq!(folded_mid, folded_old);

        // 4. Exhaustive NULL groups, NULL order values, and ties across flat OneI64 and ManyI64
        // (tests null_masks bit-shifting on inserts, evictions, and multi-thread merges).
        s.execute_sql(
            "CREATE TABLE nt (id INT8 PRIMARY KEY, a INT8, b INT8, tag TEXT);
             INSERT INTO nt SELECT
                 i,
                 CASE WHEN i % 5 = 0 THEN NULL ELSE i % 7 END,
                 CASE WHEN i % 3 = 0 THEN NULL ELSE (i % 4) * 10 END,
                 't' || i
             FROM generate_series(1, 4000) i;",
        )
        .unwrap();
        for sql in [
            "SELECT DISTINCT ON (a) id, a, b, tag FROM nt ORDER BY a NULLS FIRST, b DESC NULLS FIRST",
            "SELECT DISTINCT ON (a) id, a, b, tag FROM nt ORDER BY a NULLS LAST, b DESC NULLS LAST",
            "SELECT DISTINCT ON (a) id, a, b, tag FROM nt ORDER BY a, b ASC NULLS FIRST",
            "SELECT DISTINCT ON (a) id, a, b, tag FROM nt ORDER BY a, b ASC NULLS LAST",
            "SELECT id, a, b, tag FROM (SELECT id, a, b, tag, row_number() OVER (PARTITION BY a ORDER BY b DESC NULLS FIRST) rn FROM nt) s WHERE rn <= 4",
            "SELECT id, a, b, tag FROM (SELECT id, a, b, tag, row_number() OVER (PARTITION BY a ORDER BY b DESC NULLS LAST) rn FROM nt) s WHERE rn <= 4",
            "SELECT id, a, b, tag FROM (SELECT id, a, b, tag, row_number() OVER (PARTITION BY a ORDER BY b ASC NULLS FIRST) rn FROM nt) s WHERE rn <= 4",
            "SELECT id, a, b, tag FROM (SELECT id, a, b, tag, row_number() OVER (PARTITION BY a ORDER BY b ASC NULLS LAST) rn FROM nt) s WHERE rn <= 4",
            "SELECT a, b FROM (SELECT a, b, row_number() OVER (PARTITION BY a ORDER BY b DESC NULLS FIRST) rn FROM nt) s WHERE rn <= 3",
        ] {
            assert_matches_old(&mut s, sql, true);
            let got_1t = with_single_scan_thread(|| exec(&mut s, sql));
            let got_mt = exec(&mut s, sql);
            assert_eq!(got_1t.rows, got_mt.rows, "1T vs 4T mismatch: {sql}");
        }

        // 5. Tiny `work_mem`: streaming succeeds for few groups where the full-table general path
        // would hit OOM (`53200`), and bails out cleanly for many groups without leaking memory.
        s.execute_sql(
            "CREATE TABLE wm_few (id INT8 PRIMARY KEY, a INT8, b INT8, pad TEXT);
             INSERT INTO wm_few SELECT i, i % 10, (i * 7919) % 10000, repeat('p', 120)
             FROM generate_series(1, 10000) i;
             CREATE TABLE wm_many (id INT8 PRIMARY KEY, a INT8, b INT8, pad TEXT);
             INSERT INTO wm_many SELECT i, i % 4000, (i * 7919) % 10000, repeat('p', 120)
             FROM generate_series(1, 10000) i;",
        )
        .unwrap();
        s.execute_sql("SET work_mem = '256kB'").unwrap();
        let wm_few_sql = "SELECT DISTINCT ON (a) id, a, b, pad FROM wm_few ORDER BY a, b DESC";
        GROUP_TOPK_HITS.set(0);
        let got_few = exec(&mut s, wm_few_sql);
        assert_eq!(GROUP_TOPK_HITS.get(), 1);
        assert_eq!(got_few.rows.len(), 10);

        // Under 64kB work_mem with 4,000 groups, group_topk bails cleanly via Held and general
        // path raises 53200 identically to when group_topk is disabled.
        s.execute_sql("SET work_mem = '64kB'").unwrap();
        let wm_many_sql = "SELECT DISTINCT ON (a) id, a, b, pad FROM wm_many ORDER BY a, b DESC";
        GROUP_TOPK_HITS.set(0);
        let err_new = s.execute_sql(wm_many_sql).unwrap_err();
        assert_eq!(GROUP_TOPK_HITS.get(), 0);
        assert_eq!(err_new.sqlstate(), "53200");
        DISABLE_DISTINCT_ON.set(true);
        let err_old = s.execute_sql(wm_many_sql).unwrap_err();
        DISABLE_DISTINCT_ON.set(false);
        assert_eq!(err_old.sqlstate(), "53200");
        s.execute_sql("RESET work_mem").unwrap();
    }

    #[test]
    fn group_topk_random_differential_1_and_4_threads() {
        let store = new_store();
        let mut s = Session::new(store, "main");
        // 12,000 rows: exercises multi-part parallel_fold_in_range with 4 threads AND lone-worker.
        s.execute_sql(
            "CREATE TABLE r (
                id INT8 PRIMARY KEY,
                a INT8,
                b INT8,
                x INT8,
                grp TEXT,
                f FLOAT8,
                n NUMERIC,
                ts TIMESTAMPTZ,
                tag TEXT
            );
            INSERT INTO r SELECT
                i,
                CASE WHEN i % 43 = 0 THEN NULL ELSE (i * 17) % 40 END,
                CASE WHEN i % 31 = 0 THEN NULL ELSE ((i * 7919) % 300) / 3 END,
                (i * 23) % 50,
                CASE WHEN i % 37 = 0 THEN NULL ELSE 'k' || ((i % 25)::text) END,
                CASE i % 11
                    WHEN 0 THEN NULL
                    WHEN 1 THEN 'NaN'::float8
                    WHEN 2 THEN '-0.0'::float8
                    ELSE ((i * 13) % 60)::float8 / 2.0
                END,
                CASE i % 9
                    WHEN 0 THEN NULL
                    WHEN 1 THEN '1.0'::numeric
                    WHEN 2 THEN '1.00'::numeric
                    ELSE ((i * 19) % 70)::numeric / 2.0
                END,
                CASE WHEN i % 29 = 0 THEN NULL
                     ELSE '2025-01-01 00:00:00+00'::timestamptz + ((i * 47) % 200) * INTERVAL '1 minute' END,
                CASE WHEN i % 4 = 0 THEN 'a' ELSE 'b' END
            FROM generate_series(1, 12000) i;",
        )
        .unwrap();

        let mut seed: u64 = 0x51a7_9921_cdef_1234;
        let mut next = || -> usize {
            seed = seed.wrapping_mul(6364136223846793005).wrapping_add(1);
            (seed >> 33) as usize
        };

        let mut hits = 0usize;
        const QUERIES: usize = 60;
        for q in 0..QUERIES {
            let part = match next() % 4 {
                0 => "a",
                1 => "grp",
                2 => "a, tag",
                _ => "n",
            };
            let ord = match next() % 6 {
                0 => "b DESC",
                1 => "b ASC NULLS FIRST",
                2 => "b DESC NULLS LAST, x ASC",
                3 => "f DESC",
                4 => "ts ASC",
                _ => "n DESC, id DESC",
            };
            let wh = match next() % 4 {
                0 => "",
                1 => "WHERE tag = 'b'",
                2 => "WHERE id >= 1000 AND id <= 10500",
                _ => "WHERE b IS NOT NULL AND x > 10",
            };
            let tail = match next() % 4 {
                0 => "",
                1 => "LIMIT 10",
                2 => "LIMIT 7 OFFSET 3",
                _ => "ORDER BY 1 DESC LIMIT 8 OFFSET 1",
            };
            let sql = if next().is_multiple_of(2) {
                let lim = match next() % 3 {
                    0 => "",
                    1 => "LIMIT 10",
                    _ => "LIMIT 6 OFFSET 2",
                };
                format!(
                    "SELECT DISTINCT ON ({part}) id, {part}, b, x FROM r {wh} ORDER BY {part}, {ord} {lim}"
                )
            } else {
                let k = (next() % 8) + 1;
                let pred = match next() % 3 {
                    0 => format!("rn <= {k}"),
                    1 => format!("rn < {}", k + 1),
                    _ => "rn = 1".to_string(),
                };
                format!(
                    "SELECT id, {part}, b, x FROM (SELECT id, {part}, b, x, row_number() OVER (PARTITION BY {part} ORDER BY {ord}) rn FROM r {wh}) s WHERE {pred} {tail}"
                )
            };

            // Verify BOTH multi-thread (4 threads) AND single-thread (lone worker) match general path!
            GROUP_TOPK_HITS.set(0);
            let got_mt = exec(&mut s, &sql);
            hits += GROUP_TOPK_HITS.get();

            GROUP_TOPK_HITS.set(0);
            let got_1t = with_single_scan_thread(|| exec(&mut s, &sql));
            assert_eq!(
                got_mt.rows, got_1t.rows,
                "1-thread vs multi-thread mismatch #{q}: {sql}"
            );

            DISABLE_DISTINCT_ON.set(true);
            DISABLE_WINDOW_TOPN.set(true);
            let want = exec(&mut s, &sql);
            DISABLE_DISTINCT_ON.set(false);
            DISABLE_WINDOW_TOPN.set(false);
            assert_eq!(got_mt.columns, want.columns, "columns mismatch #{q}: {sql}");
            assert_eq!(got_mt.rows, want.rows, "rows mismatch #{q}: {sql}");
            assert_eq!(
                text_rows(&got_mt),
                text_rows(&want),
                "spelling mismatch #{q}: {sql}"
            );
        }
        assert!(
            hits >= QUERIES * 4 / 5,
            "expected group_topk hit on most random unindexed queries, got {hits}/{QUERIES}"
        );
    }

    #[test]
    fn group_topk_covering_pass1_skips_second_pass() {
        let store = new_store();
        let mut s = Session::new(store.clone(), "main");
        s.execute_sql(
            "CREATE TABLE cov (
                id INT8 PRIMARY KEY,
                a INT8,
                b INT8,
                c INT8,
                grp TEXT,
                pad TEXT
            );
            INSERT INTO cov SELECT
                i,
                (i - 1) / 10,
                (i * 7919) % 5000,
                i % 3,
                CASE WHEN i % 19 = 0 THEN NULL ELSE 'g' || ((i - 1) / 10)::text END,
                repeat('x', 80)
            FROM generate_series(1, 5000) i;",
        )
        .unwrap();

        let pages = |s: &mut Session, sql: &str| -> u64 {
            let _ = exec(s, sql);
            let before = store.stats();
            let _ = exec(s, sql);
            let after = store.stats();
            after.cache_hits + after.cache_misses - before.cache_hits - before.cache_misses
        };

        let full = pages(&mut s, "SELECT id, a FROM cov");
        for sql in [
            "SELECT DISTINCT ON (a) a, b FROM cov ORDER BY a, b DESC",
            "SELECT DISTINCT ON (a) a, id FROM cov ORDER BY a, id",
            "SELECT DISTINCT ON (grp) grp, b FROM cov ORDER BY grp NULLS FIRST, b DESC",
            "SELECT DISTINCT ON (a, c) a, c, b FROM cov ORDER BY a, c, b DESC",
            "SELECT DISTINCT ON (a) a FROM cov ORDER BY a",
            "SELECT a, b FROM (SELECT a, b, row_number() OVER (PARTITION BY a ORDER BY b DESC) rn FROM cov) s WHERE rn <= 3",
            "SELECT a, b, c FROM (SELECT a, b, c, row_number() OVER (PARTITION BY a, c ORDER BY b ASC) rn FROM cov) s WHERE rn <= 2",
        ] {
            assert_matches_old(&mut s, sql, true);
            let n = pages(&mut s, sql);
            assert!(
                n <= full + 20,
                "covering Pass 1 should skip Pass 2 point lookups ({n} pages vs {full} full scan): {sql}"
            );
        }
    }

    #[test]
    fn enum_group_key_order_col_and_where_match_declaration_order() {
        let store = new_store();
        let mut s = Session::new(store, "main");
        // Declaration order ('gold' < 'silver' < 'bronze') is intentionally NOT alphabetical.
        s.execute_sql(
            "CREATE TYPE tier_rank AS ENUM ('gold', 'silver', 'bronze');
             CREATE TABLE ev_unidx (
                 id INT8 PRIMARY KEY,
                 grp INT8,
                 tier tier_rank,
                 score INT8
             );
             INSERT INTO ev_unidx SELECT
                 i,
                 (i - 1) % 25,
                 CASE i % 3
                     WHEN 0 THEN 'gold'::tier_rank
                     WHEN 1 THEN 'silver'::tier_rank
                     ELSE 'bronze'::tier_rank
                 END,
                 (i * 37) % 1000
             FROM generate_series(1, 3000) i;
             CREATE TABLE ev_idx (
                 id INT8 PRIMARY KEY,
                 grp INT8,
                 tier tier_rank,
                 score INT8
             );
             INSERT INTO ev_idx SELECT * FROM ev_unidx;
             CREATE INDEX idx_ev_grp_score ON ev_idx (grp, score);
             CREATE INDEX idx_ev_tier_score ON ev_idx (tier, score);",
        )
        .unwrap();

        for tbl in ["ev_unidx", "ev_idx"] {
            let queries = [
                // Enum as group key.
                format!(
                    "SELECT DISTINCT ON (tier) id, tier, score FROM {tbl} ORDER BY tier, score DESC"
                ),
                format!(
                    "SELECT id, tier, score FROM (SELECT id, tier, score, row_number() OVER (PARTITION BY tier ORDER BY score DESC, id ASC) rn FROM {tbl}) s WHERE rn = 1 ORDER BY tier"
                ),
                format!(
                    "SELECT id, tier, score FROM (SELECT id, tier, score, row_number() OVER (PARTITION BY tier ORDER BY score DESC, id ASC) rn FROM {tbl}) s WHERE rn <= 2 ORDER BY tier DESC, rn"
                ),
                // Enum as order column.
                format!(
                    "SELECT DISTINCT ON (grp) id, grp, tier, score FROM {tbl} ORDER BY grp, tier DESC, id ASC"
                ),
                format!(
                    "SELECT DISTINCT ON (grp) id, grp, tier, score FROM {tbl} ORDER BY grp, tier ASC, id ASC"
                ),
                format!(
                    "SELECT id, grp, tier FROM (SELECT id, grp, tier, row_number() OVER (PARTITION BY grp ORDER BY tier DESC, id ASC) rn FROM {tbl}) s WHERE rn = 1 ORDER BY grp"
                ),
                format!(
                    "SELECT id, grp, tier FROM (SELECT id, grp, tier, row_number() OVER (PARTITION BY grp ORDER BY tier ASC, id ASC) rn FROM {tbl}) s WHERE rn <= 2 ORDER BY grp, rn"
                ),
                // Enum in WHERE (inner, outer, and DISTINCT ON) + outer projection.
                format!(
                    "SELECT DISTINCT ON (grp) id, grp, tier, score FROM {tbl} WHERE tier > 'silver'::tier_rank ORDER BY grp, score DESC, id ASC"
                ),
                format!(
                    "SELECT DISTINCT ON (grp) id, grp, tier, score FROM {tbl} WHERE tier < 'bronze'::tier_rank ORDER BY grp, score DESC, id ASC"
                ),
                format!(
                    "SELECT id, grp, tier, (tier > 'silver'::tier_rank) AS is_bronze FROM (SELECT id, grp, tier, score, row_number() OVER (PARTITION BY grp ORDER BY score DESC, id ASC) rn FROM {tbl} WHERE tier > 'gold'::tier_rank) s WHERE rn = 1 ORDER BY grp"
                ),
                format!(
                    "SELECT id, grp, tier, (tier > 'silver'::tier_rank) AS is_bronze FROM (SELECT id, grp, tier, score, row_number() OVER (PARTITION BY grp ORDER BY score DESC, id ASC) rn FROM {tbl}) s WHERE rn = 1 AND tier > 'silver'::tier_rank ORDER BY grp"
                ),
            ];
            for sql in queries {
                let got = exec(&mut s, &sql);
                DISABLE_DISTINCT_ON.set(true);
                DISABLE_WINDOW_TOPN.set(true);
                let want = exec(&mut s, &sql);
                DISABLE_DISTINCT_ON.set(false);
                DISABLE_WINDOW_TOPN.set(false);
                assert_eq!(got.columns, want.columns, "columns mismatch: {sql}");
                assert_eq!(got.rows, want.rows, "rows mismatch: {sql}");
            }
        }

        // Verify exact declaration-order semantics (bronze > silver > gold, NOT alphabetical).
        let r = exec(
            &mut s,
            "SELECT DISTINCT ON (grp) tier FROM ev_unidx WHERE tier > 'silver'::tier_rank ORDER BY grp, score DESC",
        );
        assert_eq!(r.rows.len(), 25);
        assert!(
            r.rows
                .iter()
                .all(|row| row[0] == Value::Text("bronze".into())),
            "tier > 'silver' must select only 'bronze', got: {:?}",
            &r.rows[..3]
        );
        let r2 = exec(
            &mut s,
            "SELECT tier FROM (SELECT grp, tier, row_number() OVER (PARTITION BY grp ORDER BY tier DESC, id ASC) rn FROM ev_unidx) s WHERE rn = 1 ORDER BY grp",
        );
        assert!(
            r2.rows
                .iter()
                .all(|row| row[0] == Value::Text("bronze".into())),
            "ORDER BY tier DESC must pick 'bronze' first, got: {:?}",
            &r2.rows[..3]
        );
        let r3 = exec(
            &mut s,
            "SELECT tier FROM (SELECT tier, score, row_number() OVER (PARTITION BY tier ORDER BY score DESC, id ASC) rn FROM ev_unidx) s WHERE rn = 1 ORDER BY tier",
        );
        assert_eq!(
            r3.rows,
            vec![
                vec![Value::Text("gold".into())],
                vec![Value::Text("silver".into())],
                vec![Value::Text("bronze".into())],
            ]
        );
    }

    #[test]
    fn as_of_commit_skips_fast_paths_and_enforces_later_rls() {
        let store = new_store();
        let mut s = Session::new(store, "main");
        s.execute_sql(
            "CREATE TABLE rls_unidx (id INT8 PRIMARY KEY, grp INT8, score INT8, owner TEXT);
             INSERT INTO rls_unidx SELECT
                 i,
                 (i - 1) % 20,
                 i,
                 CASE WHEN ((i - 1) / 20) % 2 = 0 THEN 'alice' ELSE 'bob' END
             FROM generate_series(1, 3000) i;
             CREATE TABLE rls_idx (id INT8 PRIMARY KEY, grp INT8, score INT8, owner TEXT);
             INSERT INTO rls_idx SELECT * FROM rls_unidx;
             CREATE INDEX idx_rls_grp_score ON rls_idx (grp, score);",
        )
        .unwrap();

        let before_rls = exec(&mut s, "SELECT kvist_current_commit()").rows[0][0].to_pg_text();

        // Enable RLS AFTER `before_rls`.
        s.execute_sql(
            "ALTER TABLE rls_unidx ENABLE ROW LEVEL SECURITY;
             CREATE POLICY p_unidx ON rls_unidx FOR SELECT TO alice USING (owner = 'alice');
             ALTER TABLE rls_idx ENABLE ROW LEVEL SECURITY;
             CREATE POLICY p_idx ON rls_idx FOR SELECT TO alice USING (owner = 'alice');",
        )
        .unwrap();

        s.execute_sql(&format!(
            "BEGIN;
             SET LOCAL ROLE alice;
             SET LOCAL kvist.as_of_commit = '{before_rls}';"
        ))
        .unwrap();

        for tbl in ["rls_unidx", "rls_idx"] {
            for sql in [
                format!(
                    "SELECT DISTINCT ON (grp) id, grp, owner FROM {tbl} ORDER BY grp, score DESC"
                ),
                format!(
                    "SELECT id, grp, owner FROM (SELECT id, grp, owner, row_number() OVER (PARTITION BY grp ORDER BY score DESC) rn FROM {tbl}) s WHERE rn = 1 ORDER BY grp"
                ),
            ] {
                DISTINCT_ON_HITS.set(0);
                WINDOW_TOPN_HITS.set(0);
                GROUP_TOPK_HITS.set(0);
                let got = exec(&mut s, &sql);
                assert_eq!(
                    DISTINCT_ON_HITS.get(),
                    0,
                    "must skip distinct_on under as_of_commit: {sql}"
                );
                assert_eq!(
                    WINDOW_TOPN_HITS.get(),
                    0,
                    "must skip window_topn under as_of_commit: {sql}"
                );
                assert_eq!(
                    GROUP_TOPK_HITS.get(),
                    0,
                    "must skip group_topk under as_of_commit: {sql}"
                );
                assert_eq!(got.rows.len(), 20, "expected 20 groups for alice: {sql}");
                assert!(
                    got.rows.iter().all(|r| r[2] == Value::Text("alice".into())),
                    "RLS policy enabled after as_of_commit must still hide bob's rows: {sql}"
                );
            }
        }
        s.execute_sql("COMMIT;").unwrap();
    }

    #[test]
    fn enum_cast_order_by_and_where_on_plain_table_without_enum_columns() {
        let store = new_store();
        let mut s = Session::new(store, "main");
        // Plain table has NO enum or composite columns; queries cast TEXT -> enum (`x::tier_cast`).
        // Declaration order ('gold' < 'silver' < 'bronze') intentionally disagrees with text order.
        s.execute_sql(
            "CREATE TYPE tier_cast AS ENUM ('gold', 'silver', 'bronze');
             CREATE TABLE plain_txt (id INT8 PRIMARY KEY, grp INT8, x TEXT, score INT8);
             INSERT INTO plain_txt SELECT
                 i,
                 (i - 1) % 20,
                 CASE i % 3
                     WHEN 0 THEN 'gold'
                     WHEN 1 THEN 'silver'
                     ELSE 'bronze'
                 END,
                 (i * 31) % 500
             FROM generate_series(1, 2400) i;
             CREATE INDEX idx_plain_grp_score ON plain_txt (grp, score);",
        )
        .unwrap();

        // Plain SELECT with ORDER BY on an enum cast (`x::tier_cast`), both in SELECT and ORDER BY only.
        let ord_res = exec(
            &mut s,
            "SELECT DISTINCT x::tier_cast FROM plain_txt ORDER BY x::tier_cast ASC",
        );
        assert_eq!(
            ord_res.rows,
            vec![
                vec![Value::Text("gold".into())],
                vec![Value::Text("silver".into())],
                vec![Value::Text("bronze".into())],
            ]
        );
        let ord_desc = exec(
            &mut s,
            "SELECT id, x FROM plain_txt WHERE id <= 6 ORDER BY x::tier_cast DESC, id ASC",
        );
        assert_eq!(
            ord_desc
                .rows
                .iter()
                .map(|r| r[1].to_pg_text())
                .collect::<Vec<_>>(),
            vec!["bronze", "bronze", "silver", "silver", "gold", "gold"]
        );

        // DISTINCT ON + window top-N with enum cast in ORDER BY and WHERE on a table with no enum columns.
        for sql in [
            "SELECT DISTINCT ON (grp) id, grp, x FROM plain_txt ORDER BY grp, x::tier_cast DESC, id ASC",
            "SELECT DISTINCT ON (grp) id, grp, x FROM plain_txt ORDER BY grp, x::tier_cast ASC, id ASC",
            "SELECT DISTINCT ON (grp) id, grp, x FROM plain_txt WHERE x::tier_cast > 'silver' ORDER BY grp, score DESC, id ASC",
            "SELECT id, grp, x FROM (SELECT id, grp, x, row_number() OVER (PARTITION BY grp ORDER BY x::tier_cast DESC, id ASC) rn FROM plain_txt) s WHERE rn = 1 ORDER BY grp",
            "SELECT id, grp, x FROM (SELECT id, grp, x, row_number() OVER (PARTITION BY grp ORDER BY score DESC, id ASC) rn FROM plain_txt WHERE x::tier_cast > 'silver') s WHERE rn = 1 ORDER BY grp",
        ] {
            let got = exec(&mut s, sql);
            DISABLE_DISTINCT_ON.set(true);
            DISABLE_WINDOW_TOPN.set(true);
            let want = exec(&mut s, sql);
            DISABLE_DISTINCT_ON.set(false);
            DISABLE_WINDOW_TOPN.set(false);
            assert_eq!(got.columns, want.columns, "columns mismatch: {sql}");
            assert_eq!(got.rows, want.rows, "rows mismatch: {sql}");
            if sql.contains("DESC, id ASC") || sql.contains("> 'silver'") {
                assert_eq!(got.rows.len(), 20, "expected 20 groups: {sql}");
                assert!(
                    got.rows
                        .iter()
                        .all(|r| r[2] == Value::Text("bronze".into())),
                    "expected declaration-order 'bronze' for: {sql}"
                );
            } else if sql.contains("ASC, id ASC") {
                assert!(
                    got.rows.iter().all(|r| r[2] == Value::Text("gold".into())),
                    "expected declaration-order 'gold' for: {sql}"
                );
            }
        }
    }

    #[test]
    fn odd_numeric_pk_falls_back_and_finds_v1_float_row() {
        use crate::numeric::PgNumeric;
        use crate::types::{encode_row, encode_sort_key};
        use kvist_store::WriteBatch;

        let store = new_store();
        let mut s = Session::new(store.clone(), "main");
        s.execute_sql(
            "CREATE TABLE odd_pk (id NUMERIC PRIMARY KEY, a INT8, b INT8);
             INSERT INTO odd_pk SELECT i::numeric, i % 10, i FROM generate_series(1, 2500) i;",
        )
        .unwrap();

        // Inject one legacy v1 FLOAT-tagged row `(5000, 0, 999999)` directly into storage.
        let table = s.resolve_table_cached(None, "odd_pk").unwrap().unwrap();
        let mut key = s.scope_physical_key(&row_prefix(table.id));
        encode_sort_key(&[Value::Float64(5000.0)], &mut key);
        let val = encode_row(&[
            Value::Numeric(PgNumeric::parse("5000").unwrap()),
            Value::Int64(0),
            Value::Int64(999_999),
        ]);
        let mut wb = WriteBatch::new("main");
        wb.put(key, val);
        store.commit(wb).unwrap();

        for sql in [
            "SELECT DISTINCT ON (a) id, a, b FROM odd_pk WHERE id > 10 ORDER BY a, b DESC",
            "SELECT id, a, b FROM (SELECT id, a, b, row_number() OVER (PARTITION BY a ORDER BY b DESC) rn FROM odd_pk WHERE id > 10) s WHERE rn = 1 ORDER BY a",
        ] {
            GROUP_TOPK_HITS.set(0);
            let got = exec(&mut s, sql);
            assert_eq!(
                GROUP_TOPK_HITS.get(),
                0,
                "odd v1 PK entries must fall back off group_topk: {sql}"
            );
            DISABLE_DISTINCT_ON.set(true);
            DISABLE_WINDOW_TOPN.set(true);
            let want = exec(&mut s, sql);
            DISABLE_DISTINCT_ON.set(false);
            DISABLE_WINDOW_TOPN.set(false);
            assert_eq!(got.rows, want.rows, "rows mismatch: {sql}");
            assert_eq!(
                got.rows[0],
                vec![
                    Value::Numeric(PgNumeric::parse("5000").unwrap()),
                    Value::Int64(0),
                    Value::Int64(999_999),
                ],
                "v1 float-tagged row (5000, 0, 999999) must not be lost: {sql}"
            );
        }
    }

    #[test]
    fn pass2_and_covered_output_track_work_mem_and_skip_where_only_cols() {
        let store = new_store();
        let global = Arc::new(crate::memory::GlobalMemoryBudget::new(64 * 1024 * 1024));
        let mut s = Session::new(store, "main").with_memory_budget(Arc::clone(&global));
        s.execute_sql(
            "CREATE TABLE wide_oom (id INT8 PRIMARY KEY, a INT8, b INT8, pad TEXT);
             INSERT INTO wide_oom SELECT i, (i - 1) % 500, i, repeat('p', 8192)
             FROM generate_series(1, 3000) i;",
        )
        .unwrap();
        assert_eq!(global.used_bytes(), 0);

        s.execute_sql("SET work_mem = '512kB'").unwrap();

        // 500 groups x 8 KB pad (~4 MB) exceeds 512kB work_mem -> must reject with 53200 and leak 0 bytes.
        for sql in [
            "SELECT DISTINCT ON (a) id, a, pad FROM wide_oom ORDER BY a, b DESC",
            "SELECT id, a, pad FROM (SELECT id, a, pad, row_number() OVER (PARTITION BY a ORDER BY b DESC) rn FROM wide_oom) s WHERE rn = 1",
        ] {
            let err = s.execute_sql(sql).unwrap_err();
            assert_eq!(err.sqlstate(), "53200", "expected 53200 for: {sql}");
            assert_eq!(
                global.used_bytes(),
                0,
                "global used_bytes leaked after 53200: {sql}"
            );
        }

        // WHERE-only `pad` must be excluded from `out_mask`, so both Pass 1 covering `(a, b)` and
        // Pass 2 `(id, a, b)` skip the 8 KB `pad` column and succeed under 512kB work_mem!
        for sql in [
            "SELECT DISTINCT ON (a) a, b FROM wide_oom WHERE pad IS NOT NULL ORDER BY a, b DESC",
            "SELECT DISTINCT ON (a) id, a, b FROM wide_oom WHERE pad IS NOT NULL ORDER BY a, b DESC",
            "SELECT a, b FROM (SELECT a, b, row_number() OVER (PARTITION BY a ORDER BY b DESC) rn FROM wide_oom WHERE pad IS NOT NULL) s WHERE rn = 1 ORDER BY a",
            "SELECT id, a, b FROM (SELECT id, a, b, row_number() OVER (PARTITION BY a ORDER BY b DESC) rn FROM wide_oom WHERE pad IS NOT NULL) s WHERE rn = 1 ORDER BY a",
        ] {
            GROUP_TOPK_HITS.set(0);
            let got = exec(&mut s, sql);
            assert_eq!(GROUP_TOPK_HITS.get(), 1, "expected group_topk hit: {sql}");
            assert_eq!(got.rows.len(), 500, "expected 500 groups: {sql}");
            assert_eq!(global.used_bytes(), 0, "zero leaked bytes: {sql}");
        }
    }
}
