//! Compact typed `foldhash` sets and parallel streaming for `EXCEPT` and `INTERSECT` (without
//! `ALL`).
//!
//! Two layers:
//! 1. Parallel streaming of plain single-table operands directly into a compact [`SetOpSet`]
//!    without materializing rows in memory (avoiding hundreds of megabytes on 1M-row right sides).
//! 2. In-memory [`SetOpSet`] fallback for general operands (joins, CTEs, derived tables, small or
//!    indexed tables, `DISTINCT ON`, untyped parameters, `is_tracking_reads()`, or `SERIALIZABLE`).

use std::sync::atomic::{AtomicBool, Ordering::Relaxed};

use super::hashed_rows::{FastSet, PER_ALLOCATION, new_fast_set, set_bytes};
use super::parallel_filter::is_row_condition;
use super::stream::{all_hold, mark_columns};
use super::*;
use crate::memory::{MemoryReservation, estimate_group_key_bytes, estimate_hashable_bytes};

#[cfg(test)]
thread_local! {
    /// Disable streaming and typed-set paths so tests can compare against the baseline path.
    pub(crate) static DISABLE_SET_OP_FAST: Cell<bool> = const { Cell::new(false) };
    /// Counts `(both_stream_hits, right_stream_hits, in_mem_typed_hits)` in tests.
    pub(crate) static SET_OP_HITS: Cell<(usize, usize, usize)> = const { Cell::new((0, 0, 0)) };
}

type SetOpRows = (Vec<ColumnInfo>, Vec<Vec<Value>>);

#[inline]
fn norm_f64_bits(f: f64) -> u64 {
    let norm = match f {
        0.0 => 0.0,
        f if f.is_nan() => f64::NAN,
        f => f,
    };
    norm.to_bits()
}

/// Memory reservation state for a [`SetOpSet`].
struct SetMem {
    mem: MemoryReservation,
    last_cap: usize,
    reserved_table: usize,
}

impl SetMem {
    fn new() -> Self {
        Self {
            mem: MemoryReservation::new(),
            last_cap: 0,
            reserved_table: 0,
        }
    }

    fn sync_cap(&mut self, cap: usize, bytes: usize) -> SqlResult<()> {
        if cap != self.last_cap {
            self.last_cap = cap;
            if bytes > self.reserved_table {
                self.mem.try_grow(bytes - self.reserved_table)?;
                self.reserved_table = bytes;
            }
        }
        Ok(())
    }

    fn grow(&mut self, bytes: usize) -> SqlResult<()> {
        self.mem.try_grow(bytes)
    }
}

#[derive(Clone, Copy, PartialEq, Eq)]
enum InsertRes {
    Added,
    Duplicate,
    UnexpectedType,
}

/// Compact typed set for `EXCEPT` / `INTERSECT` where `NULL` equals `NULL` (SQL set semantics).
enum SetOpSet {
    Int32s {
        set: FastSet<i32>,
        has_null: bool,
    },
    Int64s {
        set: FastSet<i64>,
        has_null: bool,
    },
    Floats {
        set: FastSet<u64>,
        has_null: bool,
    },
    Texts {
        set: FastSet<String>,
        has_null: bool,
    },
    Uuids {
        set: FastSet<[u8; 16]>,
        has_null: bool,
    },
    Any {
        set: FastSet<HashableValue>,
        has_null: bool,
    },
    Multi {
        set: FastSet<Vec<HashableValue>>,
    },
}

impl SetOpSet {
    fn new(col_types: &[DataType], cap_hint: usize, tracking: bool) -> Self {
        let cap = if tracking {
            cap_hint.min(256)
        } else {
            cap_hint
        };
        if let [only] = col_types {
            match only {
                DataType::Int2 | DataType::Int4 | DataType::Int8 | DataType::Oid => Self::Int32s {
                    set: new_fast_set(cap),
                    has_null: false,
                },
                DataType::Float4 | DataType::Float8 => Self::Floats {
                    set: new_fast_set(cap),
                    has_null: false,
                },
                DataType::Text => Self::Texts {
                    set: new_fast_set(cap),
                    has_null: false,
                },
                DataType::Uuid => Self::Uuids {
                    set: new_fast_set(cap),
                    has_null: false,
                },
                _ => Self::Any {
                    set: new_fast_set(cap),
                    has_null: false,
                },
            }
        } else {
            Self::Multi {
                set: new_fast_set(cap),
            }
        }
    }

    fn insert_single(
        &mut self,
        v: &Value,
        mem: &mut SetMem,
        tracking: bool,
    ) -> SqlResult<InsertRes> {
        match self {
            Self::Int32s { set, has_null } => match v {
                Value::Null => {
                    let added = !*has_null;
                    *has_null = true;
                    Ok(if added {
                        InsertRes::Added
                    } else {
                        InsertRes::Duplicate
                    })
                }
                Value::Int64(n) => {
                    if let Ok(n32) = i32::try_from(*n) {
                        let added = set.insert(n32);
                        if added && tracking {
                            mem.sync_cap(set.capacity(), set_bytes(set))?;
                        }
                        Ok(if added {
                            InsertRes::Added
                        } else {
                            InsertRes::Duplicate
                        })
                    } else {
                        let null_flag = *has_null;
                        let mut wide: FastSet<i64> = new_fast_set(set.len() + 1);
                        for &k in set.iter() {
                            wide.insert(i64::from(k));
                        }
                        let added = wide.insert(*n);
                        mem.last_cap = 0;
                        if tracking {
                            mem.sync_cap(wide.capacity(), set_bytes(&wide))?;
                        }
                        *self = Self::Int64s {
                            set: wide,
                            has_null: null_flag,
                        };
                        Ok(if added {
                            InsertRes::Added
                        } else {
                            InsertRes::Duplicate
                        })
                    }
                }
                _ => Ok(InsertRes::UnexpectedType),
            },
            Self::Int64s { set, has_null } => match v {
                Value::Null => {
                    let added = !*has_null;
                    *has_null = true;
                    Ok(if added {
                        InsertRes::Added
                    } else {
                        InsertRes::Duplicate
                    })
                }
                Value::Int64(n) => {
                    let added = set.insert(*n);
                    if added && tracking {
                        mem.sync_cap(set.capacity(), set_bytes(set))?;
                    }
                    Ok(if added {
                        InsertRes::Added
                    } else {
                        InsertRes::Duplicate
                    })
                }
                _ => Ok(InsertRes::UnexpectedType),
            },
            Self::Floats { set, has_null } => match v {
                Value::Null => {
                    let added = !*has_null;
                    *has_null = true;
                    Ok(if added {
                        InsertRes::Added
                    } else {
                        InsertRes::Duplicate
                    })
                }
                Value::Float64(f) => {
                    let added = set.insert(norm_f64_bits(*f));
                    if added && tracking {
                        mem.sync_cap(set.capacity(), set_bytes(set))?;
                    }
                    Ok(if added {
                        InsertRes::Added
                    } else {
                        InsertRes::Duplicate
                    })
                }
                _ => Ok(InsertRes::UnexpectedType),
            },
            Self::Texts { set, has_null } => match v {
                Value::Null => {
                    let added = !*has_null;
                    *has_null = true;
                    Ok(if added {
                        InsertRes::Added
                    } else {
                        InsertRes::Duplicate
                    })
                }
                Value::Text(s) if !set.contains(s.as_str()) => {
                    let owned = s.clone();
                    let heap = if tracking {
                        owned.capacity() + PER_ALLOCATION
                    } else {
                        0
                    };
                    set.insert(owned);
                    if tracking {
                        mem.sync_cap(set.capacity(), set_bytes(set))?;
                        mem.grow(heap)?;
                    }
                    Ok(InsertRes::Added)
                }
                Value::Text(_) => Ok(InsertRes::Duplicate),
                _ => Ok(InsertRes::UnexpectedType),
            },
            Self::Uuids { set, has_null } => match v {
                Value::Null => {
                    let added = !*has_null;
                    *has_null = true;
                    Ok(if added {
                        InsertRes::Added
                    } else {
                        InsertRes::Duplicate
                    })
                }
                Value::Uuid(u) => {
                    let added = set.insert(*u.as_bytes());
                    if added && tracking {
                        mem.sync_cap(set.capacity(), set_bytes(set))?;
                    }
                    Ok(if added {
                        InsertRes::Added
                    } else {
                        InsertRes::Duplicate
                    })
                }
                _ => Ok(InsertRes::UnexpectedType),
            },
            Self::Any { set, has_null } => {
                if v.is_null() {
                    let added = !*has_null;
                    *has_null = true;
                    return Ok(if added {
                        InsertRes::Added
                    } else {
                        InsertRes::Duplicate
                    });
                }
                let k = HashableValue::from_value(v);
                let heap = if tracking {
                    estimate_hashable_bytes(&k).saturating_sub(size_of::<HashableValue>())
                } else {
                    0
                };
                if set.insert(k) {
                    if tracking {
                        mem.sync_cap(set.capacity(), set_bytes(set))?;
                        mem.grow(heap)?;
                    }
                    Ok(InsertRes::Added)
                } else {
                    Ok(InsertRes::Duplicate)
                }
            }
            Self::Multi { .. } => Ok(InsertRes::UnexpectedType),
        }
    }

    fn insert_cols(
        &mut self,
        row: &[Value],
        cols: &[usize],
        mem: &mut SetMem,
        tracking: bool,
    ) -> SqlResult<InsertRes> {
        if let [only] = cols {
            return self.insert_single(row[*only].loaded()?, mem, tracking);
        }
        let Self::Multi { set } = self else {
            return Ok(InsertRes::UnexpectedType);
        };
        let mut key = Vec::with_capacity(cols.len());
        for &c in cols {
            key.push(HashableValue::from_value(row[c].loaded()?));
        }
        let heap = if tracking {
            estimate_group_key_bytes(&key).saturating_sub(size_of::<Vec<HashableValue>>())
        } else {
            0
        };
        if set.insert(key) {
            if tracking {
                mem.sync_cap(set.capacity(), set_bytes(set))?;
                mem.grow(heap)?;
            }
            Ok(InsertRes::Added)
        } else {
            Ok(InsertRes::Duplicate)
        }
    }

    fn insert_row(
        &mut self,
        row: &[Value],
        mem: &mut SetMem,
        tracking: bool,
    ) -> SqlResult<InsertRes> {
        if let [only] = row {
            return self.insert_single(only, mem, tracking);
        }
        let Self::Multi { set } = self else {
            return Ok(InsertRes::UnexpectedType);
        };
        let key: Vec<HashableValue> = row.iter().map(HashableValue::from_value).collect();
        let heap = if tracking {
            estimate_group_key_bytes(&key).saturating_sub(size_of::<Vec<HashableValue>>())
        } else {
            0
        };
        if set.insert(key) {
            if tracking {
                mem.sync_cap(set.capacity(), set_bytes(set))?;
                mem.grow(heap)?;
            }
            Ok(InsertRes::Added)
        } else {
            Ok(InsertRes::Duplicate)
        }
    }

    #[inline]
    fn accepts_row(&self, row: &[Value]) -> bool {
        match (self, row) {
            (Self::Int32s { .. } | Self::Int64s { .. }, [v]) => {
                matches!(v, Value::Null | Value::Int64(_))
            }
            (Self::Floats { .. }, [v]) => matches!(v, Value::Null | Value::Float64(_)),
            (Self::Texts { .. }, [v]) => matches!(v, Value::Null | Value::Text(_)),
            (Self::Uuids { .. }, [v]) => matches!(v, Value::Null | Value::Uuid(_)),
            (Self::Any { .. }, [_]) => true,
            (Self::Multi { .. }, _) => true,
            _ => false,
        }
    }

    #[inline]
    fn contains_single(&self, v: &Value) -> bool {
        match self {
            Self::Int32s { set, has_null } => match v {
                Value::Null => *has_null,
                Value::Int64(n) => i32::try_from(*n).is_ok_and(|k| set.contains(&k)),
                _ => false,
            },
            Self::Int64s { set, has_null } => match v {
                Value::Null => *has_null,
                Value::Int64(n) => set.contains(n),
                _ => false,
            },
            Self::Floats { set, has_null } => match v {
                Value::Null => *has_null,
                Value::Float64(f) => set.contains(&norm_f64_bits(*f)),
                _ => false,
            },
            Self::Texts { set, has_null } => match v {
                Value::Null => *has_null,
                Value::Text(s) => set.contains(s.as_str()),
                _ => false,
            },
            Self::Uuids { set, has_null } => match v {
                Value::Null => *has_null,
                Value::Uuid(u) => set.contains(u.as_bytes()),
                _ => false,
            },
            Self::Any { set, has_null } => {
                if v.is_null() {
                    *has_null
                } else {
                    set.contains(&HashableValue::from_value(v))
                }
            }
            Self::Multi { .. } => false,
        }
    }

    fn contains_cols(
        &self,
        row: &[Value],
        cols: &[usize],
        scratch: &mut Vec<HashableValue>,
    ) -> SqlResult<bool> {
        if let [only] = cols {
            return Ok(self.contains_single(row[*only].loaded()?));
        }
        let Self::Multi { set } = self else {
            return Ok(false);
        };
        scratch.clear();
        for &c in cols {
            scratch.push(HashableValue::from_value(row[c].loaded()?));
        }
        Ok(set.contains(scratch))
    }

    fn remove_row(&mut self, row: &[Value], scratch: &mut Vec<HashableValue>) -> bool {
        if let [only] = row {
            return match self {
                Self::Int32s { set, has_null } => match only {
                    Value::Null => std::mem::take(has_null),
                    Value::Int64(n) => i32::try_from(*n).is_ok_and(|k| set.remove(&k)),
                    _ => false,
                },
                Self::Int64s { set, has_null } => match only {
                    Value::Null => std::mem::take(has_null),
                    Value::Int64(n) => set.remove(n),
                    _ => false,
                },
                Self::Floats { set, has_null } => match only {
                    Value::Null => std::mem::take(has_null),
                    Value::Float64(f) => set.remove(&norm_f64_bits(*f)),
                    _ => false,
                },
                Self::Texts { set, has_null } => match only {
                    Value::Null => std::mem::take(has_null),
                    Value::Text(s) => set.remove(s.as_str()),
                    _ => false,
                },
                Self::Uuids { set, has_null } => match only {
                    Value::Null => std::mem::take(has_null),
                    Value::Uuid(u) => set.remove(u.as_bytes()),
                    _ => false,
                },
                Self::Any { set, has_null } => {
                    if only.is_null() {
                        std::mem::take(has_null)
                    } else {
                        set.remove(&HashableValue::from_value(only))
                    }
                }
                Self::Multi { .. } => false,
            };
        }
        let Self::Multi { set } = self else {
            return false;
        };
        scratch.clear();
        for v in row {
            scratch.push(HashableValue::from_value(v));
        }
        set.remove(scratch)
    }

    fn merge_from(
        &mut self,
        other: Self,
        mem: &mut SetMem,
        tracking: bool,
        interrupt: &Interrupt,
    ) -> SqlResult<()> {
        match (self, other) {
            (
                Self::Int32s {
                    set: dst,
                    has_null: dn,
                },
                Self::Int32s {
                    set: src,
                    has_null: sn,
                },
            ) => {
                *dn |= sn;
                for k in src {
                    interrupt.tick()?;
                    if dst.insert(k) && tracking {
                        mem.sync_cap(dst.capacity(), set_bytes(dst))?;
                    }
                }
            }
            (
                dst_self @ Self::Int32s { .. },
                Self::Int64s {
                    set: mut src,
                    has_null: sn,
                },
            ) => {
                let Self::Int32s {
                    set: dst,
                    has_null: dn,
                } = dst_self
                else {
                    unreachable!();
                };
                let null_flag = *dn | sn;
                mem.last_cap = 0;
                if tracking {
                    mem.sync_cap(src.capacity(), set_bytes(&src))?;
                }
                for &k in dst.iter() {
                    interrupt.tick()?;
                    if src.insert(i64::from(k)) && tracking {
                        mem.sync_cap(src.capacity(), set_bytes(&src))?;
                    }
                }
                *dst_self = Self::Int64s {
                    set: src,
                    has_null: null_flag,
                };
            }
            (
                Self::Int64s {
                    set: dst,
                    has_null: dn,
                },
                Self::Int32s {
                    set: src,
                    has_null: sn,
                },
            ) => {
                *dn |= sn;
                for k in src {
                    interrupt.tick()?;
                    if dst.insert(i64::from(k)) && tracking {
                        mem.sync_cap(dst.capacity(), set_bytes(dst))?;
                    }
                }
            }
            (
                Self::Int64s {
                    set: dst,
                    has_null: dn,
                },
                Self::Int64s {
                    set: src,
                    has_null: sn,
                },
            ) => {
                *dn |= sn;
                for k in src {
                    interrupt.tick()?;
                    if dst.insert(k) && tracking {
                        mem.sync_cap(dst.capacity(), set_bytes(dst))?;
                    }
                }
            }
            (
                Self::Floats {
                    set: dst,
                    has_null: dn,
                },
                Self::Floats {
                    set: src,
                    has_null: sn,
                },
            ) => {
                *dn |= sn;
                for k in src {
                    interrupt.tick()?;
                    if dst.insert(k) && tracking {
                        mem.sync_cap(dst.capacity(), set_bytes(dst))?;
                    }
                }
            }
            (
                Self::Texts {
                    set: dst,
                    has_null: dn,
                },
                Self::Texts {
                    set: src,
                    has_null: sn,
                },
            ) => {
                *dn |= sn;
                for k in src {
                    interrupt.tick()?;
                    if !dst.contains(k.as_str()) {
                        let heap = if tracking {
                            k.capacity() + PER_ALLOCATION
                        } else {
                            0
                        };
                        dst.insert(k);
                        if tracking {
                            mem.sync_cap(dst.capacity(), set_bytes(dst))?;
                            mem.grow(heap)?;
                        }
                    }
                }
            }
            (
                Self::Uuids {
                    set: dst,
                    has_null: dn,
                },
                Self::Uuids {
                    set: src,
                    has_null: sn,
                },
            ) => {
                *dn |= sn;
                for k in src {
                    interrupt.tick()?;
                    if dst.insert(k) && tracking {
                        mem.sync_cap(dst.capacity(), set_bytes(dst))?;
                    }
                }
            }
            (
                Self::Any {
                    set: dst,
                    has_null: dn,
                },
                Self::Any {
                    set: src,
                    has_null: sn,
                },
            ) => {
                *dn |= sn;
                for k in src {
                    interrupt.tick()?;
                    let heap = if tracking {
                        estimate_hashable_bytes(&k).saturating_sub(size_of::<HashableValue>())
                    } else {
                        0
                    };
                    if dst.insert(k) && tracking {
                        mem.sync_cap(dst.capacity(), set_bytes(dst))?;
                        mem.grow(heap)?;
                    }
                }
            }
            (Self::Multi { set: dst }, Self::Multi { set: src }) => {
                for k in src {
                    interrupt.tick()?;
                    let heap = if tracking {
                        estimate_group_key_bytes(&k).saturating_sub(size_of::<Vec<HashableValue>>())
                    } else {
                        0
                    };
                    if dst.insert(k) && tracking {
                        mem.sync_cap(dst.capacity(), set_bytes(dst))?;
                        mem.grow(heap)?;
                    }
                }
            }
            _ => unreachable!("mismatched SetOpSet variants"),
        }
        Ok(())
    }
}

/// Unwrap a plain `SelectStmt` leaf, skipping `DISTINCT ON`, `ORDER BY`, `LIMIT`, `OFFSET`, `WITH`,
/// and locking clauses.
fn unwrap_plain_select(mut expr: &SetExpr) -> Option<&SelectStmt> {
    loop {
        match expr {
            SetExpr::Select(sel) => {
                return sel.distinct_on.is_empty().then_some(sel);
            }
            SetExpr::Query(q) => {
                if !q.with.is_empty()
                    || !q.order_by.is_empty()
                    || q.limit.is_some()
                    || q.offset.is_some()
                    || q.locking.is_some()
                {
                    return None;
                }
                expr = &q.body;
            }
            _ => return None,
        }
    }
}

fn is_plain_text_display(display: Option<&str>) -> bool {
    let Some(d) = display else {
        return true;
    };
    let lower = d.to_ascii_lowercase();
    let base = lower.split('(').next().unwrap_or(&lower).trim();
    matches!(
        base,
        "text" | "varchar" | "character varying" | "char" | "character" | "bpchar"
    )
}

fn unify_stream_type(
    l_dt: &DataType,
    l_disp: Option<&str>,
    r_dt: &DataType,
    r_disp: Option<&str>,
) -> Option<DataType> {
    use DataType::*;
    if matches!(l_dt, Shown(_) | Composite(_) | Array(_))
        || matches!(r_dt, Shown(_) | Composite(_) | Array(_))
    {
        return None;
    }
    match (l_dt, r_dt) {
        (Int2 | Int4 | Int8, Int2 | Int4 | Int8) => Some(match (l_dt, r_dt) {
            (Int8, _) | (_, Int8) => Int8,
            (Int4, _) | (_, Int4) => Int4,
            _ => Int2,
        }),
        (Float4 | Float8, Float4 | Float8) => Some(match (l_dt, r_dt) {
            (Float8, _) | (_, Float8) => Float8,
            _ => Float4,
        }),
        (Text, Text) => {
            if l_disp == r_disp || (is_plain_text_display(l_disp) && is_plain_text_display(r_disp))
            {
                Some(Text)
            } else {
                None
            }
        }
        (a, b) if a == b => Some(a.clone()),
        _ => None,
    }
}

struct StreamSide {
    table: Arc<TableSchema>,
    names: Vec<(Option<String>, String)>,
    types: Vec<DataType>,
    col_indices: Vec<usize>,
    out_names: Vec<String>,
    col_types: Vec<DataType>,
    col_displays: Vec<Option<String>>,
    filters: Vec<stream::Check>,
    is_seq_scan: bool,
}

struct RightPart {
    row: Vec<Value>,
    set: SetOpSet,
    mem: SetMem,
}

struct LeftPart {
    row: Vec<Value>,
    probe: Vec<HashableValue>,
    seen: SetOpSet,
    seen_mem: SetMem,
    rows: Vec<Vec<Value>>,
    out_mem: MemoryReservation,
}

impl Session {
    /// Execute `EXCEPT` (`is_except == true`) or `INTERSECT` (`is_except == false`) without `ALL`,
    /// streaming plain single-table operands directly into compact typed `foldhash` sets when
    /// beneficial, and using [`SetOpSet`] in memory otherwise.
    #[inline(never)]
    pub(super) fn exec_set_op_distinct(
        &self,
        is_except: bool,
        left: &SetExpr,
        right: &SetExpr,
        params: &[Value],
        ctes: &CteMap,
    ) -> SqlResult<SetOpRows> {
        let what = if is_except { "EXCEPT" } else { "INTERSECT" };
        #[cfg(test)]
        if DISABLE_SET_OP_FAST.get() {
            return self.exec_set_op_baseline(is_except, left, right, params, ctes);
        }

        let is_serializable =
            (self.tx.as_ref()).is_some_and(|tx| tx.isolation == IsolationLevel::Serializable);
        let has_untyped_param = self.param_types.borrow().iter().any(Option::is_none);
        let can_stream_env = !self.is_tracking_reads()
            && !is_serializable
            && !has_untyped_param
            && self.outer().is_empty()
            && !self.needs_ctid.get()
            && !self.read_all_columns.get();

        if can_stream_env
            && let Some(r_side) =
                self.try_plan_stream_side(right, parallel_filter::MIN_ROWS, params, ctes)?
            && r_side.is_seq_scan
        {
            if let Some(l_side) = self.try_plan_stream_side(left, 0, params, ctes)?
                && l_side.is_seq_scan
                && l_side.col_indices.len() == r_side.col_indices.len()
            {
                let mut common_types = Vec::with_capacity(l_side.col_indices.len());
                let mut compat = true;
                for i in 0..l_side.col_indices.len() {
                    let Some(dt) = unify_stream_type(
                        &l_side.col_types[i],
                        l_side.col_displays[i].as_deref(),
                        &r_side.col_types[i],
                        r_side.col_displays[i].as_deref(),
                    ) else {
                        compat = false;
                        break;
                    };
                    common_types.push(dt);
                }
                if compat
                    && let Some(res) = self.run_both_stream_set_op(
                        is_except,
                        &l_side,
                        &r_side,
                        &common_types,
                        params,
                    )?
                {
                    #[cfg(test)]
                    {
                        let (a, b, c) = SET_OP_HITS.get();
                        SET_OP_HITS.set((a + 1, b, c));
                    }
                    return Ok(res);
                }
            }

            // Stream right side only when left has concrete known types compatible with right
            // (skips untyped params `$1`, untyped string literals, and NULL literals).
            let (left_known, left_sure) = self.known_types(left, ctes);
            if kvist_store::offload_triggered() {
                return Err(SqlError::needs_offload());
            }
            if left_sure && left_known.len() == r_side.col_indices.len() {
                let mut common_types = Vec::with_capacity(left_known.len());
                let mut compat = true;
                for (i, lt) in left_known.iter().enumerate() {
                    let Some(l_dt) = lt else {
                        compat = false;
                        break;
                    };
                    // Avoid silently accepting mismatched custom enums/domains when left is text.
                    if *l_dt == DataType::Text
                        && !is_plain_text_display(r_side.col_displays[i].as_deref())
                    {
                        compat = false;
                        break;
                    }
                    let Some(dt) = unify_stream_type(
                        l_dt,
                        None,
                        &r_side.col_types[i],
                        r_side.col_displays[i].as_deref(),
                    ) else {
                        compat = false;
                        break;
                    };
                    common_types.push(dt);
                }
                if compat {
                    let (mut lcols, lrows) =
                        self.exec_set_expr(left, params, ctes, &[], None, None)?;
                    let runtime_ok = lcols.len() == common_types.len()
                        && lcols
                            .iter()
                            .zip(left_known.iter())
                            .all(|(c, kt)| kt.as_ref() == Some(&c.data_type));
                    if runtime_ok
                        && let Some((mut right_set, mut right_mem)) =
                            self.stream_side_into_set(&r_side, &common_types, params)?
                        && lrows.iter().all(|r| right_set.accepts_row(r))
                    {
                        for (col, dt) in lcols.iter_mut().zip(common_types.iter()) {
                            col.data_type = dt.clone();
                        }
                        let kept = self.filter_rows_with_set(
                            is_except,
                            lrows,
                            &mut right_set,
                            &mut right_mem,
                        )?;
                        #[cfg(test)]
                        {
                            let (a, b, c) = SET_OP_HITS.get();
                            SET_OP_HITS.set((a, b + 1, c));
                        }
                        return Ok((lcols, kept));
                    }
                    // Never execute `left` twice: run `right` and unify with already-computed left.
                    let (rcols, rrows) =
                        self.exec_set_expr(right, params, ctes, &[], None, None)?;
                    let (cols, lrows, rrows) = self.unify_operands(
                        what,
                        (left, lcols, lrows),
                        (right, rcols, rrows),
                        ctes,
                    )?;
                    let kept = self.exec_in_memory_set_op(is_except, &cols, lrows, &rrows)?;
                    return Ok((cols, kept));
                }
            }
        }

        // General path: run `exec_operands` for exact PostgreSQL type coercion, then filter with
        // compact typed `SetOpSet` (`foldhash`) instead of SipHash `HashMap<GroupKey, usize>`.
        let (cols, lrows, rrows) = self.exec_operands(what, left, right, params, ctes)?;
        let kept = self.exec_in_memory_set_op(is_except, &cols, lrows, &rrows)?;
        #[cfg(test)]
        {
            let (a, b, c) = SET_OP_HITS.get();
            SET_OP_HITS.set((a, b, c + 1));
        }
        Ok((cols, kept))
    }

    fn try_plan_stream_side(
        &self,
        expr: &SetExpr,
        min_rows: u64,
        params: &[Value],
        ctes: &CteMap,
    ) -> SqlResult<Option<StreamSide>> {
        let Some(raw_sel) = unwrap_plain_select(expr) else {
            return Ok(None);
        };
        if !raw_sel.group_by.is_empty()
            || raw_sel.having.is_some()
            || !raw_sel.joins.is_empty()
            || raw_sel.from.len() != 1
            || raw_sel.projection.is_empty()
            || has_aggregates(raw_sel)
        {
            return Ok(None);
        }
        let TableFactor::Table {
            schema,
            name,
            as_of: None,
            alias,
        } = &raw_sel.from[0]
        else {
            return Ok(None);
        };
        let schema_name = schema.as_deref();
        if is_system_name(schema_name, name)
            || (schema_name.is_none() && ctes.contains_key(&name.to_ascii_lowercase()))
            || self.is_view(schema_name, name)?
        {
            return Ok(None);
        }
        let Some(table) = self.resolve_table_cached(schema_name, name)? else {
            return Ok(None);
        };
        if table.is_unpopulated_matview() {
            return Ok(None);
        }
        // Bail out early on tiny tables before enum/RLS/plan setup.
        if min_rows > 0 && self.rough_rows(&table)? < min_rows {
            return Ok(None);
        }

        // Apply enum ordering rewrites before inspecting WHERE (matches `exec_select`).
        let sel = self.with_enum_order(raw_sel, params, ctes)?;
        let qual = alias.as_deref().unwrap_or(&table.name);
        let rls_pred = self.rls_using_predicate(&table, qual, rls::RlsCommand::Select)?;
        if let Some(p) = &rls_pred
            && (rls::rls_needs_eval_row(p) || rls::force_old_rls_eval())
        {
            return Ok(None);
        }

        let names = column_bindings(&table, qual);
        let types = column_types(&table);

        // Only stream bare column projections (rejects untyped params, NULL/text literals, casts,
        // wildcards, and arbitrary expressions).
        let mut col_indices = Vec::with_capacity(sel.projection.len());
        let mut out_names = Vec::with_capacity(sel.projection.len());
        let mut col_types = Vec::with_capacity(sel.projection.len());
        let mut col_displays = Vec::with_capacity(sel.projection.len());
        for item in &sel.projection {
            let SelectItem::Expr { expr, alias } = item else {
                return Ok(None);
            };
            let Some(ci) = select::column_of(expr, &names) else {
                return Ok(None);
            };
            let col = &table.columns[ci];
            if col.is_domain {
                return Ok(None);
            }
            col_indices.push(ci);
            out_names.push(alias.clone().unwrap_or_else(|| col.name.clone()));
            col_types.push(col.data_type.clone());
            col_displays.push(col.type_display.clone());
        }

        // Build right/left filter checks with RLS strictly on the left for leakproof ordering.
        let mut filters: Vec<stream::Check> = Vec::new();
        let mut rls_folded_for_plan: Option<Expr> = None;
        if let Some(pred) = &rls_pred {
            let empty_ctes = CteMap::new();
            let rls_res = self.resolve_condition(pred, "POLICY", &names, &types, &empty_ctes)?;
            let rls_folded = self.fold_stable_session(&rls_res, params).into_owned();
            let mut rls_parts = Vec::new();
            split_and_conjuncts(&rls_folded, &mut rls_parts);
            for p in rls_parts {
                if !is_row_condition(p, &names) {
                    return Ok(None);
                }
                filters.push((compile_expr(p, &names, params), p.clone()));
            }
            rls_folded_for_plan = Some(rls_folded);
        }

        let mut user_folded_for_plan: Option<Expr> = None;
        if let Some(wc) = &sel.where_clause {
            if contains_subquery(wc) || contains_volatile(wc) {
                return Ok(None);
            }
            let res = self.resolve_condition(wc, "WHERE", &names, &types, ctes)?;
            let folded = self.fold_stable_session(&res, params).into_owned();
            let mut parts = Vec::new();
            split_and_conjuncts(&folded, &mut parts);
            for p in parts {
                if !is_row_condition(p, &names) {
                    return Ok(None);
                }
                filters.push((compile_expr(p, &names, params), p.clone()));
            }
            user_folded_for_plan = Some(folded);
        }

        // Never turn a selective index lookup/range scan into a full-table scan.
        let plan_where = match &rls_folded_for_plan {
            Some(rls_expr) => Some(rls_expr),
            None => user_folded_for_plan.as_ref(),
        };
        let view = self.base_view()?;
        let stats_lookup = self.stats_lookup();
        let planning = Planning {
            view: &view,
            env: &RowEnv::empty(params, &self.branch),
            interrupt: &self.interrupt,
            max_lookup_cost: u64::MAX,
            known_rows: &[],
            stats: Some(&stats_lookup),
        };
        let plan = plan_table_scan(&planning, &table, Some(qual), plan_where, &[], None)?;
        let is_seq_scan = matches!(plan, ScanPlan::SeqScan { .. });

        Ok(Some(StreamSide {
            table,
            names,
            types,
            col_indices,
            out_names,
            col_types,
            col_displays,
            filters,
            is_seq_scan,
        }))
    }

    fn stream_side_into_set(
        &self,
        side: &StreamSide,
        common_types: &[DataType],
        params: &[Value],
    ) -> SqlResult<Option<(SetOpSet, SetMem)>> {
        let mut mask = vec![false; side.table.columns.len()];
        for &ci in &side.col_indices {
            mask[ci] = true;
        }
        for (_, expr) in &side.filters {
            mark_columns(expr, &side.names, &mut mask);
        }
        let max_col = mask.iter().rposition(|&b| b).map_or(0, |i| i + 1);
        let columns = Columns::new(side.table.id, mask.clone());
        let decoder = RowDecoder::new(&side.table);
        let start = row_prefix(side.table.id);
        let end = next_prefix(&start);
        let env = RowEnv {
            col_names: &side.names,
            types: &side.types,
            ..RowEnv::empty(params, &self.branch)
        };
        let tracking = memory::is_tracking_active();
        let has_failed = AtomicBool::new(false);
        let fatal_error: OnceLock<SqlError> = OnceLock::new();
        let row_cost = if side.filters.is_empty() {
            1
        } else {
            parallel_filter::ROW_COST
        };

        let parts = self
            .fold_keyed_range(
                (Some(start), end),
                None,
                Some(&columns),
                row_cost,
                || RightPart {
                    row: row_not_loaded(side.table.id, side.table.columns.len()),
                    set: SetOpSet::new(common_types, 0, tracking),
                    mem: SetMem::new(),
                },
                |part, _, raw| {
                    if has_failed.load(Relaxed) {
                        return Err(SqlError::internal("another thread has failed"));
                    }
                    let res: SqlResult<()> = (|| {
                        decoder.decode_into_mask(raw, &mask, max_col, &mut part.row)?;
                        if !side.filters.is_empty() && !all_hold(&side.filters, &part.row, &env)? {
                            return Ok(());
                        }
                        if part.set.insert_cols(
                            &part.row,
                            &side.col_indices,
                            &mut part.mem,
                            tracking,
                        )? == InsertRes::UnexpectedType
                        {
                            return Err(SqlError::internal("unexpected value kind in set op"));
                        }
                        Ok(())
                    })();
                    if let Err(e) = res {
                        has_failed.store(true, Relaxed);
                        if matches!(
                            e,
                            SqlError::ColumnNotRead { .. }
                                | SqlError::Store(_)
                                | SqlError::OutOfMemory(_)
                        ) {
                            let _ = fatal_error.set(e);
                            return Err(SqlError::internal("another thread has failed"));
                        }
                        return Err(e);
                    }
                    Ok(())
                },
            )
            .map_err(|e| fatal_error.into_inner().unwrap_or(e));

        let parts = match parts {
            Ok(parts) => parts,
            Err(e) => {
                self.if_retry_may_help(e)?;
                return Ok(None);
            }
        };

        self.with_view(|v| self.count_read(v, side.table.id, None))?;

        let mut iter = parts.into_iter();
        let (mut set, mut mem) = match iter.next() {
            Some(first) => (first.set, first.mem),
            None => (SetOpSet::new(common_types, 0, tracking), SetMem::new()),
        };
        for part in iter {
            set.merge_from(part.set, &mut mem, tracking, &self.interrupt)?;
        }
        Ok(Some((set, mem)))
    }

    fn run_both_stream_set_op(
        &self,
        is_except: bool,
        l_side: &StreamSide,
        r_side: &StreamSide,
        common_types: &[DataType],
        params: &[Value],
    ) -> SqlResult<Option<SetOpRows>> {
        let Some((right_set, right_mem)) =
            self.stream_side_into_set(r_side, common_types, params)?
        else {
            return Ok(None);
        };

        let mut mask = vec![false; l_side.table.columns.len()];
        for &ci in &l_side.col_indices {
            mask[ci] = true;
        }
        for (_, expr) in &l_side.filters {
            mark_columns(expr, &l_side.names, &mut mask);
        }
        let max_col = mask.iter().rposition(|&b| b).map_or(0, |i| i + 1);
        let columns = Columns::new(l_side.table.id, mask.clone());
        let decoder = RowDecoder::new(&l_side.table);
        let start = row_prefix(l_side.table.id);
        let end = next_prefix(&start);
        let env = RowEnv {
            col_names: &l_side.names,
            types: &l_side.types,
            ..RowEnv::empty(params, &self.branch)
        };
        let tracking = memory::is_tracking_active();
        let has_failed = AtomicBool::new(false);
        let fatal_error: OnceLock<SqlError> = OnceLock::new();
        let row_cost = if l_side.filters.is_empty() {
            1
        } else {
            parallel_filter::ROW_COST
        };

        let parts = self
            .fold_keyed_range(
                (Some(start), end),
                None,
                Some(&columns),
                row_cost,
                || LeftPart {
                    row: row_not_loaded(l_side.table.id, l_side.table.columns.len()),
                    probe: Vec::with_capacity(l_side.col_indices.len()),
                    seen: SetOpSet::new(common_types, 0, tracking),
                    seen_mem: SetMem::new(),
                    rows: Vec::new(),
                    out_mem: MemoryReservation::new(),
                },
                |part, _, raw| {
                    if has_failed.load(Relaxed) {
                        return Err(SqlError::internal("another thread has failed"));
                    }
                    let res: SqlResult<()> = (|| {
                        decoder.decode_into_mask(raw, &mask, max_col, &mut part.row)?;
                        if !l_side.filters.is_empty()
                            && !all_hold(&l_side.filters, &part.row, &env)?
                        {
                            return Ok(());
                        }
                        let in_right = right_set.contains_cols(
                            &part.row,
                            &l_side.col_indices,
                            &mut part.probe,
                        )?;
                        let keep = if is_except { !in_right } else { in_right };
                        if !keep {
                            return Ok(());
                        }
                        match part.seen.insert_cols(
                            &part.row,
                            &l_side.col_indices,
                            &mut part.seen_mem,
                            tracking,
                        )? {
                            InsertRes::Added => {
                                let mut out_row = Vec::with_capacity(l_side.col_indices.len());
                                for &ci in &l_side.col_indices {
                                    out_row.push(part.row[ci].loaded()?.clone());
                                }
                                part.out_mem.try_grow_row(&out_row)?;
                                part.rows.push(out_row);
                            }
                            InsertRes::Duplicate => {}
                            InsertRes::UnexpectedType => {
                                return Err(SqlError::internal("unexpected value kind in set op"));
                            }
                        }
                        Ok(())
                    })();
                    if let Err(e) = res {
                        has_failed.store(true, Relaxed);
                        if matches!(
                            e,
                            SqlError::ColumnNotRead { .. }
                                | SqlError::Store(_)
                                | SqlError::OutOfMemory(_)
                        ) {
                            let _ = fatal_error.set(e);
                            return Err(SqlError::internal("another thread has failed"));
                        }
                        return Err(e);
                    }
                    Ok(())
                },
            )
            .map_err(|e| fatal_error.into_inner().unwrap_or(e));

        // Release right-side set memory before merging/deduplicating output rows.
        drop(right_set);
        drop(right_mem);

        let mut parts = match parts {
            Ok(parts) => parts,
            Err(e) => {
                self.if_retry_may_help(e)?;
                return Ok(None);
            }
        };

        self.with_view(|v| self.count_read(v, l_side.table.id, None))?;

        let cols: Vec<ColumnInfo> = l_side
            .out_names
            .iter()
            .zip(common_types.iter())
            .map(|(name, dt)| ColumnInfo {
                name: name.clone(),
                data_type: dt.clone(),
                own_oid: None,
            })
            .collect();

        if parts.len() <= 1 {
            let rows = parts.pop().map_or_else(Vec::new, |p| p.rows);
            return Ok(Some((cols, rows)));
        }

        let mut iter = parts.into_iter();
        let first = iter.next().unwrap();
        let mut seen = first.seen;
        let mut seen_mem = first.seen_mem;
        let mut out = first.rows;
        let mut out_mem = first.out_mem;
        for part in iter {
            drop(part.seen);
            drop(part.seen_mem);
            for row in part.rows {
                self.interrupt.tick()?;
                if seen.insert_row(&row, &mut seen_mem, tracking)? == InsertRes::Added {
                    out_mem.try_grow_row(&row)?;
                    out.push(row);
                }
            }
            drop(part.out_mem);
        }
        Ok(Some((cols, out)))
    }

    fn filter_rows_with_set(
        &self,
        is_except: bool,
        lrows: Vec<Vec<Value>>,
        right_set: &mut SetOpSet,
        right_mem: &mut SetMem,
    ) -> SqlResult<Vec<Vec<Value>>> {
        let tracking = memory::is_tracking_active();
        let mut out = Vec::with_capacity(if is_except { lrows.len() } else { 0 });
        let mut scratch = Vec::new();
        for r in lrows {
            self.interrupt.tick()?;
            if is_except {
                if right_set.insert_row(&r, right_mem, tracking)? == InsertRes::Added {
                    out.push(r);
                }
            } else if right_set.remove_row(&r, &mut scratch) {
                out.push(r);
            }
        }
        Ok(out)
    }

    fn exec_in_memory_set_op(
        &self,
        is_except: bool,
        cols: &[ColumnInfo],
        lrows: Vec<Vec<Value>>,
        rrows: &[Vec<Value>],
    ) -> SqlResult<Vec<Vec<Value>>> {
        let col_types: Vec<DataType> = cols.iter().map(|c| c.data_type.clone()).collect();
        let tracking = memory::is_tracking_active();
        let mut set = SetOpSet::new(&col_types, rrows.len(), tracking);
        if !rrows.iter().all(|r| set.accepts_row(r)) || !lrows.iter().all(|r| set.accepts_row(r)) {
            return self.exec_in_memory_generic(is_except, lrows, rrows);
        }
        let mut mem = SetMem::new();
        for r in rrows {
            self.interrupt.tick()?;
            set.insert_row(r, &mut mem, tracking)?;
        }
        self.filter_rows_with_set(is_except, lrows, &mut set, &mut mem)
    }

    fn exec_in_memory_generic(
        &self,
        is_except: bool,
        lrows: Vec<Vec<Value>>,
        rrows: &[Vec<Value>],
    ) -> SqlResult<Vec<Vec<Value>>> {
        let tracking = memory::is_tracking_active();
        let mut mem = SetMem::new();
        let mut set: FastSet<Vec<HashableValue>> = new_fast_set(if tracking {
            rrows.len().min(256)
        } else {
            rrows.len()
        });
        for r in rrows {
            self.interrupt.tick()?;
            let k: Vec<HashableValue> = r.iter().map(HashableValue::from_value).collect();
            let heap = if tracking {
                estimate_group_key_bytes(&k).saturating_sub(size_of::<Vec<HashableValue>>())
            } else {
                0
            };
            if set.insert(k) && tracking {
                mem.sync_cap(set.capacity(), set_bytes(&set))?;
                mem.grow(heap)?;
            }
        }
        let mut kept = Vec::with_capacity(if is_except { lrows.len() } else { 0 });
        for r in lrows {
            self.interrupt.tick()?;
            let k: Vec<HashableValue> = r.iter().map(HashableValue::from_value).collect();
            if is_except {
                let heap = if tracking {
                    estimate_group_key_bytes(&k).saturating_sub(size_of::<Vec<HashableValue>>())
                } else {
                    0
                };
                if set.insert(k) {
                    if tracking {
                        mem.sync_cap(set.capacity(), set_bytes(&set))?;
                        mem.grow(heap)?;
                    }
                    kept.push(r);
                }
            } else if set.remove(&k) {
                kept.push(r);
            }
        }
        Ok(kept)
    }

    #[cfg(test)]
    fn exec_set_op_baseline(
        &self,
        is_except: bool,
        left: &SetExpr,
        right: &SetExpr,
        params: &[Value],
        ctes: &CteMap,
    ) -> SqlResult<SetOpRows> {
        let what = if is_except { "EXCEPT" } else { "INTERSECT" };
        let (cols, mut rows, right) = self.exec_operands(what, left, right, params, ctes)?;
        let mut counts: HashMap<GroupKey, usize> = HashMap::new();
        for r in &right {
            self.interrupt.tick()?;
            *counts.entry(row_key(r)).or_insert(0) += 1;
        }
        if is_except {
            let mut kept = Vec::with_capacity(rows.len());
            for r in rows {
                self.interrupt.tick()?;
                match counts.entry(row_key(&r)) {
                    Entry::Occupied(n) if *n.get() > 0 => {}
                    Entry::Occupied(_) => kept.push(r),
                    Entry::Vacant(n) => {
                        n.insert(1);
                        kept.push(r);
                    }
                }
            }
            Ok((cols, kept))
        } else {
            rows.retain(|r| match counts.get_mut(&row_key(r)) {
                Some(n) if *n > 0 => {
                    *n = 0;
                    true
                }
                _ => false,
            });
            Ok((cols, rows))
        }
    }
}
