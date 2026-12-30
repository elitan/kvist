//! Hash anti-join for `LEFT JOIN r ON ... WHERE r.col IS NULL` when `r.col` cannot be NULL in a
//! real match (primary key, `NOT NULL` column, or a join key column).
//!
//! Two tiers:
//! 1. [`Session::try_streaming_anti_join`]: streams a plain right table on all cores directly into
//!    a compact typed `foldhash` key set without materializing the right table's rows, then drops
//!    matched left rows immediately.
//! 2. [`Session::try_hash_anti_join`]: handles already-materialized right sides (derived tables,
//!    CTEs, views, index-probed small lookups, or residual cross-table `ON` predicates) inside
//!    `apply_join_with_extra`, dropping matched left rows immediately instead of emitting them.

use std::sync::atomic::{AtomicBool, Ordering::Relaxed};

use super::computed_keys::WhereOfJoin;
use super::hashed_rows::{FastMap, FastSet, PER_ALLOCATION, new_fast_map, new_fast_set, set_bytes};
use super::joins::JoinKey;
use super::levels::for_each_column;
use super::parallel_filter::is_row_condition;
use super::stream::{all_hold, mark_columns};
use super::*;
use crate::key_lookup::starts_lookup_key;
use crate::memory::{MemoryReservation, estimate_group_key_bytes, estimate_hashable_bytes};
use crate::numeric::PgNumeric;
use crate::vectorized::{FLOAT, INT, NUMERIC, TEXT, UUID, kinds};

#[cfg(test)]
thread_local! {
    /// Disable anti-join fast paths so tests can compare against the full `LEFT JOIN` path.
    pub(crate) static DISABLE_ANTI_JOIN: Cell<bool> = const { Cell::new(false) };
    /// Counts `(streaming_hits, hash_hits)` for verifying fast-path selection in tests.
    pub(crate) static ANTI_JOIN_HITS: Cell<(usize, usize)> = const { Cell::new((0, 0)) };
}

#[inline]
fn norm_f64_bits(f: f64) -> u64 {
    let norm = match f {
        0.0 => 0.0,
        f if f.is_nan() => f64::NAN,
        f => f,
    };
    norm.to_bits()
}

/// Find an unused top-level `WHERE` conjunct `r.col IS NULL` whose tested column belongs
/// unambiguously to `right_names` and cannot evaluate `IS NULL` to true in any real match.
///
/// Composite values (and domains over composites) are excluded because SQL defines
/// `ROW(NULL, NULL) IS NULL` as true even when the column itself is `NOT NULL`, a PK, or a join key.
fn find_anti_join_conjunct(
    conjuncts: &[&Expr],
    used: &[bool],
    left_names: &[(Option<String>, String)],
    right_names: &[(Option<String>, String)],
    right_types: &[DataType],
    key_right_cols: &[usize],
    right_non_null_cols: &[bool],
) -> Option<usize> {
    for (ci, c) in conjuncts.iter().enumerate() {
        if used[ci] {
            continue;
        }
        let Expr::IsNull {
            expr,
            negated: false,
        } = c
        else {
            continue;
        };
        let Some(r_col) = resolve_right_column(expr, left_names, right_names) else {
            continue;
        };
        if matches!(right_types.get(r_col), Some(DataType::Composite(_))) {
            continue;
        }
        let non_null_in_match =
            key_right_cols.contains(&r_col) || right_non_null_cols.get(r_col) == Some(&true);
        if non_null_in_match {
            return Some(ci);
        }
    }
    None
}

/// Resolve `expr` to a column index in `right_names` only if it unambiguously refers to the right
/// side (never shadowed or ambiguous with `left_names`).
fn resolve_right_column(
    expr: &Expr,
    left_names: &[(Option<String>, String)],
    right_names: &[(Option<String>, String)],
) -> Option<usize> {
    match expr {
        Expr::Identifier(name) => {
            if left_names.iter().any(|(_, c)| c.eq_ignore_ascii_case(name)) {
                return None;
            }
            let mut matches = right_names
                .iter()
                .enumerate()
                .filter(|(_, (_, c))| c.eq_ignore_ascii_case(name));
            let (idx, _) = matches.next()?;
            matches.next().is_none().then_some(idx)
        }
        Expr::CompoundIdent(parts) if parts.len() == 2 => {
            let (qual, name) = (&parts[0], &parts[1]);
            let is_match = |(q, c): &(Option<String>, String)| {
                q.as_deref().is_some_and(|q| q.eq_ignore_ascii_case(qual))
                    && c.eq_ignore_ascii_case(name)
            };
            if left_names.iter().any(is_match) {
                return None;
            }
            let mut matches = right_names
                .iter()
                .enumerate()
                .filter(|(_, col)| is_match(col));
            let (idx, _) = matches.next()?;
            matches.next().is_none().then_some(idx)
        }
        _ => None,
    }
}

/// True if no later join can revive dropped rows or read any column of `right_names` in `ON`.
fn later_joins_ignore_right(later: &[Join], right_names: &[(Option<String>, String)]) -> bool {
    for j in later {
        if matches!(j.join_type, JoinType::Right | JoinType::Full)
            || is_lateral(&j.right)
            || j.has_using()
        {
            return false;
        }
        if let Some(on) = &j.on {
            let mut refs_right = false;
            for_each_column(on, &mut |table, name| {
                let matches = right_names.iter().any(|(q, c)| {
                    c.eq_ignore_ascii_case(name)
                        && table
                            .is_none_or(|t| q.as_deref().is_some_and(|q| q.eq_ignore_ascii_case(t)))
                });
                if matches {
                    refs_right = true;
                }
            });
            if refs_right {
                return false;
            }
        }
    }
    true
}

/// Compact typed set for streaming right-side anti-join keys.
enum AntiKeyKind {
    Ints,
    Floats,
    Texts,
    Uuids,
    Any(JoinKeys),
    Multi(Vec<JoinKeys>),
}

enum AntiSet {
    Int32s(FastSet<i32>),
    Int64s(FastSet<i64>),
    Floats(FastSet<u64>),
    Texts(FastSet<String>),
    Uuids(FastSet<[u8; 16]>),
    Any(JoinKeys, FastSet<HashableValue>),
    Multi(Vec<JoinKeys>, FastSet<Vec<HashableValue>>),
}

struct AntiPart {
    row: Vec<Value>,
    set: AntiSet,
    mem: MemoryReservation,
    last_cap: usize,
    reserved_table: usize,
}

fn sync_cap(
    mem: &mut MemoryReservation,
    last_cap: &mut usize,
    reserved_table: &mut usize,
    cap: usize,
    bytes: usize,
) -> SqlResult<()> {
    if cap != *last_cap {
        *last_cap = cap;
        if bytes > *reserved_table {
            mem.try_grow(bytes - *reserved_table)?;
            *reserved_table = bytes;
        }
    }
    Ok(())
}

impl AntiPart {
    fn new(table_id: u32, width: usize, kind: &AntiKeyKind) -> Self {
        let set = match kind {
            AntiKeyKind::Ints => AntiSet::Int32s(new_fast_set(0)),
            AntiKeyKind::Floats => AntiSet::Floats(new_fast_set(0)),
            AntiKeyKind::Texts => AntiSet::Texts(new_fast_set(0)),
            AntiKeyKind::Uuids => AntiSet::Uuids(new_fast_set(0)),
            AntiKeyKind::Any(k) => AntiSet::Any(*k, new_fast_set(0)),
            AntiKeyKind::Multi(ks) => AntiSet::Multi(ks.clone(), new_fast_set(0)),
        };
        Self {
            row: row_not_loaded(table_id, width),
            set,
            mem: MemoryReservation::new(),
            last_cap: 0,
            reserved_table: 0,
        }
    }

    fn insert_single(&mut self, v: &Value, tracking: bool) -> SqlResult<bool> {
        if v.is_null() {
            return Ok(true);
        }
        let (mem, last_cap, reserved) =
            (&mut self.mem, &mut self.last_cap, &mut self.reserved_table);
        match &mut self.set {
            AntiSet::Int32s(set) => match v {
                Value::Int64(n) => {
                    if let Ok(n32) = i32::try_from(*n) {
                        set.insert(n32);
                        if tracking {
                            sync_cap(mem, last_cap, reserved, set.capacity(), set_bytes(set))?;
                        }
                        Ok(true)
                    } else {
                        let mut wide: FastSet<i64> = new_fast_set(set.len() + 1);
                        for &k in set.iter() {
                            wide.insert(i64::from(k));
                        }
                        wide.insert(*n);
                        *last_cap = 0;
                        if tracking {
                            sync_cap(mem, last_cap, reserved, wide.capacity(), set_bytes(&wide))?;
                        }
                        self.set = AntiSet::Int64s(wide);
                        Ok(true)
                    }
                }
                _ => Ok(false),
            },
            AntiSet::Int64s(set) => match v {
                Value::Int64(n) => {
                    set.insert(*n);
                    if tracking {
                        sync_cap(mem, last_cap, reserved, set.capacity(), set_bytes(set))?;
                    }
                    Ok(true)
                }
                _ => Ok(false),
            },
            AntiSet::Floats(set) => {
                let bits = match v {
                    Value::Float64(f) => norm_f64_bits(*f),
                    Value::Int64(i) => norm_f64_bits(*i as f64),
                    Value::Numeric(n) => norm_f64_bits(n.to_f64()),
                    _ => return Ok(false),
                };
                set.insert(bits);
                if tracking {
                    sync_cap(mem, last_cap, reserved, set.capacity(), set_bytes(set))?;
                }
                Ok(true)
            }
            AntiSet::Texts(set) => match v {
                Value::Text(s) if !set.contains(s.as_str()) => {
                    let owned = s.clone();
                    let heap = if tracking {
                        owned.capacity() + PER_ALLOCATION
                    } else {
                        0
                    };
                    set.insert(owned);
                    if tracking {
                        sync_cap(mem, last_cap, reserved, set.capacity(), set_bytes(set))?;
                        mem.try_grow(heap)?;
                    }
                    Ok(true)
                }
                Value::Text(_) => Ok(true),
                _ => Ok(false),
            },
            AntiSet::Uuids(set) => match v {
                Value::Uuid(u) => {
                    set.insert(*u.as_bytes());
                    if tracking {
                        sync_cap(mem, last_cap, reserved, set.capacity(), set_bytes(set))?;
                    }
                    Ok(true)
                }
                _ => Ok(false),
            },
            AntiSet::Any(keys, set) => {
                if matches!(v, Value::Float64(_)) && keys.are_enough() != Some(true) {
                    return Ok(false);
                }
                let k = keys.key(v);
                let heap = if tracking {
                    estimate_hashable_bytes(&k).saturating_sub(size_of::<HashableValue>())
                } else {
                    0
                };
                if set.insert(k) && tracking {
                    sync_cap(mem, last_cap, reserved, set.capacity(), set_bytes(set))?;
                    mem.try_grow(heap)?;
                }
                Ok(true)
            }
            AntiSet::Multi(..) => Ok(false),
        }
    }

    fn insert_multi(&mut self, r_cols: &[usize], tracking: bool) -> SqlResult<bool> {
        let AntiSet::Multi(keys, set) = &mut self.set else {
            return Ok(false);
        };
        let mut k = Vec::with_capacity(r_cols.len());
        for (&r_col, jk) in r_cols.iter().zip(keys.iter()) {
            let v = self.row[r_col].loaded()?;
            if v.is_null() {
                return Ok(true);
            }
            if matches!(v, Value::Float64(_)) && jk.are_enough() != Some(true) {
                return Ok(false);
            }
            k.push(jk.key(v));
        }
        let heap = if tracking {
            estimate_group_key_bytes(&k).saturating_sub(size_of::<Vec<HashableValue>>())
        } else {
            0
        };
        if set.insert(k) && tracking {
            sync_cap(
                &mut self.mem,
                &mut self.last_cap,
                &mut self.reserved_table,
                set.capacity(),
                set_bytes(set),
            )?;
            self.mem.try_grow(heap)?;
        }
        Ok(true)
    }

    fn merge_from(&mut self, other: Self, tracking: bool, interrupt: &Interrupt) -> SqlResult<()> {
        let (mem, last_cap, reserved) =
            (&mut self.mem, &mut self.last_cap, &mut self.reserved_table);
        match (&mut self.set, other.set) {
            (AntiSet::Int32s(dst), AntiSet::Int32s(src)) => {
                for k in src {
                    interrupt.tick()?;
                    dst.insert(k);
                    if tracking {
                        sync_cap(mem, last_cap, reserved, dst.capacity(), set_bytes(dst))?;
                    }
                }
            }
            (AntiSet::Int32s(dst), AntiSet::Int64s(mut src)) => {
                *last_cap = 0;
                if tracking {
                    sync_cap(mem, last_cap, reserved, src.capacity(), set_bytes(&src))?;
                }
                for &k in dst.iter() {
                    interrupt.tick()?;
                    src.insert(i64::from(k));
                    if tracking {
                        sync_cap(mem, last_cap, reserved, src.capacity(), set_bytes(&src))?;
                    }
                }
                self.set = AntiSet::Int64s(src);
            }
            (AntiSet::Int64s(dst), AntiSet::Int32s(src)) => {
                for k in src {
                    interrupt.tick()?;
                    dst.insert(i64::from(k));
                    if tracking {
                        sync_cap(mem, last_cap, reserved, dst.capacity(), set_bytes(dst))?;
                    }
                }
            }
            (AntiSet::Int64s(dst), AntiSet::Int64s(src)) => {
                for k in src {
                    interrupt.tick()?;
                    dst.insert(k);
                    if tracking {
                        sync_cap(mem, last_cap, reserved, dst.capacity(), set_bytes(dst))?;
                    }
                }
            }
            (AntiSet::Floats(dst), AntiSet::Floats(src)) => {
                for k in src {
                    interrupt.tick()?;
                    dst.insert(k);
                    if tracking {
                        sync_cap(mem, last_cap, reserved, dst.capacity(), set_bytes(dst))?;
                    }
                }
            }
            (AntiSet::Texts(dst), AntiSet::Texts(src)) => {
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
                            sync_cap(mem, last_cap, reserved, dst.capacity(), set_bytes(dst))?;
                            mem.try_grow(heap)?;
                        }
                    }
                }
            }
            (AntiSet::Uuids(dst), AntiSet::Uuids(src)) => {
                for k in src {
                    interrupt.tick()?;
                    dst.insert(k);
                    if tracking {
                        sync_cap(mem, last_cap, reserved, dst.capacity(), set_bytes(dst))?;
                    }
                }
            }
            (AntiSet::Any(_, dst), AntiSet::Any(_, src)) => {
                for k in src {
                    interrupt.tick()?;
                    let heap = if tracking {
                        estimate_hashable_bytes(&k).saturating_sub(size_of::<HashableValue>())
                    } else {
                        0
                    };
                    if dst.insert(k) && tracking {
                        sync_cap(mem, last_cap, reserved, dst.capacity(), set_bytes(dst))?;
                        mem.try_grow(heap)?;
                    }
                }
            }
            (AntiSet::Multi(_, dst), AntiSet::Multi(_, src)) => {
                for k in src {
                    interrupt.tick()?;
                    let heap = if tracking {
                        estimate_group_key_bytes(&k).saturating_sub(size_of::<Vec<HashableValue>>())
                    } else {
                        0
                    };
                    if dst.insert(k) && tracking {
                        sync_cap(mem, last_cap, reserved, dst.capacity(), set_bytes(dst))?;
                        mem.try_grow(heap)?;
                    }
                }
            }
            _ => unreachable!("mismatched AntiSet variants"),
        }
        Ok(())
    }
}

impl AntiSet {
    #[inline]
    fn contains_single(&self, v: &Value) -> bool {
        match self {
            Self::Int32s(set) => match v {
                Value::Int64(n) => i32::try_from(*n).is_ok_and(|k| set.contains(&k)),
                Value::Numeric(num) => num
                    .to_i64()
                    .ok()
                    .filter(|&i| PgNumeric::from_i64(i) == *num)
                    .and_then(|i| i32::try_from(i).ok())
                    .is_some_and(|k| set.contains(&k)),
                _ => false,
            },
            Self::Int64s(set) => match v {
                Value::Int64(n) => set.contains(n),
                Value::Numeric(num) => num
                    .to_i64()
                    .ok()
                    .filter(|&i| PgNumeric::from_i64(i) == *num)
                    .is_some_and(|i| set.contains(&i)),
                _ => false,
            },
            Self::Floats(set) => match v {
                Value::Float64(f) => set.contains(&norm_f64_bits(*f)),
                Value::Int64(i) => set.contains(&norm_f64_bits(*i as f64)),
                Value::Numeric(n) => set.contains(&norm_f64_bits(n.to_f64())),
                _ => false,
            },
            Self::Texts(set) => match v {
                Value::Text(s) => set.contains(s.as_str()),
                _ => false,
            },
            Self::Uuids(set) => match v {
                Value::Uuid(u) => set.contains(u.as_bytes()),
                _ => false,
            },
            Self::Any(keys, set) => set.contains(&keys.key(v)),
            Self::Multi(..) => false,
        }
    }

    fn contains_multi(
        &self,
        lrow: &[Value],
        l_cols: &[usize],
        scratch: &mut Vec<HashableValue>,
    ) -> bool {
        let Self::Multi(keys, set) = self else {
            return false;
        };
        scratch.clear();
        for (&l_col, jk) in l_cols.iter().zip(keys.iter()) {
            let v = &lrow[l_col];
            if v.is_null() {
                return false;
            }
            scratch.push(jk.key(v));
        }
        set.contains(scratch)
    }
}

fn kind_of_type(dt: &DataType) -> Option<u32> {
    Some(match dt {
        DataType::Int2 | DataType::Int4 | DataType::Int8 | DataType::Oid => INT,
        DataType::Numeric => NUMERIC,
        DataType::Float4 | DataType::Float8 => FLOAT,
        DataType::Text => TEXT,
        DataType::Uuid => UUID,
        DataType::Bool => kinds(&Value::Bool(false)),
        DataType::Bytea => kinds(&Value::Bytea(Vec::new())),
        DataType::Date => kinds(&Value::Date(0)),
        DataType::Timestamp => kinds(&Value::LocalTimestamp(0)),
        DataType::Timestamptz => kinds(&Value::Timestamp(0)),
        DataType::Time => kinds(&Value::Time(0)),
        DataType::Timetz => kinds(&Value::Timetz(crate::clock::PgTimeTz::of_today(0))),
        DataType::Interval => kinds(&Value::Interval(crate::interval::PgInterval::default())),
        _ => return None,
    })
}

fn expr_uses_only_side(
    expr: &Expr,
    own: &[(Option<String>, String)],
    other: &[(Option<String>, String)],
) -> bool {
    let mut only_own = true;
    for_each_column(expr, &mut |table, name| {
        let in_side = |side: &[(Option<String>, String)]| {
            side.iter().any(|(q, c)| {
                c.eq_ignore_ascii_case(name)
                    && table.is_none_or(|t| q.as_deref().is_some_and(|q| q.eq_ignore_ascii_case(t)))
            })
        };
        if !in_side(own) || in_side(other) {
            only_own = false;
        }
    });
    only_own
}

impl Session {
    /// Stream a plain right table of `LEFT JOIN r ON ... WHERE r.col IS NULL` directly into a
    /// compact typed key set on all cores without materializing `r`'s rows, then drop matched left
    /// rows immediately.
    #[inline(never)]
    #[allow(clippy::too_many_arguments, clippy::type_complexity)]
    pub(super) fn try_streaming_anti_join(
        &self,
        (lnames, ltypes, lrows): (&[(Option<String>, String)], &[DataType], &[Vec<Value>]),
        join: &Join,
        later_joins: &[Join],
        conjuncts: &[&Expr],
        used_conjuncts: &mut [bool],
        join_limit: JoinLimit,
        params: &[Value],
        ctes: &CteMap,
    ) -> SqlResult<Option<Relation>> {
        #[cfg(test)]
        if DISABLE_ANTI_JOIN.get() {
            return Ok(None);
        }
        let is_serializable =
            (self.tx.as_ref()).is_some_and(|tx| tx.isolation == IsolationLevel::Serializable);
        if self.needs_ctid.get()
            || self.is_tracking_reads()
            || is_serializable
            || !self.outer().is_empty()
        {
            return Ok(None);
        }
        let TableFactor::Table {
            schema,
            name,
            as_of: None,
            alias,
        } = &join.right
        else {
            return Ok(None);
        };
        let Some(on_expr) = &join.on else {
            return Ok(None);
        };
        let schema_name = schema.as_deref();
        if is_system_name(schema_name, name)
            || (schema_name.is_none() && ctes.contains_key(&name.to_ascii_lowercase()))
            || self.is_view(schema_name, name)?
        {
            return Ok(None);
        }
        let Some(r_table) = self.resolve_table_cached(schema_name, name)? else {
            return Ok(None);
        };
        if r_table.is_unpopulated_matview() {
            return Ok(None);
        }
        // Keep tiny right tables on the standard path before paying for ON resolution/planning.
        let r_rows_est = if lrows.is_empty() {
            parallel_filter::MIN_ROWS
        } else {
            self.rough_rows(&r_table)?
        };
        if r_rows_est < parallel_filter::MIN_ROWS {
            return Ok(None);
        }
        let r_qual = alias.as_deref().unwrap_or(&r_table.name);
        let rls_pred = self.rls_using_predicate(&r_table, r_qual, rls::RlsCommand::Select)?;
        if let Some(p) = &rls_pred
            && (rls::rls_needs_eval_row(p) || rls::force_old_rls_eval())
        {
            return Ok(None);
        }

        let rnames = column_bindings(&r_table, r_qual);
        let rtypes = column_types(&r_table);
        if !later_joins_ignore_right(later_joins, &rnames) {
            return Ok(None);
        }

        let all_names = [lnames, &rnames].concat();
        let all_types = [ltypes, &rtypes].concat();
        check_unambiguous(on_expr, &all_names)?;
        let resolved_on =
            self.resolve_condition(on_expr, "JOIN/ON", &all_names, &all_types, ctes)?;
        let mut on_conjuncts = Vec::new();
        split_and_conjuncts(&resolved_on, &mut on_conjuncts);

        let mut eq_pairs: Vec<(usize, usize)> = Vec::new();
        let mut on_right: Vec<Expr> = Vec::new();
        let mut on_left: Vec<Expr> = Vec::new();
        for c in on_conjuncts {
            if let Expr::Binary {
                left,
                op: BinaryOp::Eq,
                right,
            } = c
                && let Some((l, r)) = resolve_equi_join_cols(lnames, &rnames, left, right)
            {
                if !eq_pairs.contains(&(l, r)) {
                    eq_pairs.push((l, r));
                }
                continue;
            }
            if contains_subquery(c) || contains_volatile(c) {
                return Ok(None);
            }
            if expr_uses_only_side(c, &rnames, lnames) {
                let folded = self.fold_stable_session(c, params);
                if !is_row_condition(&folded, &rnames) {
                    return Ok(None);
                }
                on_right.push(folded.into_owned());
            } else if expr_uses_only_side(c, lnames, &rnames) {
                on_left.push(self.fold_stable_session(c, params).into_owned());
            } else {
                // Cross-table residual ON (e.g. `o.amount > u.credit`) -> let Tier B handle it.
                return Ok(None);
            }
        }
        if eq_pairs.is_empty() {
            return Ok(None);
        }

        let key_right_cols: Vec<usize> = eq_pairs.iter().map(|&(_, r)| r).collect();
        let right_non_null: Vec<bool> = r_table
            .columns
            .iter()
            .enumerate()
            .map(|(i, col)| {
                !col.is_domain
                    && !matches!(col.data_type, DataType::Composite(_))
                    && (!col.nullable || r_table.primary_key.contains(&i))
            })
            .collect();
        let Some(anti_idx) = find_anti_join_conjunct(
            conjuncts,
            used_conjuncts,
            lnames,
            &rnames,
            &rtypes,
            &key_right_cols,
            &right_non_null,
        ) else {
            return Ok(None);
        };

        // Empty left side -> result is empty without scanning the right table.
        if lrows.is_empty() {
            used_conjuncts[anti_idx] = true;
            #[cfg(test)]
            ANTI_JOIN_HITS.set((ANTI_JOIN_HITS.get().0 + 1, ANTI_JOIN_HITS.get().1));
            return Ok(Some((all_names, all_types, Vec::new())));
        }

        // Keep tiny indexed-lookup left sets on the standard index-probe path.
        if lrows.len() as u64 <= (r_rows_est / 32).max(FEW_LOOKUPS)
            && key_right_cols
                .iter()
                .any(|&r| starts_lookup_key(&r_table, r))
        {
            return Ok(None);
        }

        // Build right-side filter checks with RLS policy strictly on the left.
        let mut r_filters: Vec<stream::Check> = Vec::new();
        if let Some(pred) = &rls_pred {
            let empty_ctes = CteMap::new();
            let rls_res = self.resolve_condition(pred, "POLICY", &rnames, &rtypes, &empty_ctes)?;
            let rls_folded = self.fold_stable_session(&rls_res, params);
            let mut rls_parts = Vec::new();
            split_and_conjuncts(&rls_folded, &mut rls_parts);
            for p in rls_parts {
                if !is_row_condition(p, &rnames) {
                    return Ok(None);
                }
                r_filters.push((compile_expr(p, &rnames, params), p.clone()));
            }
        }
        for c in &on_right {
            r_filters.push((compile_expr(c, &rnames, params), c.clone()));
        }

        // Determine key compatibility and compact set representation.
        let mut l_kinds = vec![0u32; eq_pairs.len()];
        for row in lrows {
            self.interrupt.tick()?;
            for (k_i, &(l_col, _)) in eq_pairs.iter().enumerate() {
                l_kinds[k_i] |= kinds(row[l_col].loaded()?);
            }
        }
        let anti_kind = if let [(l_col, r_col)] = eq_pairs[..] {
            let l_k = l_kinds[0];
            let r_dt = &r_table.columns[r_col].data_type;
            let Some(r_k) = kind_of_type(r_dt) else {
                return Ok(None);
            };
            let jk = JoinKeys::for_kinds(l_k, r_k);
            let Some(as_float) = jk.are_enough() else {
                return Ok(None);
            };
            // Ensure `l_col` is compatible with the chosen variant.
            let _ = l_col;
            if as_float {
                AntiKeyKind::Floats
            } else if r_k == INT && (l_k & !(INT | NUMERIC)) == 0 {
                AntiKeyKind::Ints
            } else if r_k == TEXT && (l_k & !TEXT) == 0 {
                AntiKeyKind::Texts
            } else if r_k == UUID && (l_k & !UUID) == 0 {
                AntiKeyKind::Uuids
            } else {
                AntiKeyKind::Any(jk)
            }
        } else {
            let mut jks = Vec::with_capacity(eq_pairs.len());
            for (k_i, &(_, r_col)) in eq_pairs.iter().enumerate() {
                let Some(r_k) = kind_of_type(&r_table.columns[r_col].data_type) else {
                    return Ok(None);
                };
                let jk = JoinKeys::for_kinds(l_kinds[k_i], r_k);
                if jk.are_enough().is_none() {
                    return Ok(None);
                }
                jks.push(jk);
            }
            AntiKeyKind::Multi(jks)
        };

        // Projection pushdown on the right table: decode ONLY join keys + right filter columns.
        let mut mask = vec![false; r_table.columns.len()];
        for &r_col in &key_right_cols {
            mask[r_col] = true;
        }
        for (_, expr) in &r_filters {
            mark_columns(expr, &rnames, &mut mask);
        }
        let max_col = mask.iter().rposition(|&b| b).map_or(0, |i| i + 1);
        let columns = Columns::new(r_table.id, mask.clone());
        let decoder = RowDecoder::new(&r_table);
        let start = row_prefix(r_table.id);
        let end = next_prefix(&start);
        let r_env = RowEnv {
            col_names: &rnames,
            types: &rtypes,
            ..RowEnv::empty(params, &self.branch)
        };
        let tracking = memory::is_tracking_active();
        let has_failed = AtomicBool::new(false);
        let fatal_error: OnceLock<SqlError> = OnceLock::new();
        let row_cost = if r_filters.is_empty() {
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
                || AntiPart::new(r_table.id, r_table.columns.len(), &anti_kind),
                |part, _, raw| {
                    if has_failed.load(Relaxed) {
                        return Err(SqlError::internal("another thread has failed"));
                    }
                    let res: SqlResult<()> = (|| {
                        decoder.decode_into_mask(raw, &mask, max_col, &mut part.row)?;
                        if !r_filters.is_empty() && !all_hold(&r_filters, &part.row, &r_env)? {
                            return Ok(());
                        }
                        let ok = match key_right_cols.as_slice() {
                            [only] => {
                                let v = part.row[*only].loaded()?.clone();
                                part.insert_single(&v, tracking)?
                            }
                            cols => part.insert_multi(cols, tracking)?,
                        };
                        if !ok {
                            return Err(SqlError::internal("unexpected value kind in anti-join"));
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

        self.with_view(|v| self.count_read(v, r_table.id, None))?;

        let mut parts_iter = parts.into_iter();
        let mut merged = match parts_iter.next() {
            Some(first) => first,
            None => AntiPart::new(r_table.id, r_table.columns.len(), &anti_kind),
        };
        for part in parts_iter {
            merged.merge_from(part, tracking, &self.interrupt)?;
        }

        // Probe left rows, dropping matched rows immediately and padding unmatched rows with NULLs.
        let rwidth = rnames.len();
        let lwidth = lnames.len();
        let on_left_checks: Vec<stream::Check> = on_left
            .iter()
            .map(|c| (compile_expr(c, lnames, params), c.clone()))
            .collect();
        let l_env = RowEnv {
            col_names: lnames,
            types: ltypes,
            ..RowEnv::empty(params, &self.branch)
        };
        used_conjuncts[anti_idx] = true;
        let limit = join_limit.before(later_joins, used_conjuncts);
        let l_cols: Vec<usize> = eq_pairs.iter().map(|&(l, _)| l).collect();
        let mut probe_buf = Vec::with_capacity(l_cols.len());
        let mut out_mem = MemoryReservation::new();
        let mut out = Vec::new();

        for lrow in lrows {
            self.interrupt.tick()?;
            if limit.is_some_and(|cap| out.len() >= cap) {
                break;
            }
            let key_in_set = if let [only] = l_cols.as_slice() {
                let v = &lrow[*only];
                !v.is_null() && merged.set.contains_single(v)
            } else {
                merged.set.contains_multi(lrow, &l_cols, &mut probe_buf)
            };
            let matched = if !key_in_set {
                false
            } else if on_left_checks.is_empty() {
                true
            } else {
                all_hold(&on_left_checks, lrow, &l_env)?
            };
            if !matched {
                let mut combined = Vec::with_capacity(lwidth + rwidth);
                combined.extend_from_slice(&lrow[..lwidth]);
                combined.resize(lwidth + rwidth, Value::Null);
                out_mem.try_grow_row(&combined)?;
                out.push(combined);
            }
        }

        #[cfg(test)]
        ANTI_JOIN_HITS.set((ANTI_JOIN_HITS.get().0 + 1, ANTI_JOIN_HITS.get().1));
        Ok(Some((all_names, all_types, out)))
    }

    /// Hash anti-join inside `apply_join_with_extra` for already-materialized right sides (derived
    /// tables, CTEs, views, small/indexed right sides, or cross-table residual `ON` predicates).
    /// Drops matched left rows immediately instead of materializing all joined pairs.
    #[inline(never)]
    #[allow(clippy::too_many_arguments, clippy::type_complexity)]
    pub(super) fn try_hash_anti_join(
        &self,
        (lnames, rnames): (&[(Option<String>, String)], &[(Option<String>, String)]),
        (all_names, all_types): (&[(Option<String>, String)], &[DataType]),
        (lrows, rrows): (&[Vec<Value>], &[Vec<Value>]),
        keys: &[JoinKey],
        residual_on: &[&Expr],
        join: &Join,
        where_: &mut WhereOfJoin<'_>,
        params: &[Value],
        ctes: &CteMap,
    ) -> SqlResult<Option<Vec<Vec<Value>>>> {
        #[cfg(test)]
        if DISABLE_ANTI_JOIN.get() {
            return Ok(None);
        }
        let (join_limit, later) = where_.limit;
        if !later_joins_ignore_right(later, rnames) {
            return Ok(None);
        }

        let key_right_cols: Vec<usize> = keys.iter().map(|&(_, r, _)| r).collect();
        let rtypes = &all_types[lnames.len()..];
        let right_non_null = self.non_null_columns_of_factor(&join.right, ctes)?;
        let Some(anti_idx) = find_anti_join_conjunct(
            where_.conditions,
            where_.used,
            lnames,
            rnames,
            rtypes,
            &key_right_cols,
            &right_non_null,
        ) else {
            return Ok(None);
        };
        // A runtime row can still hold `Value::Row` if the static column type was unknown/record;
        // verify the tested column never carries a composite value.
        if let Expr::IsNull { expr, .. } = where_.conditions[anti_idx]
            && let Some(r_col) = resolve_right_column(expr, lnames, rnames)
            && rrows
                .iter()
                .any(|row| matches!(row.get(r_col), Some(Value::Row(_))))
        {
            return Ok(None);
        }
        where_.used[anti_idx] = true;
        let limit = join_limit.before(later, where_.used);

        let lwidth = lnames.len();
        let rwidth = rnames.len();
        let tracking = memory::is_tracking_active();
        let mut out_mem = MemoryReservation::new();
        let mut out = Vec::new();

        if rrows.is_empty() {
            for lrow in lrows {
                self.interrupt.tick()?;
                if limit.is_some_and(|cap| out.len() >= cap) {
                    break;
                }
                let mut combined = Vec::with_capacity(lwidth + rwidth);
                combined.extend_from_slice(&lrow[..lwidth]);
                combined.resize(lwidth + rwidth, Value::Null);
                out_mem.try_grow_row(&combined)?;
                out.push(combined);
            }
            #[cfg(test)]
            ANTI_JOIN_HITS.set((ANTI_JOIN_HITS.get().0, ANTI_JOIN_HITS.get().1 + 1));
            return Ok(Some(out));
        }

        let all_exact = keys.iter().all(|(_, _, jk)| jk.are_enough().is_some());
        if residual_on.is_empty() && all_exact {
            // Fast set-only anti-join: deduplicate right keys into a foldhash set.
            let mut ht_mem = MemoryReservation::new();
            if let [(l_col, r_col, jk)] = keys {
                let mut set: FastSet<HashableValue> = new_fast_set(if tracking {
                    rrows.len().min(256)
                } else {
                    rrows.len()
                });
                let (mut last_cap, mut reserved) = (0usize, 0usize);
                for rrow in rrows {
                    self.interrupt.tick()?;
                    let v = &rrow[*r_col];
                    if v.is_null() {
                        continue;
                    }
                    let k = jk.key(v);
                    let heap = if tracking {
                        estimate_hashable_bytes(&k).saturating_sub(size_of::<HashableValue>())
                    } else {
                        0
                    };
                    if set.insert(k) && tracking {
                        let cap = set.capacity();
                        if cap != last_cap {
                            last_cap = cap;
                            let bytes = set_bytes(&set);
                            if bytes > reserved {
                                ht_mem.try_grow(bytes - reserved)?;
                                reserved = bytes;
                            }
                        }
                        ht_mem.try_grow(heap)?;
                    }
                }
                for lrow in lrows {
                    self.interrupt.tick()?;
                    if limit.is_some_and(|cap| out.len() >= cap) {
                        break;
                    }
                    let v = &lrow[*l_col];
                    let matched = !v.is_null() && set.contains(&jk.key(v));
                    if !matched {
                        let mut combined = Vec::with_capacity(lwidth + rwidth);
                        combined.extend_from_slice(&lrow[..lwidth]);
                        combined.resize(lwidth + rwidth, Value::Null);
                        out_mem.try_grow_row(&combined)?;
                        out.push(combined);
                    }
                }
            } else {
                let mut set: FastSet<Vec<HashableValue>> = new_fast_set(if tracking {
                    rrows.len().min(256)
                } else {
                    rrows.len()
                });
                let (mut last_cap, mut reserved) = (0usize, 0usize);
                for rrow in rrows {
                    self.interrupt.tick()?;
                    let mut k = Vec::with_capacity(keys.len());
                    let mut any_null = false;
                    for &(_, r_col, jk) in keys {
                        let v = &rrow[r_col];
                        if v.is_null() {
                            any_null = true;
                            break;
                        }
                        k.push(jk.key(v));
                    }
                    if any_null {
                        continue;
                    }
                    let heap = if tracking {
                        estimate_group_key_bytes(&k).saturating_sub(size_of::<Vec<HashableValue>>())
                    } else {
                        0
                    };
                    if set.insert(k) && tracking {
                        let cap = set.capacity();
                        if cap != last_cap {
                            last_cap = cap;
                            let bytes = set_bytes(&set);
                            if bytes > reserved {
                                ht_mem.try_grow(bytes - reserved)?;
                                reserved = bytes;
                            }
                        }
                        ht_mem.try_grow(heap)?;
                    }
                }
                let mut probe = Vec::with_capacity(keys.len());
                for lrow in lrows {
                    self.interrupt.tick()?;
                    if limit.is_some_and(|cap| out.len() >= cap) {
                        break;
                    }
                    probe.clear();
                    let mut any_null = false;
                    for &(l_col, _, jk) in keys {
                        let v = &lrow[l_col];
                        if v.is_null() {
                            any_null = true;
                            break;
                        }
                        probe.push(jk.key(v));
                    }
                    let matched = !any_null && set.contains(&probe);
                    if !matched {
                        let mut combined = Vec::with_capacity(lwidth + rwidth);
                        combined.extend_from_slice(&lrow[..lwidth]);
                        combined.resize(lwidth + rwidth, Value::Null);
                        out_mem.try_grow_row(&combined)?;
                        out.push(combined);
                    }
                }
            }
        } else {
            // Residual cross-table `ON` (or non-exact JoinKeys): bucket right rows by key and
            // short-circuit on the first matching candidate for each left row.
            let mut ht_mem = MemoryReservation::new();
            let mut ht: FastMap<Vec<HashableValue>, Vec<usize>> = new_fast_map(if tracking {
                rrows.len().min(256)
            } else {
                rrows.len()
            });
            for (r_idx, rrow) in rrows.iter().enumerate() {
                self.interrupt.tick()?;
                let mut k = Vec::with_capacity(keys.len());
                let mut any_null = false;
                for &(_, r_col, jk) in keys {
                    let v = &rrow[r_col];
                    if v.is_null() {
                        any_null = true;
                        break;
                    }
                    k.push(jk.key(v));
                }
                if any_null {
                    continue;
                }
                let kbytes = if tracking {
                    estimate_group_key_bytes(&k)
                } else {
                    0
                };
                let bucket = ht.entry(k).or_default();
                if tracking {
                    let delta = if bucket.is_empty() {
                        kbytes + size_of::<Vec<usize>>() + size_of::<usize>() + 16
                    } else {
                        size_of::<usize>()
                    };
                    ht_mem.try_grow(delta)?;
                }
                bucket.push(r_idx);
            }
            let outer = self.outer();
            let compiled_res =
                self.compile_conditions(residual_on.to_vec(), all_names, params, Some(ctes));
            // Only stop at the first matching right row in a bucket when residual ON is proven
            // leakproof (cannot fail with runtime errors such as division by zero or invalid cast).
            // Otherwise evaluate every candidate in the bucket so errors match main and PostgreSQL.
            let can_stop_early = if compiled_res.is_empty() {
                true
            } else {
                let rls_ctx = rls::RlsSplitCtx {
                    session: self,
                    names: all_names,
                    types: all_types,
                    outer: &outer,
                    params,
                    ctes: Some(ctes),
                    allow_subquery_eval: false,
                    in_subquery_budget: None,
                };
                let mut safe = true;
                for &expr in residual_on {
                    if rls::split_where_for_rls(Some(expr), &rls_ctx)?.has_barrier_user {
                        safe = false;
                        break;
                    }
                }
                safe
            };
            let mut probe = Vec::with_capacity(keys.len());
            let mut cand = Vec::with_capacity(lwidth + rwidth);
            for lrow in lrows {
                self.interrupt.tick()?;
                if limit.is_some_and(|cap| out.len() >= cap) {
                    break;
                }
                probe.clear();
                let mut any_null = false;
                for &(l_col, _, jk) in keys {
                    let v = &lrow[l_col];
                    if v.is_null() {
                        any_null = true;
                        break;
                    }
                    probe.push(jk.key(v));
                }
                let mut matched = false;
                if !any_null && let Some(r_indices) = ht.get(&probe) {
                    for &ri in r_indices {
                        self.interrupt.tick()?;
                        let rrow = &rrows[ri];
                        if !keys.iter().all(|&(l, r, jk)| jk.equal(&lrow[l], &rrow[r])) {
                            continue;
                        }
                        if compiled_res.is_empty() {
                            matched = true;
                            break;
                        }
                        cand.clear();
                        cand.extend_from_slice(&lrow[..lwidth]);
                        cand.extend_from_slice(&rrow[..rwidth]);
                        let env = RowEnv {
                            col_names: all_names,
                            values: &cand,
                            types: all_types,
                            params,
                            active_branch: &self.branch,
                            outer: &outer,
                        };
                        if self.all_true_for(&compiled_res, None, &env, ctes)? {
                            matched = true;
                            if can_stop_early {
                                break;
                            }
                        }
                    }
                }
                if !matched {
                    let mut combined = Vec::with_capacity(lwidth + rwidth);
                    combined.extend_from_slice(&lrow[..lwidth]);
                    combined.resize(lwidth + rwidth, Value::Null);
                    out_mem.try_grow_row(&combined)?;
                    out.push(combined);
                }
            }
        }

        #[cfg(test)]
        ANTI_JOIN_HITS.set((ANTI_JOIN_HITS.get().0, ANTI_JOIN_HITS.get().1 + 1));
        Ok(Some(out))
    }

    /// Which columns of a plain table factor cannot evaluate `IS NULL` to true in a real match
    /// (non-composite, non-domain PK or NOT NULL columns).
    fn non_null_columns_of_factor(
        &self,
        factor: &TableFactor,
        ctes: &CteMap,
    ) -> SqlResult<Vec<bool>> {
        let TableFactor::Table {
            schema,
            name,
            as_of: None,
            ..
        } = factor
        else {
            return Ok(Vec::new());
        };
        let schema_name = schema.as_deref();
        if is_system_name(schema_name, name)
            || (schema_name.is_none() && ctes.contains_key(&name.to_ascii_lowercase()))
            || self.is_view(schema_name, name)?
        {
            return Ok(Vec::new());
        }
        let Some(table) = self.resolve_table_cached(schema_name, name)? else {
            return Ok(Vec::new());
        };
        Ok(table
            .columns
            .iter()
            .enumerate()
            .map(|(i, col)| {
                !col.is_domain
                    && !matches!(col.data_type, DataType::Composite(_))
                    && (!col.nullable || table.primary_key.contains(&i))
            })
            .collect())
    }
}
