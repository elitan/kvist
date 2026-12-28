//! Count matching rows from B-Tree index entries alone, without reading the rows.
//!
//! Only used when every column of the index has one canonical key encoding (no floats, numerics,
//! arrays, composites, or expressions), every part of `WHERE` is decided exactly by the key (plus
//! whole-conjunct matches of a partial index predicate), and every aggregate is a plain `count`.

use std::cmp::Ordering;
use std::collections::{BTreeSet, HashMap, HashSet};

use super::*;
use crate::eval::any_all_items;
use crate::key_lookup::is_const_list;
use crate::planner::has_sorted_column_keys;
use crate::stored_times::has_times;

/// Cap on expanded key prefixes (for `IN` / multi-column `IN`) before falling back.
const MAX_COUNT_PREFIXES: usize = 10_000;
/// Each range seek in a multi-key `IN` count costs about as much as scanning this many rows.
const SEEK_COST: u64 = 16;

/// Disjoint key ranges whose entries match the query one-for-one.
pub(super) struct IndexCount {
    pub description: String,
    pub ranges: Vec<EncodedRange>,
}

/// True iff `agg_exprs` can be answered purely from the number of matching rows.
pub(super) fn is_count_only_agg(
    schema: &TableSchema,
    alias: Option<&str>,
    filter: Option<&Expr>,
    agg_exprs: &[Expr],
    group_by: &[Expr],
) -> bool {
    if !group_by.is_empty() || agg_exprs.is_empty() {
        return false;
    }
    agg_exprs.iter().all(|ae| {
        let Expr::Function {
            name,
            args,
            distinct: false,
            filter: None,
            over: None,
            order_by,
            ..
        } = ae
        else {
            return false;
        };
        if !name.eq_ignore_ascii_case("count") || !order_by.is_empty() {
            return false;
        }
        match args.as_slice() {
            [] | [Expr::Wildcard] => true,
            [Expr::Literal(v)] => !v.is_null(),
            [arg] => {
                let Some(col) =
                    extract_col_for_scan(arg, schema, alias).and_then(|n| schema.col_index(n))
                else {
                    return false;
                };
                !schema.columns[col].nullable
                    || filter.is_some_and(|f| filter_implies_not_null(f, schema, alias, col))
            }
            _ => false,
        }
    })
}

/// True iff `filter` (a conjunction) can only hold when `col` is not NULL.
fn filter_implies_not_null(
    filter: &Expr,
    schema: &TableSchema,
    alias: Option<&str>,
    col: usize,
) -> bool {
    let mut conjuncts = Vec::new();
    split_and_conjuncts(filter, &mut conjuncts);
    let is_col = |e: &Expr| {
        extract_col_for_scan(e, schema, alias).and_then(|n| schema.col_index(n)) == Some(col)
    };
    conjuncts.into_iter().any(|e| match e {
        Expr::IsNull {
            expr,
            negated: true,
        } => is_col(expr),
        Expr::Binary {
            left,
            op:
                BinaryOp::Eq
                | BinaryOp::Neq
                | BinaryOp::Lt
                | BinaryOp::Lte
                | BinaryOp::Gt
                | BinaryOp::Gte,
            right,
        } => is_col(left) || is_col(right),
        Expr::Between {
            expr,
            negated: false,
            ..
        }
        | Expr::InList {
            expr,
            negated: false,
            ..
        }
        | Expr::AnyAll {
            expr,
            op:
                BinaryOp::Eq
                | BinaryOp::Neq
                | BinaryOp::Lt
                | BinaryOp::Lte
                | BinaryOp::Gt
                | BinaryOp::Gte,
            all: false,
            ..
        } => is_col(expr),
        Expr::Unary {
            op: UnaryOp::Not,
            expr,
        } => schema.columns[col].data_type == DataType::Bool && is_col(expr),
        other => schema.columns[col].data_type == DataType::Bool && is_col(other),
    })
}

/// Types whose B-Tree index keys have one exact canonical encoding in all versions.
#[deny(clippy::wildcard_enum_match_arm)]
fn has_exact_index_keys(dt: &DataType) -> bool {
    match dt {
        DataType::Bool
        | DataType::Int2
        | DataType::Int4
        | DataType::Int8
        | DataType::Oid
        | DataType::Text
        | DataType::Bytea
        | DataType::Uuid
        | DataType::Date
        | DataType::Time
        | DataType::Timestamp
        | DataType::Timestamptz => true,
        DataType::Float4
        | DataType::Float8
        | DataType::Numeric
        | DataType::Inet
        | DataType::Cidr
        | DataType::Timetz
        | DataType::Interval
        | DataType::Jsonb
        | DataType::Vector(_)
        | DataType::TsVector
        | DataType::TsQuery
        | DataType::Spatial(_)
        | DataType::Array(_)
        | DataType::Composite(_)
        | DataType::Shown(_) => false,
    }
}

fn is_safe_index(schema: &TableSchema, idx: &IndexSchema) -> bool {
    if idx.method != IndexMethod::BTree || idx.is_expression_index() || idx.columns.is_empty() {
        return false;
    }
    if !idx
        .columns
        .iter()
        .all(|&c| has_exact_index_keys(&schema.columns[c].data_type))
    {
        return false;
    }
    if let Some(cond) = &idx.where_clause
        && (!idx.finds_rows
            || has_user_call(cond)
            || find_mutable_call(cond).is_some()
            || (has_times(cond) && !time_zone::is_utc()))
    {
        return false;
    }
    true
}

/// Plan an entry-only count over the primary key or a safe secondary B-Tree index.
pub(super) fn plan_index_count(
    planning: &Planning<'_>,
    schema: &TableSchema,
    alias: Option<&str>,
    filter: &Expr,
) -> SqlResult<Option<IndexCount>> {
    if contains_volatile(filter) {
        return Ok(None);
    }
    let mut all_conjuncts = Vec::new();
    split_and_conjuncts(filter, &mut all_conjuncts);

    let mut best: Option<(u64, IndexCount)> = None;
    let mut table_size: Option<u64> = None;

    let pk_ok = schema.has_pk_row_key()
        && !schema.primary_key.is_empty()
        && schema
            .primary_key
            .iter()
            .all(|&c| has_exact_index_keys(&schema.columns[c].data_type));
    let pk = pk_ok.then_some((None, schema.primary_key.as_slice()));
    let secondary = schema
        .indexes
        .iter()
        .filter(|idx| is_safe_index(schema, idx))
        .map(|idx| (Some(idx), idx.columns.as_slice()));

    for (idx, cols) in pk.into_iter().chain(secondary) {
        planning.interrupt.tick()?;
        let remaining = match idx.and_then(|i| i.where_clause.as_ref()) {
            Some(cond) => {
                let Some(rem) = match_partial_conjuncts(&all_conjuncts, cond, schema, alias) else {
                    continue;
                };
                rem
            }
            None => all_conjuncts.clone(),
        };
        let prefix = match idx {
            None => row_prefix(schema.id),
            Some(i) => index_prefix(schema.id, i.id),
        };
        let Some(ranges) = build_ranges(planning, (schema, alias), prefix, cols, &remaining)?
        else {
            continue;
        };
        let target = idx.map_or("PRIMARY KEY", |i| i.name.as_str());
        let description = format!("IndexOnlyCount on {} using {target}", schema.name);
        if ranges.is_empty() {
            return Ok(Some(IndexCount {
                description,
                ranges,
            }));
        }
        let cost = if ranges.len() == 1 {
            let (start, end) = &ranges[0];
            rough_size(
                planning.view,
                start.as_deref(),
                end.as_deref(),
                FEW_PENDING_WRITES,
            )?
        } else {
            let size = match table_size {
                Some(s) => s,
                None => {
                    let start = row_prefix(schema.id);
                    let end = next_prefix(&start);
                    let s = rough_size(
                        planning.view,
                        Some(&start),
                        end.as_deref(),
                        FEW_PENDING_WRITES,
                    )?;
                    table_size = Some(s);
                    s
                }
            };
            let max_multi_cost = size.max(FEW_LOOKUPS);
            let mut cost = (ranges.len() as u64).saturating_mul(SEEK_COST);
            for (start, end) in &ranges {
                if cost > max_multi_cost {
                    break;
                }
                planning.interrupt.tick()?;
                let entries = rough_size(
                    planning.view,
                    start.as_deref(),
                    end.as_deref(),
                    FEW_PENDING_WRITES,
                )?;
                cost = cost.saturating_add(entries);
            }
            if cost > max_multi_cost {
                continue;
            }
            cost
        };
        if best.as_ref().is_none_or(|(best_cost, _)| cost < *best_cost) {
            best = Some((
                cost,
                IndexCount {
                    description,
                    ranges,
                },
            ));
        }
    }
    Ok(best.map(|(_, ic)| ic))
}

/// Match a partial index predicate by whole conjuncts only. Returns the remaining query conjuncts
/// not already implied by `idx_where`, or `None` if `idx_where` is not fully matched.
fn match_partial_conjuncts<'a>(
    query: &[&'a Expr],
    idx_where: &Expr,
    schema: &TableSchema,
    alias: Option<&str>,
) -> Option<Vec<&'a Expr>> {
    let mut idx_parts = Vec::new();
    split_and_conjuncts(idx_where, &mut idx_parts);
    let matches = |a: &Expr, b: &Expr| same_index_expr(a, b, schema, alias);
    if !idx_parts
        .iter()
        .all(|ip| query.iter().any(|qp| matches(qp, ip)))
    {
        return None;
    }
    let remaining = query
        .iter()
        .copied()
        .filter(|qp| !idx_parts.iter().any(|ip| matches(qp, ip)))
        .collect();
    Some(remaining)
}

#[derive(Default)]
struct ColSpec {
    /// Exact encoded sort-key values allowed by `=`, `IS NULL`, or `IN`.
    values: Option<BTreeSet<Vec<u8>>>,
    not_null: bool,
    lows: Vec<(Vec<u8>, bool)>,
    highs: Vec<(Vec<u8>, bool)>,
    impossible: bool,
}

impl ColSpec {
    fn intersect_values(&mut self, set: BTreeSet<Vec<u8>>) {
        if set.is_empty() {
            self.impossible = true;
            return;
        }
        match &mut self.values {
            None => self.values = Some(set),
            Some(cur) => {
                cur.retain(|v| set.contains(v));
                if cur.is_empty() {
                    self.impossible = true;
                }
            }
        }
    }

    fn settle(&mut self) {
        if self.impossible {
            return;
        }
        let null_key = [crate::old_keys::NULL];
        if let Some(vals) = &mut self.values {
            let has_bounds = self.not_null || !self.lows.is_empty() || !self.highs.is_empty();
            if has_bounds {
                vals.retain(|v| {
                    if v.as_slice() == null_key {
                        return false;
                    }
                    let lo_ok = self.lows.iter().all(|(lo, inc)| match inc {
                        true => v >= lo,
                        false => v > lo,
                    });
                    let hi_ok = self.highs.iter().all(|(hi, inc)| match inc {
                        true => v <= hi,
                        false => v < hi,
                    });
                    lo_ok && hi_ok
                });
                if vals.is_empty() {
                    self.impossible = true;
                }
            }
        }
    }
}

enum ExactVal {
    One(Vec<u8>),
    Null,
    /// Valid value that no value of the column's type can equal (e.g. `int = 1.5`).
    NoMatch,
    /// Cannot decide from the key alone (or error / rounding / cross-type text).
    Unsupported,
}

fn exact_value(v: Value, dt: &DataType) -> ExactVal {
    if v.is_null() {
        return ExactVal::Null;
    }
    if is_rounded(&v, dt) {
        return ExactVal::Unsupported;
    }
    if *dt == DataType::Text && !matches!(v, Value::Text(_)) {
        return ExactVal::Unsupported;
    }
    if matches!(
        dt,
        DataType::Date | DataType::Time | DataType::Timestamp | DataType::Timestamptz
    ) && v.data_type() != *dt
        && !time_zone::is_utc()
    {
        return ExactVal::Unsupported;
    }
    match key_bound(v.clone(), dt) {
        Ok((_, false)) => ExactVal::NoMatch,
        Ok((bound, true)) if bound.cmp_sql(&v) == Some(Ordering::Equal) => {
            let mut enc = Vec::new();
            encode_sort_key(&[bound], &mut enc);
            ExactVal::One(enc)
        }
        _ => ExactVal::Unsupported,
    }
}

fn col_in_key(
    expr: &Expr,
    schema: &TableSchema,
    alias: Option<&str>,
    key_cols: &[usize],
) -> Option<usize> {
    let col = extract_col_for_scan(expr, schema, alias).and_then(|n| schema.col_index(n))?;
    key_cols.contains(&col).then_some(col)
}

fn build_ranges(
    planning: &Planning<'_>,
    (schema, alias): (&TableSchema, Option<&str>),
    key_prefix: Vec<u8>,
    key_cols: &[usize],
    conjuncts: &[&Expr],
) -> SqlResult<Option<Vec<EncodedRange>>> {
    let (env, interrupt) = (planning.env, planning.interrupt);
    let mut specs: HashMap<usize, ColSpec> = HashMap::new();

    for &expr in conjuncts {
        interrupt.tick()?;
        match expr {
            Expr::IsNull {
                expr: inner,
                negated,
            } => {
                let Some(col) = col_in_key(inner, schema, alias, key_cols) else {
                    return Ok(None);
                };
                let spec = specs.entry(col).or_default();
                if *negated {
                    spec.not_null = true;
                } else if !schema.columns[col].nullable {
                    spec.impossible = true;
                } else {
                    let mut set = BTreeSet::new();
                    set.insert(vec![crate::old_keys::NULL]);
                    spec.intersect_values(set);
                }
            }
            Expr::Binary { left, op, right }
                if matches!(
                    op,
                    BinaryOp::Eq | BinaryOp::Lt | BinaryOp::Lte | BinaryOp::Gt | BinaryOp::Gte
                ) =>
            {
                let (col_expr, op, val_expr) = if is_const_or_param(right) {
                    (left.as_ref(), *op, right.as_ref())
                } else if is_const_or_param(left) {
                    let flipped = match op {
                        BinaryOp::Lt => BinaryOp::Gt,
                        BinaryOp::Lte => BinaryOp::Gte,
                        BinaryOp::Gt => BinaryOp::Lt,
                        BinaryOp::Gte => BinaryOp::Lte,
                        BinaryOp::Eq => BinaryOp::Eq,
                        _ => unreachable!(),
                    };
                    (right.as_ref(), flipped, left.as_ref())
                } else {
                    return Ok(None);
                };
                let Some(col) = col_in_key(col_expr, schema, alias, key_cols) else {
                    return Ok(None);
                };
                let col_def = &schema.columns[col];
                let Ok(v) = eval_expr(val_expr, env) else {
                    return Ok(None);
                };
                let spec = specs.entry(col).or_default();
                if op == BinaryOp::Eq {
                    match exact_value(v, &col_def.data_type) {
                        ExactVal::One(enc) => {
                            let mut set = BTreeSet::new();
                            set.insert(enc);
                            spec.intersect_values(set);
                        }
                        ExactVal::Null | ExactVal::NoMatch => spec.impossible = true,
                        ExactVal::Unsupported => return Ok(None),
                    }
                } else {
                    if !has_sorted_column_keys(col_def) {
                        return Ok(None);
                    }
                    match exact_value(v, &col_def.data_type) {
                        ExactVal::One(enc) => match op {
                            BinaryOp::Gt => spec.lows.push((enc, false)),
                            BinaryOp::Gte => spec.lows.push((enc, true)),
                            BinaryOp::Lt => spec.highs.push((enc, false)),
                            BinaryOp::Lte => spec.highs.push((enc, true)),
                            _ => unreachable!(),
                        },
                        ExactVal::Null => spec.impossible = true,
                        ExactVal::NoMatch | ExactVal::Unsupported => return Ok(None),
                    }
                }
            }
            Expr::Between {
                expr: inner,
                low,
                high,
                negated: false,
            } if is_const_or_param(low) && is_const_or_param(high) => {
                let Some(col) = col_in_key(inner, schema, alias, key_cols) else {
                    return Ok(None);
                };
                let col_def = &schema.columns[col];
                if !has_sorted_column_keys(col_def) {
                    return Ok(None);
                }
                let (Ok(lo), Ok(hi)) = (eval_expr(low, env), eval_expr(high, env)) else {
                    return Ok(None);
                };
                let spec = specs.entry(col).or_default();
                match exact_value(lo, &col_def.data_type) {
                    ExactVal::One(enc) => spec.lows.push((enc, true)),
                    ExactVal::Null => spec.impossible = true,
                    ExactVal::NoMatch | ExactVal::Unsupported => return Ok(None),
                }
                match exact_value(hi, &col_def.data_type) {
                    ExactVal::One(enc) => spec.highs.push((enc, true)),
                    ExactVal::Null => spec.impossible = true,
                    ExactVal::NoMatch | ExactVal::Unsupported => return Ok(None),
                }
            }
            Expr::InList {
                expr: inner,
                list,
                negated: false,
            } if list.iter().all(is_const_or_param) => {
                let Some(col) = col_in_key(inner, schema, alias, key_cols) else {
                    return Ok(None);
                };
                let dt = &schema.columns[col].data_type;
                let mut set = BTreeSet::new();
                for item in list {
                    interrupt.tick()?;
                    let Ok(v) = eval_expr(item, env) else {
                        return Ok(None);
                    };
                    match exact_value(v, dt) {
                        ExactVal::One(enc) => {
                            set.insert(enc);
                        }
                        ExactVal::Null | ExactVal::NoMatch => {}
                        ExactVal::Unsupported => return Ok(None),
                    }
                }
                specs.entry(col).or_default().intersect_values(set);
            }
            Expr::AnyAll {
                expr: inner,
                op: BinaryOp::Eq,
                all: false,
                right,
            } if is_const_list(right) => {
                let Some(col) = col_in_key(inner, schema, alias, key_cols) else {
                    return Ok(None);
                };
                let dt = &schema.columns[col].data_type;
                let item_dt = match dt {
                    DataType::Int2 | DataType::Int4 | DataType::Oid => DataType::Int8,
                    dt => dt.clone(),
                };
                let Ok(arr) = eval_expr(right, env).and_then(|v| any_all_items(v, item_dt)) else {
                    return Ok(None);
                };
                let mut set = BTreeSet::new();
                for v in arr.unwrap_or_default() {
                    interrupt.tick()?;
                    match exact_value(v, dt) {
                        ExactVal::One(enc) => {
                            set.insert(enc);
                        }
                        ExactVal::Null | ExactVal::NoMatch => {}
                        ExactVal::Unsupported => return Ok(None),
                    }
                }
                specs.entry(col).or_default().intersect_values(set);
            }
            Expr::Unary {
                op: UnaryOp::Not,
                expr: inner,
            } => {
                let Some(col) = col_in_key(inner, schema, alias, key_cols) else {
                    return Ok(None);
                };
                if schema.columns[col].data_type != DataType::Bool {
                    return Ok(None);
                }
                let mut enc = Vec::new();
                encode_sort_key(&[Value::Bool(false)], &mut enc);
                let mut set = BTreeSet::new();
                set.insert(enc);
                specs.entry(col).or_default().intersect_values(set);
            }
            other => {
                let Some(col) = col_in_key(other, schema, alias, key_cols) else {
                    return Ok(None);
                };
                if schema.columns[col].data_type != DataType::Bool {
                    return Ok(None);
                }
                let mut enc = Vec::new();
                encode_sort_key(&[Value::Bool(true)], &mut enc);
                let mut set = BTreeSet::new();
                set.insert(enc);
                specs.entry(col).or_default().intersect_values(set);
            }
        }
    }

    for spec in specs.values_mut() {
        spec.settle();
    }
    if specs.values().any(|s| s.impossible) {
        return Ok(Some(Vec::new()));
    }

    let mut prefixes = vec![key_prefix];
    let mut consumed = HashSet::new();
    let mut trailing_range: Option<&ColSpec> = None;

    for &col in key_cols {
        let Some(spec) = specs.get(&col) else {
            break;
        };
        if let Some(vals) = &spec.values {
            if prefixes.len().saturating_mul(vals.len()) > MAX_COUNT_PREFIXES {
                return Ok(None);
            }
            let mut next = Vec::with_capacity(prefixes.len() * vals.len());
            for p in &prefixes {
                for v in vals {
                    let mut combined = Vec::with_capacity(p.len() + v.len());
                    combined.extend_from_slice(p);
                    combined.extend_from_slice(v);
                    next.push(combined);
                }
            }
            prefixes = next;
            consumed.insert(col);
        } else {
            trailing_range = Some(spec);
            consumed.insert(col);
            break;
        }
    }

    if !specs.keys().all(|c| consumed.contains(c)) {
        return Ok(None);
    }

    let mut ranges = Vec::with_capacity(prefixes.len());
    match trailing_range {
        None => {
            for p in prefixes {
                let end = next_prefix(&p);
                ranges.push((Some(p), end));
            }
        }
        Some(spec) => {
            for p in prefixes {
                let mut start = p.clone();
                let mut end = [&p[..], &[crate::old_keys::NULL]].concat();
                for (lo, inc) in &spec.lows {
                    let mut k = [&p[..], lo.as_slice()].concat();
                    if !*inc {
                        let Some(after) = next_prefix(&k) else {
                            return Ok(None);
                        };
                        k = after;
                    }
                    if k > start {
                        start = k;
                    }
                }
                for (hi, inc) in &spec.highs {
                    let mut k = [&p[..], hi.as_slice()].concat();
                    if *inc {
                        let Some(after) = next_prefix(&k) else {
                            return Ok(None);
                        };
                        k = after;
                    }
                    if k < end {
                        end = k;
                    }
                }
                if start < end {
                    ranges.push((Some(start), Some(end)));
                }
            }
        }
    }

    Ok(Some(ranges))
}
