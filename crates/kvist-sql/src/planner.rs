//! Cost-based physical query planner & EXPLAIN formatter.
//!
//! Chooses between:
//! - `PkLookup` (O(log N) direct CoW B+Tree primary-key equality lookup)
//! - `IndexScan` (O(log N) secondary B-Tree index equality scan)
//! - `KeyLookup` (one lookup per combination of values for `a = 1 AND b IN (2, 3)`, through the best key)
//! - `AnyOf` (one of the plans above or an `IndexRangeScan` for each side of `a = 1 OR b = 2`)
//! - `IndexRangeScan` (O(log N + K) B-Tree range scan on PK or secondary index for `>`, `>=`, `<`, `<=`, `BETWEEN`, `LIKE 'prefix%'`)
//! - `GinJsonbScan` (CoW GIN inverted path intersection for JSONB `@>`)
//! - `GinTextScan` (CoW GIN lexeme postings for `tsvector @@ tsquery`)
//! - `GinTrigramScan` (CoW GIN trigram postings for `LIKE`, `ILIKE` and the operators of `pg_trgm`)
//! - `HnswVectorScan` (SIMD binary CoW HNSW approximate nearest-neighbor graph scan)
//! - `Bm25FtsScan` (CoW BM25 inverted-index top-K scan)
//! - `SeqScan` (CoW B+Tree scan with optional early-stop `LIMIT` pushdown)

use std::cell::Cell;
use std::sync::Arc;

use crate::ast::{
    BinaryOp, ColumnDef, Expr, IndexMethod, OrderByExpr, Query, SelectStmt, SetExpr, TableFactor,
};
use crate::builtins::is_builtin;
use crate::catalog::{IndexSchema, KvView, TableSchema, format_expr_sql};
use crate::compiled::split_and_conjuncts;
use crate::error::SqlResult;
use crate::eval::{RowEnv, eval_expr};
use crate::executor::{
    AnyOf, and, contains_volatile, explain_hints, find_any_of, for_each_child, is_never_true,
    key_bound, on_one_table, only_needs_row, plan_ordered_scan,
};
use crate::interrupt::Interrupt;
use crate::key_lookup::{
    KeyLookup, KnownRows, SCANNED_ROWS_PER_LOOKUP, find_key_lookup, has_one_key_per_value,
    is_rounded,
};
use crate::multimodal::{
    GinContainsPlan, GinCost, GinEstimate, GinTextPlan, TsQueryTermEstimate, VectorMetric,
    gin_estimate_contains_ranked, gin_estimate_tsquery_ranked,
};
use crate::partial_index::{has_entries_for_all, lists_all};
use crate::range_scan::cheapest_scan;
use crate::stats::{SEQSCAN_SELECTIVITY_CUTOFF, STATS_SEQSCAN_MIN_ROWS, TableStats};
use crate::stored_times::{has_times, is_time, passes_times, pin_times, uses_session_zone};
use crate::time_zone;
use crate::trgm;
use crate::tsearch;
use crate::types::{DataType, Value};
use crate::typing::in_table;

#[derive(Debug, Clone)]
pub enum BoundExpr {
    Unbounded,
    Inclusive(Expr),
    Exclusive(Expr),
    /// Exclusive upper bound for text values starting with this prefix (`encode_text_sort_prefix` + `next_prefix`).
    PrefixEnd(String),
    /// Any value. The keys of NULLs come after those.
    NotNull,
    /// Empty range (e.g. `LIKE NULL` or `starts_with(col, NULL)`).
    Empty,
    /// All of these hold. Which one leaves the fewest keys is known once they are computed.
    All(Vec<BoundExpr>),
}

/// What a key column has to be.
#[derive(Debug, Clone)]
pub enum KeyValue {
    Equal(Expr),
    Null,
}

impl BoundExpr {
    /// What to compare with, and whether equal values are allowed.
    pub(crate) fn parts(&self) -> Vec<(&Expr, bool)> {
        match self {
            Self::Unbounded | Self::NotNull | Self::PrefixEnd(_) | Self::Empty => Vec::new(),
            Self::Inclusive(e) => vec![(e, true)],
            Self::Exclusive(e) => vec![(e, false)],
            Self::All(bounds) => bounds.iter().flat_map(Self::parts).collect(),
        }
    }

    /// Text prefixes whose exclusive upper bounds apply here.
    pub(crate) fn prefix_ends(&self) -> Vec<&str> {
        match self {
            Self::PrefixEnd(p) => vec![p.as_str()],
            Self::All(bounds) => bounds.iter().flat_map(Self::prefix_ends).collect(),
            _ => Vec::new(),
        }
    }

    /// True if any part of this bound makes the range empty.
    pub(crate) fn has_empty(&self) -> bool {
        match self {
            Self::Empty => true,
            Self::All(bounds) => bounds.iter().any(Self::has_empty),
            _ => false,
        }
    }

    fn add(&mut self, bound: BoundExpr) {
        match self {
            Self::Unbounded => *self = bound,
            Self::All(bounds) => bounds.push(bound),
            _ => {
                let first = std::mem::replace(self, Self::Unbounded);
                *self = Self::All(vec![first, bound]);
            }
        }
    }
}

/// How many columns of `key` can be searched for keys of older versions, if `bounds` are for the one
/// after `equal` others. The floats in arrays are not easy to find.
pub(crate) fn known_columns(
    bounds: (&BoundExpr, &BoundExpr),
    table: &TableSchema,
    key: &[usize],
    equal: usize,
) -> usize {
    let is_array = |c: &usize| matches!(table.columns[*c].data_type, DataType::Array(_));
    let is_known = match bounds {
        (BoundExpr::Unbounded, BoundExpr::Unbounded) => false,
        (_, BoundExpr::NotNull) => !key.get(equal).is_some_and(is_array),
        _ => true,
    };
    equal + usize::from(is_known)
}

/// Same as [`known_columns`] for mixed plain-column / expression [`KeySlot`] keys.
pub(crate) fn known_slot_columns(
    bounds: (&BoundExpr, &BoundExpr),
    table: &TableSchema,
    key: &[KeySlot],
    equal: usize,
) -> usize {
    let is_array = |slot: &KeySlot| matches!(slot.data_type(table), Some(DataType::Array(_)));
    let is_known = match bounds {
        (BoundExpr::Unbounded, BoundExpr::Unbounded) => false,
        (_, BoundExpr::NotNull) => !key.get(equal).is_some_and(is_array),
        _ => true,
    };
    equal + usize::from(is_known)
}

/// Same as [`known_columns`] for a plain or expression B-Tree index without allocating for plain indexes.
pub(crate) fn known_index_columns(
    bounds: (&BoundExpr, &BoundExpr),
    table: &TableSchema,
    idx: &IndexSchema,
    equal: usize,
) -> usize {
    if !idx.is_expression_index() {
        return known_columns(bounds, table, &idx.columns, equal);
    }
    KeySlot::of_index(Some(idx), table)
        .map_or(0, |slots| known_slot_columns(bounds, table, &slots, equal))
}

/// One key position in a primary key or B-Tree index: either a plain table column or an
/// immutable expression at `pos` of expression index `index_id`.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub(crate) enum KeySlot {
    Column(usize),
    Expr { index_id: u32, pos: usize },
}

impl KeySlot {
    /// Key slots of the primary key (`index == None`) or a B-Tree index (`index == Some(idx)`).
    /// Returns `None` if an expression slot has no resolved immutable type or depends on session TZ.
    pub(crate) fn of_index(index: Option<&IndexSchema>, schema: &TableSchema) -> Option<Vec<Self>> {
        let Some(idx) = index else {
            return schema.has_pk_row_key().then(|| {
                schema
                    .primary_key
                    .iter()
                    .copied()
                    .map(Self::Column)
                    .collect()
            });
        };
        if idx.method != IndexMethod::BTree {
            return None;
        }
        if !idx.is_expression_index() {
            return Some(idx.columns.iter().copied().map(Self::Column).collect());
        }
        let mut slots = Vec::with_capacity(idx.expressions.len());
        for (pos, expr) in idx.expressions.iter().enumerate() {
            let ty = idx.expression_types.get(pos)?.as_ref()?;
            if !has_entries_of(expr, Some(ty), schema) {
                return None;
            }
            if let Some(name) = extract_col_for_scan(expr, schema, None)
                && let Some(c) = schema.col_index(name)
                && schema.columns[c].data_type == *ty
            {
                slots.push(Self::Column(c));
            } else {
                slots.push(Self::Expr {
                    index_id: idx.id,
                    pos,
                });
            }
        }
        Some(slots)
    }

    pub(crate) fn as_column(self) -> Option<usize> {
        match self {
            Self::Column(c) => Some(c),
            Self::Expr { .. } => None,
        }
    }

    pub(crate) fn data_type(self, schema: &TableSchema) -> Option<&DataType> {
        match self {
            Self::Column(c) => schema.columns.get(c).map(|col| &col.data_type),
            Self::Expr { index_id, pos } => schema
                .indexes
                .iter()
                .find(|i| i.id == index_id)?
                .key_type(schema, pos),
        }
    }

    /// True if byte order of this key slot matches SQL comparison order for range scans.
    /// (`OrderedScan` additionally checks `ordered::is_sortable(dt)`, which excludes `Composite`
    /// and `Spatial`.)
    pub(crate) fn is_sortable(self, schema: &TableSchema) -> bool {
        match self {
            Self::Column(c) => schema.columns.get(c).is_some_and(has_sorted_column_keys),
            Self::Expr { index_id, pos } => {
                let Some(idx) = schema.indexes.iter().find(|i| i.id == index_id) else {
                    return false;
                };
                let Some(expr) = idx.expressions.get(pos) else {
                    return false;
                };
                let Some(ty) = idx.key_type(schema, pos) else {
                    return false;
                };
                has_sorted_keys(ty)
                    && has_entries_of(expr, Some(ty), schema)
                    && !expr_may_be_enum(expr, ty, schema)
            }
        }
    }

    /// True if this slot can produce `NULL` keys. Expression results are conservatively nullable.
    pub(crate) fn may_be_null(self, schema: &TableSchema) -> bool {
        match self {
            Self::Column(c) => schema.columns[c].nullable && !schema.primary_key.contains(&c),
            Self::Expr { .. } => true,
        }
    }

    pub(crate) fn describe(self, schema: &TableSchema) -> String {
        match self {
            Self::Column(c) => schema.columns[c].name.clone(),
            Self::Expr { index_id, pos } => schema
                .indexes
                .iter()
                .find(|i| i.id == index_id)
                .and_then(|i| i.expressions.get(pos))
                .map(format_expr_sql)
                .unwrap_or_else(|| format!("expr#{pos}")),
        }
    }
}

/// Conservatively true if `expr` (whose storage type is `ty`) may evaluate to a PostgreSQL enum
/// value (stored as text in keys, so byte order does not match enum declaration rank order).
fn expr_may_be_enum(expr: &Expr, ty: &DataType, schema: &TableSchema) -> bool {
    *ty == DataType::Text && expr_may_be_enum_text(expr, schema)
}

fn expr_may_be_enum_text(expr: &Expr, schema: &TableSchema) -> bool {
    if let Some(name) = extract_col_for_scan(expr, schema, None)
        && let Some(c) = schema.col_index(name)
    {
        let col = &schema.columns[c];
        return col.data_type == DataType::Text && col.type_display.is_some();
    }
    match expr {
        Expr::Cast {
            data_type: DataType::Text,
            type_name: Some(_),
            ..
        } => true,
        Expr::Cast { expr, .. } => expr_may_be_enum_text(expr, schema),
        Expr::Subscript { .. } | Expr::Field { .. } => true,
        Expr::Function { name, args, .. } => {
            let lower = name.to_ascii_lowercase();
            if matches!(lower.as_str(), "coalesce" | "nullif" | "least" | "greatest") {
                args.iter().any(|a| expr_may_be_enum_text(a, schema))
            } else {
                !is_builtin(name)
            }
        }
        Expr::Case {
            when_then,
            else_expr,
            ..
        } => {
            when_then
                .iter()
                .any(|(_, t)| expr_may_be_enum_text(t, schema))
                || else_expr
                    .as_deref()
                    .is_some_and(|e| expr_may_be_enum_text(e, schema))
        }
        _ => false,
    }
}

/// Shared matcher: does `expr` (from `WHERE`, `ORDER BY`, or `JOIN ON`) match `slot`?
///
/// When `for_order` is true (ranges and `ORDER BY`), also checks that byte key order matches SQL
/// comparison order (rejecting enum-rank wrappers and enum-typed expressions).
pub(crate) fn matches_key_slot(
    expr: &Expr,
    slot: KeySlot,
    schema: &TableSchema,
    alias: Option<&str>,
    for_order: bool,
) -> bool {
    if for_order && crate::executor::enum_call_argument(expr).is_some() {
        return false;
    }
    if for_order && !slot.is_sortable(schema) {
        return false;
    }
    match slot {
        KeySlot::Column(c) => {
            extract_col_for_scan(expr, schema, alias).and_then(|n| schema.col_index(n)) == Some(c)
        }
        KeySlot::Expr { index_id, pos } => {
            let Some(idx) = schema.indexes.iter().find(|i| i.id == index_id) else {
                return false;
            };
            let Some(indexed) = idx.expressions.get(pos) else {
                return false;
            };
            let Some(ty) = idx.key_type(schema, pos) else {
                return false;
            };
            if !has_entries_of(indexed, Some(ty), schema) {
                return false;
            }
            same_index_expr(expr, indexed, schema, alias)
        }
    }
}

/// Find a top-level `AND` conjunct constraining `slot` to one value (`= const` or `IS NULL`).
pub(crate) fn find_slot_key_value(
    filter: &Expr,
    slot: KeySlot,
    schema: &TableSchema,
    alias: Option<&str>,
) -> Option<KeyValue> {
    let mut conjuncts = Vec::new();
    split_and_conjuncts(filter, &mut conjuncts);
    let mut is_null = false;
    for c in conjuncts {
        match c {
            Expr::Binary {
                left,
                op: BinaryOp::Eq,
                right,
            } => {
                if is_const_or_param(right) && matches_key_slot(left, slot, schema, alias, false) {
                    return Some(KeyValue::Equal((**right).clone()));
                }
                if is_const_or_param(left) && matches_key_slot(right, slot, schema, alias, false) {
                    return Some(KeyValue::Equal((**left).clone()));
                }
            }
            Expr::IsNull {
                expr,
                negated: false,
            } if !matches!(slot.data_type(schema), Some(DataType::Composite(_)))
                && matches_key_slot(expr, slot, schema, alias, false) =>
            {
                is_null = true;
            }
            _ => {}
        }
    }
    is_null.then_some(KeyValue::Null)
}

/// Build `(low, high)` range bounds from top-level `AND` conjuncts on `slot`
/// (`<`, `<=`, `>`, `>=`, `BETWEEN`, text prefix `LIKE`/`ILIKE`/`starts_with`/`^@`, and `IS NOT NULL`).
pub(crate) fn build_slot_range_bounds(
    filter: &Expr,
    slot: KeySlot,
    schema: &TableSchema,
    alias: Option<&str>,
    env: &RowEnv<'_>,
    allow_not_null: bool,
) -> SqlResult<Option<(BoundExpr, BoundExpr)>> {
    let mut conjuncts = Vec::new();
    split_and_conjuncts(filter, &mut conjuncts);
    let sortable = slot.is_sortable(schema);
    let mut low = BoundExpr::Unbounded;
    let mut high = BoundExpr::Unbounded;
    let mut found = false;
    let mut has_not_null = false;
    for c in conjuncts {
        match c {
            Expr::Binary {
                left,
                op: op @ (BinaryOp::Gt | BinaryOp::Gte | BinaryOp::Lt | BinaryOp::Lte),
                right,
            } if sortable => {
                let (op, bound) = if is_const_or_param(right)
                    && matches_key_slot(left, slot, schema, alias, true)
                {
                    (*op, &**right)
                } else if is_const_or_param(left)
                    && matches_key_slot(right, slot, schema, alias, true)
                {
                    let flipped = match op {
                        BinaryOp::Gt => BinaryOp::Lt,
                        BinaryOp::Gte => BinaryOp::Lte,
                        BinaryOp::Lt => BinaryOp::Gt,
                        BinaryOp::Lte => BinaryOp::Gte,
                        _ => *op,
                    };
                    (flipped, &**left)
                } else {
                    continue;
                };
                found = true;
                match op {
                    BinaryOp::Gt => low.add(BoundExpr::Exclusive(bound.clone())),
                    BinaryOp::Gte => low.add(BoundExpr::Inclusive(bound.clone())),
                    BinaryOp::Lt => high.add(BoundExpr::Exclusive(bound.clone())),
                    BinaryOp::Lte => high.add(BoundExpr::Inclusive(bound.clone())),
                    _ => {}
                }
            }
            Expr::Between {
                expr,
                low: lo,
                high: hi,
                negated: false,
            } if sortable
                && is_const_or_param(lo)
                && is_const_or_param(hi)
                && matches_key_slot(expr, slot, schema, alias, true) =>
            {
                found = true;
                low.add(BoundExpr::Inclusive((**lo).clone()));
                high.add(BoundExpr::Inclusive((**hi).clone()));
            }
            Expr::IsNull {
                expr,
                negated: true,
            } if allow_not_null
                && slot.may_be_null(schema)
                && !matches!(slot.data_type(schema), Some(DataType::Composite(_)))
                && matches_key_slot(expr, slot, schema, alias, false) =>
            {
                has_not_null = true;
            }
            _ => {
                if sortable
                    && slot.data_type(schema) == Some(&DataType::Text)
                    && let Some((target, pb)) = eval_prefix_pred(c, env)?
                    && matches_key_slot(target, slot, schema, alias, true)
                {
                    found = true;
                    pb.add_to(&mut low, &mut high);
                }
            }
        }
    }
    if !found && has_not_null {
        (found, high) = (true, BoundExpr::NotNull);
    }
    Ok(found.then_some((low, high)))
}

#[allow(clippy::large_enum_variant)]
#[derive(Debug, Clone)]
// One per scan, so its size does not matter.
pub enum ScanPlan {
    PkLookup {
        table: String,
        pk_expr: Expr,
    },
    IndexScan {
        table: String,
        index_name: String,
        index_id: u32,
        key_expr: Expr,
        /// Values for the keys after the first one, as they are in the index.
        next_keys: Vec<Value>,
    },
    KeyLookup(KeyLookup),
    AnyOf(AnyOf),
    IndexRangeScan {
        table: String,
        /// `None` = Primary Key B+Tree, `Some((index_name, index_id, col_idx))` = Secondary B-Tree.
        index: Option<(String, u32, usize)>,
        /// Values of the first key columns. The bounds are for the column after those.
        eq: Vec<(String, KeyValue)>,
        low: BoundExpr,
        high: BoundExpr,
        /// Sort the rows by their keys, as the scan that this replaces would.
        in_table_order: bool,
        limit_pushdown: Option<usize>,
    },
    GinJsonbScan {
        table: String,
        index_name: String,
        index_id: u32,
        needle_expr: Expr,
        est: Option<GinCost>,
        /// Tokens ranked rarest-first at plan time; reused by execution without re-probing.
        ranked_tokens: Vec<(u64, String)>,
        /// Pre-fetched sorted row keys for a single rare token (`<= FEW_LOOKUPS`), avoiding a
        /// second B-tree descent at execution.
        prefetched_keys: Option<Vec<Vec<u8>>>,
    },
    GinTextScan {
        table: String,
        index_name: String,
        index_id: u32,
        query_expr: Expr,
        est: Option<GinCost>,
        /// Per-term `(word, prefix, est)` counts captured at plan time.
        term_estimates: Vec<TsQueryTermEstimate>,
        /// Pre-fetched sorted row keys for a single rare exact term (`<= FEW_LOOKUPS`).
        prefetched_keys: Option<Vec<Vec<u8>>>,
    },
    GinTrigramScan {
        table: String,
        index_name: String,
        index_id: u32,
        /// Which column or expression of the index.
        position: u8,
        op: BinaryOp,
        query_expr: Expr,
    },
    HnswVectorScan {
        table: String,
        index_name: String,
        index_id: u32,
        query_expr: Expr,
        metric: VectorMetric,
        k: usize,
    },
    Bm25FtsScan {
        table: String,
        index_name: String,
        index_id: u32,
        query_expr: Expr,
        k: usize,
    },
    SeqScan {
        table: String,
        limit_pushdown: Option<usize>,
    },
    /// Reads nothing: `WHERE 1 = 0`, or `LIMIT 0`.
    NoRows {
        table: String,
    },
}

impl ScanPlan {
    /// Does the plan alone tell which rows are read? If not, other conditions and how many rows
    /// there are can matter too. If unsure, say no.
    pub fn decides_rows(&self) -> bool {
        match self {
            Self::PkLookup { .. }
            | Self::IndexScan { .. }
            | Self::KeyLookup(_)
            | Self::AnyOf(_)
            | Self::IndexRangeScan { .. }
            | Self::GinJsonbScan { .. }
            | Self::GinTextScan { .. }
            | Self::GinTrigramScan { .. }
            | Self::SeqScan { .. }
            | Self::NoRows { .. } => true,
            // Checks all conditions to find enough rows, or uses another index.
            Self::HnswVectorScan { .. } => false,
            Self::Bm25FtsScan { .. } => false,
        }
    }

    pub fn describe(&self) -> String {
        match self {
            Self::PkLookup { table, .. } => {
                format!("PkLookup on {table} (OLTP O(log N) fast path)")
            }
            Self::IndexScan {
                table, index_name, ..
            } => format!("IndexScan on {table} using {index_name} (OLTP O(log N))"),
            Self::KeyLookup(k) => k.describe(),
            Self::AnyOf(any) => any.describe(),
            Self::IndexRangeScan {
                table,
                index,
                eq,
                limit_pushdown,
                ..
            } => {
                let mut target = match index {
                    None => "PRIMARY KEY".to_string(),
                    Some((name, _, _)) => name.clone(),
                };
                if !eq.is_empty() {
                    let columns: Vec<&str> = eq.iter().map(|(name, _)| name.as_str()).collect();
                    target.push_str(&format!(" with one value of {}", columns.join(", ")));
                }
                if let Some(lim) = limit_pushdown {
                    format!("IndexRangeScan on {table} using {target} (LIMIT pushdown={lim})")
                } else {
                    format!("IndexRangeScan on {table} using {target} (O(log N + K))")
                }
            }
            Self::GinJsonbScan {
                table, index_name, ..
            } => format!("GinJsonbScan on {table} using {index_name} (CoW GIN @> index)"),
            Self::GinTextScan {
                table, index_name, ..
            } => format!("GinTextScan on {table} using {index_name} (CoW GIN @@ index)"),
            Self::GinTrigramScan {
                table,
                index_name,
                op,
                ..
            } => format!(
                "GinTrigramScan on {table} using {index_name} (CoW GIN {} index)",
                op.symbol()
            ),
            Self::HnswVectorScan {
                table,
                index_name,
                k,
                metric,
                ..
            } => format!("HnswVectorScan on {table} using {index_name} (SIMD {metric:?}, top-{k})"),
            Self::Bm25FtsScan {
                table,
                index_name,
                k,
                ..
            } => format!("Bm25FtsScan on {table} using {index_name} (top-{k})"),
            Self::SeqScan {
                table,
                limit_pushdown,
            } => {
                if let Some(lim) = limit_pushdown {
                    format!("SeqScan on {table} (streaming LIMIT pushdown={lim})")
                } else {
                    format!("SeqScan on {table} (CoW B+Tree cursor scan)")
                }
            }
            Self::NoRows { table } => format!("NoRows on {table} (nothing to read)"),
        }
    }
}

/// Optional O(1) lookup for cached `\x01cat/stat/<table_id>` statistics.
pub type StatsLookup<'a> = &'a dyn Fn(u32) -> SqlResult<Option<Arc<TableStats>>>;

/// What choosing a plan needs to know besides the statement.
pub struct Planning<'a> {
    /// Only for estimates.
    pub view: &'a dyn KvView,
    pub env: &'a RowEnv<'a>,
    pub interrupt: &'a Interrupt,
    /// Do not consider a `KeyLookup` that costs more than this.
    pub max_lookup_cost: u64,
    /// The rows that are wanted match one of each of these, besides the condition.
    pub(crate) known_rows: &'a [KnownRows],
    /// Optional O(1) session-cached `\x01cat/stat/<table_id>` lookup (`None` for historical
    /// `AS OF` snapshots or standalone unit tests).
    pub stats: Option<StatsLookup<'a>>,
}

impl Planning<'_> {
    /// O(1) session-cached lookup of persisted `\x01cat/stat/<table_id>` statistics.
    pub(crate) fn table_stats(&self, table_id: u32) -> SqlResult<Option<Arc<TableStats>>> {
        match self.stats {
            Some(lookup) => lookup(table_id),
            None => Ok(None),
        }
    }
}

/// Choose the optimal scan operator for a single table given `WHERE`, `ORDER BY`, and `LIMIT`.
/// `plan_ordered_scan` may know a better one that stops at the limit.
///
/// `alias` is the scan's table alias if one was specified (otherwise `None`, matching `schema.name`).
/// Only columns belonging to this scan are accepted, so outer-table predicates in correlated
/// subqueries are never mistaken for predicates on the inner table.
pub fn plan_table_scan(
    planning: &Planning<'_>,
    schema: &TableSchema,
    alias: Option<&str>,
    where_clause: Option<&Expr>,
    order_by: &[OrderByExpr],
    limit_hint: Option<usize>,
) -> SqlResult<ScanPlan> {
    let plan = plan_one_way(planning, schema, alias, where_clause, order_by, limit_hint)?;
    let Some(filter) = where_clause else {
        return Ok(plan);
    };
    let limit = limit_hint.filter(|_| order_by.is_empty());
    let any_of = find_any_of(planning, schema, alias, filter, (order_by, limit), &plan)?;
    Ok(any_of.map_or(plan, ScanPlan::AnyOf))
}

/// [`plan_table_scan`] with one way to find all rows, whichever side of an `OR` they match.
pub(crate) fn plan_one_way(
    planning: &Planning<'_>,
    schema: &TableSchema,
    alias: Option<&str>,
    where_clause: Option<&Expr>,
    order_by: &[OrderByExpr],
    limit_hint: Option<usize>,
) -> SqlResult<ScanPlan> {
    let is_useless = match where_clause {
        // What changes with each row may do more than give a result.
        Some(w) => {
            is_never_true(w, planning.env)
                || limit_hint == Some(0) && !contains_volatile(w)
                // A live query has to run again when the column can have NULLs.
                || wants_missing_nulls(w, schema, alias) && !planning.view.tracks_reads()
        }
        None => limit_hint == Some(0),
    };
    if is_useless {
        return Ok(ScanPlan::NoRows {
            table: schema.name.clone(),
        });
    }
    let found = where_clause
        .map(|w| Predicates::of(w, schema, alias, planning.env))
        .transpose()?;
    let mut plan = plan_by_rules_inner(
        Some(planning),
        planning.env,
        schema,
        alias,
        where_clause,
        found.as_ref(),
        order_by,
        limit_hint,
    )?;
    if let (Some(filter), Some(found)) = (where_clause, found.as_ref()) {
        let walk = plan_ordered_scan(
            Some(planning),
            schema,
            alias,
            where_clause,
            order_by,
            limit_hint,
            &plan,
        )?;
        if let Some(w) = walk.as_ref()
            && !planning.view.tracks_reads()
            && w.ends_at_limit(filter, schema, alias, planning.env)?
        {
            return Ok(plan);
        }
        let walk = walk.as_ref();
        plan = cheapest_scan(
            planning, schema, alias, filter, found, order_by, limit_hint, plan, walk,
        )?;
    }
    Ok(match (&plan, where_clause) {
        (
            ScanPlan::PkLookup { .. }
            | ScanPlan::HnswVectorScan { .. }
            | ScanPlan::Bm25FtsScan { .. },
            _,
        )
        | (_, None) => plan,
        (_, Some(wc)) => {
            find_key_lookup(planning, schema, alias, wc, &plan)?.map_or(plan, ScanPlan::KeyLookup)
        }
    })
}

fn primary_key_range(
    schema: &TableSchema,
    range_preds: &[(&str, BinaryOp, &Expr)],
    prefix_preds: &[(&str, PrefixBound)],
) -> Option<ScanPlan> {
    let &[pk] = schema.primary_key.as_slice() else {
        return None;
    };
    let pk = &schema.columns[pk];
    if !schema.has_pk_row_key() || !has_sorted_column_keys(pk) {
        return None;
    }
    let (low, high) = build_range_bounds(&pk.name, range_preds, prefix_preds, &[])?;
    Some(ScanPlan::IndexRangeScan {
        table: schema.name.clone(),
        index: None,
        eq: Vec::new(),
        low,
        high,
        in_table_order: false,
        limit_pushdown: None,
    })
}

/// The keys of the other types only tell if values are equal.
fn has_sorted_keys(data_type: &DataType) -> bool {
    match data_type {
        DataType::Jsonb
        | DataType::Array(_)
        | DataType::Vector(_)
        | DataType::TsVector
        | DataType::TsQuery => false,
        DataType::Composite(ty) => {
            // A `record` has no known fields.
            let fields = ty.fields();
            !fields.is_empty()
                && fields.iter().all(|f| {
                    !(f.data_type == DataType::Text && f.type_name.is_some())
                        && has_sorted_keys(&f.data_type)
                })
        }
        _ => true,
    }
}

/// Like [`has_sorted_keys`], excluding enum columns (stored as `text`, ordered by declaration rank).
pub(crate) fn has_sorted_column_keys(col: &ColumnDef) -> bool {
    !(col.data_type == DataType::Text && col.type_display.is_some())
        && has_sorted_keys(&col.data_type)
}

/// The first operator that fits, without looking at the data. [`cheapest_scan`] does that.
#[cfg(test)]
fn plan_by_rules(
    env: &RowEnv<'_>,
    schema: &TableSchema,
    alias: Option<&str>,
    where_clause: Option<&Expr>,
    order_by: &[OrderByExpr],
    limit_hint: Option<usize>,
) -> ScanPlan {
    plan_by_rules_inner(
        None,
        env,
        schema,
        alias,
        where_clause,
        None,
        order_by,
        limit_hint,
    )
    .expect("rule-only planning is infallible")
}

/// Choose a single-table scan plan, consulting cached `\x01cat/stat/` statistics when available
/// (and falling back 100% to existing rule-based behavior when unanalyzed).
#[allow(clippy::too_many_arguments)]
fn plan_by_rules_inner(
    planning: Option<&Planning<'_>>,
    env: &RowEnv<'_>,
    schema: &TableSchema,
    alias: Option<&str>,
    where_clause: Option<&Expr>,
    precomputed: Option<&Predicates<'_>>,
    order_by: &[OrderByExpr],
    limit_hint: Option<usize>,
) -> SqlResult<ScanPlan> {
    let owned_found;
    let found = match precomputed {
        Some(f) => f,
        None => {
            let mut f = Predicates::default();
            if let Some(w) = where_clause {
                f.add(w, schema, alias, env)?;
            }
            owned_found = f;
            &owned_found
        }
    };
    // Whether an index finds few NULLs or few values is not known here.
    // All values that round to the same float are equal to it. They are next to each other.
    let has_rounded = found.eq.iter().any(|&(column, constant)| {
        schema
            .col_index(column)
            .is_some_and(|i| is_rounded_constant(constant, &schema.columns[i].data_type, env))
    });
    let (eq_preds, range_preds) = if has_rounded {
        let mut eq = Vec::with_capacity(found.eq.len());
        let mut range = found.range.clone();
        for &(column, constant) in &found.eq {
            let rounded = schema
                .col_index(column)
                .is_some_and(|i| is_rounded_constant(constant, &schema.columns[i].data_type, env));
            if rounded {
                range.push((column, BinaryOp::Gte, constant));
                range.push((column, BinaryOp::Lte, constant));
            } else {
                eq.push((column, constant));
            }
        }
        (std::borrow::Cow::Owned(eq), std::borrow::Cow::Owned(range))
    } else {
        (
            std::borrow::Cow::Borrowed(&found.eq[..]),
            std::borrow::Cow::Borrowed(&found.range[..]),
        )
    };
    let prefix_preds = &found.prefix;
    let gin_preds = &found.gin;
    let null_preds = &found.null;
    let not_null_preds = &found.not_null;

    // 1. Primary Key single-column equality lookup (O(log N) fastest path — zero stats overhead!)
    if schema.has_pk_row_key() && schema.primary_key.len() == 1 {
        let pk_col = &schema.columns[schema.primary_key[0]].name;
        if let Some((_, val_expr)) = eq_preds
            .iter()
            .find(|(c, _)| c.eq_ignore_ascii_case(pk_col))
        {
            return Ok(ScanPlan::PkLookup {
                table: schema.name.clone(),
                pk_expr: (*val_expr).clone(),
            });
        }
    }

    // 2. Check HNSW vector ANN fast path: `ORDER BY vec_col <-> query_vec LIMIT k`
    if let (Some(first_ord), Some(k)) = (order_by.first(), limit_hint)
        && first_ord.asc
        // The index does not list rows without a vector, which would have to come first.
        && first_ord.nulls_first != Some(true)
        && let Expr::Binary { left, op, right } = &first_ord.expr
        && let Some(metric) = VectorMetric::from_operator(*op)
        && let Some((col_name, query)) = (extract_col_for_scan(left, schema, alias).zip(Some(right)))
            .or_else(|| extract_col_for_scan(right, schema, alias).zip(Some(left)))
        && is_same_for_all_rows(query)
        && let Some(col_idx) = schema.col_index(col_name)
        // An index only knows the order of one distance. Others need a scan.
        && let Some(idx) = schema.indexes.iter().find(|i| {
            i.method == IndexMethod::Hnsw
                && i.metric == metric
                && i.where_clause.is_none()
                && i.columns == vec![col_idx]
        })
    {
        return Ok(ScanPlan::HnswVectorScan {
            table: schema.name.clone(),
            index_name: idx.name.clone(),
            index_id: idx.id,
            query_expr: (**query).clone(),
            metric,
            k: k.max(1),
        });
    }

    // 3. Check BM25 FTS fast path: `ORDER BY bm25_score(col, 'query') DESC LIMIT k`
    if let (Some(first_ord), Some(k)) = (order_by.first(), limit_hint)
        && !first_ord.asc
        && let Expr::Function { name, args, .. } = &first_ord.expr
        && name.eq_ignore_ascii_case("bm25_score")
        && args.len() == 2
        && is_same_for_all_rows(&args[1])
        && let Some(col_name) = extract_col_for_scan(&args[0], schema, alias)
        && let Some(col_idx) = schema.col_index(col_name)
        && let Some(idx) = schema.indexes.iter().find(|i| {
            i.method == IndexMethod::Bm25 && i.where_clause.is_none() && i.columns == vec![col_idx]
        })
    {
        return Ok(ScanPlan::Bm25FtsScan {
            table: schema.name.clone(),
            index_name: idx.name.clone(),
            index_id: idx.id,
            query_expr: args[1].clone(),
            k: k.max(1),
        });
    }

    let lists_all = |idx: &&IndexSchema| lists_all(idx, schema, alias, where_clause, env);

    // 3b. Selectivity-aware B-Tree index selection when `TableStats` is cached for this table.
    // Out-of-line so Step 1 (`PkLookup`) keeps a minimal stack frame and hot I-cache footprint.
    let mut suppressed_skewed_btree = false;
    let mut deferred_range_pick: Option<DeferredRange> = None;
    if let (Some(planning), Some(filter)) = (planning, where_clause)
        && (!eq_preds.is_empty()
            || !range_preds.is_empty()
            || !prefix_preds.is_empty()
            || !not_null_preds.is_empty())
    {
        match plan_btree_with_stats(
            planning,
            schema,
            alias,
            filter,
            &eq_preds,
            &range_preds,
            prefix_preds,
            null_preds,
            not_null_preds,
            order_by,
            limit_hint,
        )? {
            StatsBtreeChoice::PickEq(idx_pos, val_expr) => {
                let idx = &schema.indexes[idx_pos];
                return Ok(ScanPlan::IndexScan {
                    table: schema.name.clone(),
                    index_name: idx.name.clone(),
                    index_id: idx.id,
                    key_expr: val_expr.clone(),
                    next_keys: Vec::new(),
                });
            }
            StatsBtreeChoice::PickPkRange => {
                deferred_range_pick = Some(DeferredRange::Pk);
                suppressed_skewed_btree = true;
            }
            StatsBtreeChoice::PickSecRange(idx_pos) => {
                deferred_range_pick = Some(DeferredRange::Sec(idx_pos));
                suppressed_skewed_btree = true;
            }
            StatsBtreeChoice::PreferSeqScan => suppressed_skewed_btree = true,
            StatsBtreeChoice::Fallback => {}
        }
    }

    // 4. Secondary B-Tree equality lookup on the leading column (skip expression indexes)
    if !suppressed_skewed_btree {
        for idx in schema.indexes.iter().filter(lists_all) {
            if let Some(&first_col) = idx.columns.first() {
                let idx_col = &schema.columns[first_col].name;
                if let Some((_, val_expr)) = eq_preds
                    .iter()
                    .find(|(c, _)| c.eq_ignore_ascii_case(idx_col))
                {
                    return Ok(ScanPlan::IndexScan {
                        table: schema.name.clone(),
                        index_name: idx.name.clone(),
                        index_id: idx.id,
                        key_expr: (*val_expr).clone(),
                        next_keys: Vec::new(),
                    });
                }
            }
        }
    }

    // 4b. The same for an index whose first key is an expression, like `lower(email)`. Partial ones
    // that can find many rows are left to `cheapest_scan`.
    if let Some(w) = where_clause {
        let found = expression_lookups(schema, alias, w, env)
            .filter(|(idx, _)| idx.finds_one_row() || idx.where_clause.is_none())
            .min_by_key(|(idx, _)| !idx.finds_one_row());
        if let Some((_, plan)) = found {
            return Ok(plan);
        }
    }

    // 5. CoW GIN JSONB `@>` and text search `@@` index lookups. When `planning` is available,
    // estimate posting counts with `kv_rough_size` so we pick the rarest GIN predicate and skip
    // non-narrowing ones (`{}`, `[]`, top-level scalars, `!term`).
    if let Some(plan) = plan_gin_scan(
        planning,
        env,
        schema,
        alias,
        where_clause,
        order_by,
        gin_preds,
    )? {
        return Ok(plan);
    }

    // 6. Primary Key / Secondary B-Tree Range Scan (deferred CBO range pick or rule fallback)
    if let Some(pick) = deferred_range_pick {
        match pick {
            DeferredRange::Pk => {
                if let Some(plan) = primary_key_range(schema, &range_preds, prefix_preds) {
                    return Ok(plan);
                }
            }
            DeferredRange::Sec(idx_pos) => {
                let idx = &schema.indexes[idx_pos];
                let cidx = idx.columns[0];
                let idx_col = &schema.columns[cidx].name;
                if let Some((low, high)) =
                    build_range_bounds(idx_col, &range_preds, prefix_preds, not_null_preds)
                {
                    return Ok(ScanPlan::IndexRangeScan {
                        table: schema.name.clone(),
                        index: Some((idx.name.clone(), idx.id, cidx)),
                        eq: Vec::new(),
                        low,
                        high,
                        in_table_order: false,
                        limit_pushdown: None,
                    });
                }
            }
        }
    }
    if !suppressed_skewed_btree
        && let Some(plan) = primary_key_range(schema, &range_preds, prefix_preds)
    {
        return Ok(plan);
    }

    // 7. Secondary B-Tree Range Scan (skip expression indexes)
    if !suppressed_skewed_btree {
        for idx in schema.indexes.iter().filter(lists_all) {
            if idx.columns.len() == 1
                && let Some(&cidx) = idx.columns.first()
                && has_sorted_column_keys(&schema.columns[cidx])
            {
                let idx_col = &schema.columns[cidx].name;
                if let Some((low, high)) =
                    build_range_bounds(idx_col, &range_preds, prefix_preds, &[])
                {
                    return Ok(ScanPlan::IndexRangeScan {
                        table: schema.name.clone(),
                        index: Some((idx.name.clone(), idx.id, cidx)),
                        eq: Vec::new(),
                        low,
                        high,
                        in_table_order: false,
                        limit_pushdown: None,
                    });
                }
            }
        }
    }

    // 7a. Expression B-Tree range / prefix scan (e.g. `lower(email) >= 'a'`, `lower(email) LIKE 'user500%'`).
    if let Some(w) = where_clause
        && let Some((_, plan)) = expression_ranges(schema, alias, w, env)?
            .into_iter()
            .find(|(idx, _)| idx.where_clause.is_none())
    {
        return Ok(plan);
    }

    // 7b. CoW GIN trigram lookup
    if let Some(w) = where_clause {
        for idx in schema.indexes.iter().filter(|i| i.where_clause.is_none()) {
            for &position in &idx.trigram_keys {
                if let Some((op, query)) = find_trigram_query(w, idx, position, schema, alias) {
                    return Ok(ScanPlan::GinTrigramScan {
                        table: schema.name.clone(),
                        index_name: idx.name.clone(),
                        index_id: idx.id,
                        position,
                        op,
                        query_expr: query.clone(),
                    });
                }
            }
        }
    }

    // 8. SeqScan with LIMIT pushdown when there is no WHERE or ORDER BY!
    let limit_pushdown = if where_clause.is_none() && order_by.is_empty() {
        limit_hint
    } else {
        None
    };
    Ok(ScanPlan::SeqScan {
        table: schema.name.clone(),
        limit_pushdown,
    })
}

enum DeferredRange {
    Pk,
    Sec(usize),
}

enum StatsBtreeChoice<'a> {
    PickEq(usize, &'a Expr),
    PickPkRange,
    PickSecRange(usize),
    PreferSeqScan,
    Fallback,
}

#[derive(Clone, Copy)]
enum CandidateKind<'a> {
    PkRange,
    SecEq(usize, &'a Expr),
    SecRange(usize),
}

struct StatsCandidate<'a> {
    kind: CandidateKind<'a>,
    sel: f64,
    cost: f64,
    is_pk: bool,
    is_partial: bool,
    is_unique_full: bool,
    matched_cols: usize,
    ordinal: usize,
}

impl<'a> StatsCandidate<'a> {
    fn is_better_than(&self, other: &Self) -> bool {
        self.cost
            .total_cmp(&other.cost)
            .then_with(|| other.is_pk.cmp(&self.is_pk))
            .then_with(|| other.matched_cols.cmp(&self.matched_cols))
            .then_with(|| other.is_unique_full.cmp(&self.is_unique_full))
            .then_with(|| self.ordinal.cmp(&other.ordinal))
            .is_lt()
    }
}

#[inline(never)]
#[allow(clippy::too_many_arguments)]
fn plan_btree_with_stats<'a>(
    planning: &Planning<'_>,
    schema: &TableSchema,
    alias: Option<&str>,
    filter: &Expr,
    eq_preds: &[(&str, &'a Expr)],
    range_preds: &[(&str, BinaryOp, &'a Expr)],
    prefix_preds: &[(&str, PrefixBound)],
    null_preds: &[&str],
    not_null_preds: &[&str],
    order_by: &[OrderByExpr],
    limit_hint: Option<usize>,
) -> SqlResult<StatsBtreeChoice<'a>> {
    // Skip stats lookup on LIMIT queries when at most one B-Tree index/PK-range can match
    // (the SeqScan cutoff never fires with LIMIT, so there is no choice to arbitrate).
    let needs_stats_choice = if limit_hint.is_some() {
        let mut possible = usize::from(
            schema.has_pk_row_key()
                && schema.primary_key.len() == 1
                && (!range_preds.is_empty() || !prefix_preds.is_empty())
                && {
                    let pk_name = &schema.columns[schema.primary_key[0]].name;
                    range_preds
                        .iter()
                        .any(|(c, _, _)| c.eq_ignore_ascii_case(pk_name))
                        || prefix_preds
                            .iter()
                            .any(|(c, _)| c.eq_ignore_ascii_case(pk_name))
                },
        );
        for idx in &schema.indexes {
            if idx.is_expression_index() || idx.columns.is_empty() {
                continue;
            }
            let first = &schema.columns[idx.columns[0]].name;
            if eq_preds.iter().any(|(c, _)| c.eq_ignore_ascii_case(first))
                || range_preds
                    .iter()
                    .any(|(c, _, _)| c.eq_ignore_ascii_case(first))
                || prefix_preds
                    .iter()
                    .any(|(c, _)| c.eq_ignore_ascii_case(first))
                || not_null_preds.iter().any(|c| c.eq_ignore_ascii_case(first))
            {
                possible += 1;
                if possible >= 2 {
                    break;
                }
            }
        }
        possible >= 2
    } else {
        !schema.indexes.is_empty() || schema.has_pk_row_key()
    };
    if !needs_stats_choice {
        return Ok(StatsBtreeChoice::Fallback);
    }
    let Some(stats) = planning.table_stats(schema.id)? else {
        return Ok(StatsBtreeChoice::Fallback);
    };
    if stats.row_count == 0 {
        return Ok(StatsBtreeChoice::Fallback);
    }
    choose_btree_plan_with_stats(
        planning,
        &stats,
        schema,
        alias,
        filter,
        eq_preds,
        range_preds,
        prefix_preds,
        null_preds,
        not_null_preds,
        order_by,
        limit_hint,
    )
}

#[allow(clippy::too_many_arguments)]
fn choose_btree_plan_with_stats<'a>(
    planning: &Planning<'_>,
    stats: &TableStats,
    schema: &TableSchema,
    alias: Option<&str>,
    filter: &Expr,
    eq_preds: &[(&str, &'a Expr)],
    range_preds: &[(&str, BinaryOp, &'a Expr)],
    prefix_preds: &[(&str, PrefixBound)],
    null_preds: &[&str],
    not_null_preds: &[&str],
    order_by: &[OrderByExpr],
    limit_hint: Option<usize>,
) -> SqlResult<StatsBtreeChoice<'a>> {
    let env = planning.env;
    let rows = stats.row_count as f64;
    let mut best: Option<StatsCandidate<'a>> = None;
    let mut missing_stats = false;
    let mut ordinal = 0usize;
    let mut consider = |cand: StatsCandidate<'a>| {
        if best.as_ref().is_none_or(|cur| cand.is_better_than(cur)) {
            best = Some(cand);
        }
    };

    // Candidate A: Primary Key B-Tree Range Scan (sequential row scan, 4x cheaper per row!).
    if (!range_preds.is_empty() || !prefix_preds.is_empty())
        && let &[pk_idx] = schema.primary_key.as_slice()
        && schema.has_pk_row_key()
        && has_sorted_column_keys(&schema.columns[pk_idx])
        && let Some((low, high)) =
            build_range_bounds(&schema.columns[pk_idx].name, range_preds, prefix_preds, &[])
    {
        if let Some(sel) = stats.estimate_bound_selectivity(schema, pk_idx, &low, &high, env) {
            consider(StatsCandidate {
                kind: CandidateKind::PkRange,
                sel,
                cost: sel * rows / (SCANNED_ROWS_PER_LOOKUP as f64),
                is_pk: true,
                is_partial: false,
                is_unique_full: false,
                matched_cols: 1,
                ordinal,
            });
            ordinal += 1;
        } else {
            missing_stats = true;
        }
    }

    // Candidate B: Eligible non-expression secondary B-Tree indexes (equality or range).
    for (idx_pos, idx) in schema.indexes.iter().enumerate() {
        if idx.is_expression_index()
            || idx.columns.is_empty()
            || !lists_all(idx, schema, alias, Some(filter), env)
        {
            continue;
        }
        let first_col = idx.columns[0];
        let first_name = &schema.columns[first_col].name;

        // 1. Equality on leading column.
        if let Some((_, val_expr)) = eq_preds
            .iter()
            .find(|(c, _)| c.eq_ignore_ascii_case(first_name))
        {
            if idx.finds_one_row() {
                return Ok(StatsBtreeChoice::PickEq(idx_pos, val_expr));
            }
            // Score all matched leading equality/null columns (plus range on next column).
            let mut sel = 1.0f64;
            let mut matched = 0usize;
            let mut any_zero = false;
            let mut all_eq_nonnull = true;
            let mut ok = true;
            for &cidx in &idx.columns {
                let cname = &schema.columns[cidx].name;
                if let Some((_, expr)) =
                    eq_preds.iter().find(|(c, _)| c.eq_ignore_ascii_case(cname))
                {
                    let Some(s) = stats.estimate_eq_expr_selectivity(schema, cidx, expr, env)
                    else {
                        ok = false;
                        break;
                    };
                    if s <= 0.0 {
                        any_zero = true;
                    }
                    sel *= s;
                    matched += 1;
                } else if null_preds.iter().any(|c| c.eq_ignore_ascii_case(cname)) {
                    let Some(s) = stats.estimate_is_null_selectivity(cname, false) else {
                        ok = false;
                        break;
                    };
                    if s <= 0.0 {
                        any_zero = true;
                    }
                    sel *= s;
                    matched += 1;
                    all_eq_nonnull = false;
                } else {
                    if (!range_preds.is_empty()
                        || !prefix_preds.is_empty()
                        || !not_null_preds.is_empty())
                        && has_sorted_column_keys(&schema.columns[cidx])
                        && let Some((lo, hi)) =
                            build_range_bounds(cname, range_preds, prefix_preds, not_null_preds)
                        && let Some(s) =
                            stats.estimate_bound_selectivity(schema, cidx, &lo, &hi, env)
                    {
                        if s <= 0.0 {
                            any_zero = true;
                        }
                        sel *= s;
                        matched += 1;
                        all_eq_nonnull = false;
                    }
                    break;
                }
            }
            if !ok {
                missing_stats = true;
                continue;
            }
            let is_unique_full = idx.unique
                && all_eq_nonnull
                && matched >= idx.columns.len()
                && idx.where_clause.is_none();
            let sel = if is_unique_full {
                (1.0 / rows.max(1.0)).min(1.0)
            } else if any_zero {
                0.0
            } else {
                let floor = (1.0 / rows.max(1.0)).min(1e-6);
                sel.clamp(floor, 1.0)
            };
            consider(StatsCandidate {
                kind: CandidateKind::SecEq(idx_pos, val_expr),
                sel,
                cost: sel * rows,
                is_pk: false,
                is_partial: idx.where_clause.is_some(),
                is_unique_full,
                matched_cols: matched,
                ordinal,
            });
            ordinal += 1;
            continue;
        }

        // 2. Range or `IS NOT NULL` on leading column.
        if (!range_preds.is_empty() || !prefix_preds.is_empty() || !not_null_preds.is_empty())
            && has_sorted_column_keys(&schema.columns[first_col])
            && let Some((low, high)) =
                build_range_bounds(first_name, range_preds, prefix_preds, not_null_preds)
        {
            let is_only_not_null =
                matches!(low, BoundExpr::Unbounded) && matches!(high, BoundExpr::NotNull);
            let Some(sel) = stats.estimate_bound_selectivity(schema, first_col, &low, &high, env)
            else {
                if !is_only_not_null {
                    missing_stats = true;
                }
                continue;
            };
            if is_only_not_null && sel > SEQSCAN_SELECTIVITY_CUTOFF {
                continue;
            }
            consider(StatsCandidate {
                kind: CandidateKind::SecRange(idx_pos),
                sel,
                cost: sel * rows,
                is_pk: false,
                is_partial: idx.where_clause.is_some(),
                is_unique_full: false,
                matched_cols: 1,
                ordinal,
            });
            ordinal += 1;
        }
    }

    let Some(best) = best else {
        return Ok(StatsBtreeChoice::Fallback);
    };
    if missing_stats {
        return Ok(StatsBtreeChoice::Fallback);
    }

    // Skewed Index-vs-SeqScan cutoff for non-LIMIT queries on non-partial secondary indexes.
    if !best.is_pk
        && !best.is_partial
        && !best.is_unique_full
        && limit_hint.is_none()
        && !planning.view.tracks_reads()
        && stats.row_count >= STATS_SEQSCAN_MIN_ROWS
        && best.sel > SEQSCAN_SELECTIVITY_CUTOFF
        && only_needs_row(filter)
    {
        let keeps_order = if order_by.is_empty() {
            false
        } else {
            let plan = match best.kind {
                CandidateKind::SecEq(idx_pos, val_expr) => {
                    let idx = &schema.indexes[idx_pos];
                    Some(ScanPlan::IndexScan {
                        table: schema.name.clone(),
                        index_name: idx.name.clone(),
                        index_id: idx.id,
                        key_expr: val_expr.clone(),
                        next_keys: Vec::new(),
                    })
                }
                CandidateKind::SecRange(idx_pos) => {
                    let idx = &schema.indexes[idx_pos];
                    let cidx = idx.columns[0];
                    build_range_bounds(
                        &schema.columns[cidx].name,
                        range_preds,
                        prefix_preds,
                        not_null_preds,
                    )
                    .map(|(low, high)| ScanPlan::IndexRangeScan {
                        table: schema.name.clone(),
                        index: Some((idx.name.clone(), idx.id, cidx)),
                        eq: Vec::new(),
                        low,
                        high,
                        in_table_order: false,
                        limit_pushdown: None,
                    })
                }
                CandidateKind::PkRange => None,
            };
            match plan {
                Some(p) => plan_ordered_scan(
                    Some(planning),
                    schema,
                    alias,
                    Some(filter),
                    order_by,
                    Some(usize::MAX),
                    &p,
                )?
                .is_some_and(|w| w.is_within_base() && w.is_in_order()),
                None => false,
            }
        };
        if !keeps_order {
            return Ok(StatsBtreeChoice::PreferSeqScan);
        }
    }

    Ok(match best.kind {
        CandidateKind::PkRange => StatsBtreeChoice::PickPkRange,
        CandidateKind::SecEq(idx_pos, val_expr) => StatsBtreeChoice::PickEq(idx_pos, val_expr),
        CandidateKind::SecRange(idx_pos) => StatsBtreeChoice::PickSecRange(idx_pos),
    })
}

/// Prefix bound extracted from a `LIKE`, `ILIKE`, `starts_with`, or `^@` predicate.
#[derive(Debug, Clone)]
pub(crate) enum PrefixBound {
    /// Text prefix bound on a byte-ordered text key.
    Prefix {
        text: String,
        exact: bool,
        /// True iff every row in the B-Tree key range satisfies the original predicate.
        covered: bool,
    },
    /// Pattern evaluated to `NULL`, so the predicate matches no rows.
    Empty,
}

impl PrefixBound {
    fn add_to(&self, low: &mut BoundExpr, high: &mut BoundExpr) {
        match self {
            Self::Empty => {
                low.add(BoundExpr::Empty);
                high.add(BoundExpr::Empty);
            }
            Self::Prefix {
                text, exact: true, ..
            } => {
                let lit = Expr::Literal(Value::Text(text.clone()));
                low.add(BoundExpr::Inclusive(lit.clone()));
                high.add(BoundExpr::Inclusive(lit));
            }
            Self::Prefix {
                text, exact: false, ..
            } => {
                low.add(BoundExpr::Inclusive(Expr::Literal(Value::Text(
                    text.clone(),
                ))));
                high.add(BoundExpr::PrefixEnd(text.clone()));
            }
        }
    }
}

pub(crate) fn build_range_bounds(
    col: &str,
    range_preds: &[(&str, BinaryOp, &Expr)],
    prefix_preds: &[(&str, PrefixBound)],
    not_null: &[&str],
) -> Option<(BoundExpr, BoundExpr)> {
    let mut low = BoundExpr::Unbounded;
    let mut high = BoundExpr::Unbounded;
    let mut found = false;
    for &(c, op, expr) in range_preds {
        if !c.eq_ignore_ascii_case(col) {
            continue;
        }
        found = true;
        match op {
            BinaryOp::Gt => low.add(BoundExpr::Exclusive(expr.clone())),
            BinaryOp::Gte => low.add(BoundExpr::Inclusive(expr.clone())),
            BinaryOp::Lt => high.add(BoundExpr::Exclusive(expr.clone())),
            BinaryOp::Lte => high.add(BoundExpr::Inclusive(expr.clone())),
            _ => {}
        }
    }
    for (c, pb) in prefix_preds {
        if !c.eq_ignore_ascii_case(col) {
            continue;
        }
        found = true;
        pb.add_to(&mut low, &mut high);
    }
    if !found && not_null.iter().any(|c| c.eq_ignore_ascii_case(col)) {
        (found, high) = (true, BoundExpr::NotNull);
    }
    if found { Some((low, high)) } else { None }
}

/// True if `expr` is a constant/param or `__kvist_like_escape(const_or_param, const_or_param)`.
fn is_like_pattern_expr(expr: &Expr) -> bool {
    if is_const_or_param(expr) {
        return true;
    }
    matches!(
        expr,
        Expr::Function {
            name,
            args,
            distinct: false,
            over: None,
            filter: None,
            order_by,
            ..
        } if order_by.is_empty()
            && name == "__kvist_like_escape"
            && args.len() == 2
            && args.iter().all(is_const_or_param)
    )
}

/// Extract a text prefix bound and its target expression from `LIKE`, `ILIKE`, `starts_with`, or `^@`.
///
/// Propagates `NeedsOffload` unchanged; other evaluation errors fall back to `Ok(None)` so they
/// stay on the row-evaluation path (preserving RLS barrier order).
pub(crate) fn eval_prefix_pred<'a>(
    expr: &'a Expr,
    env: &RowEnv<'_>,
) -> SqlResult<Option<(&'a Expr, PrefixBound)>> {
    match expr {
        Expr::Binary {
            left,
            op: op @ (BinaryOp::Like | BinaryOp::ILike),
            right,
        } if is_like_pattern_expr(right) => {
            let val = match eval_expr(right, env) {
                Ok(v) => v,
                Err(e) if e.is_needs_offload() => return Err(e),
                Err(_) => return Ok(None),
            };
            match val {
                Value::Null => Ok(Some((left, PrefixBound::Empty))),
                Value::Text(pat) => {
                    let Some(lp) = crate::like::extract_like_prefix(&pat, *op == BinaryOp::ILike)
                    else {
                        return Ok(None);
                    };
                    Ok(Some((
                        left,
                        PrefixBound::Prefix {
                            text: lp.prefix,
                            exact: lp.is_exact,
                            covered: lp.is_exact || lp.is_prefix_only,
                        },
                    )))
                }
                _ => Ok(None),
            }
        }
        Expr::Function {
            name,
            args,
            distinct: false,
            over: None,
            filter: None,
            order_by,
            ..
        } if order_by.is_empty()
            && name.eq_ignore_ascii_case("starts_with")
            && args.len() == 2
            && is_const_or_param(&args[1]) =>
        {
            let val = match eval_expr(&args[1], env) {
                Ok(v) => v,
                Err(e) if e.is_needs_offload() => return Err(e),
                Err(_) => return Ok(None),
            };
            match val {
                Value::Null => Ok(Some((&args[0], PrefixBound::Empty))),
                Value::Text(p) if !p.is_empty() => Ok(Some((
                    &args[0],
                    PrefixBound::Prefix {
                        text: p,
                        exact: false,
                        covered: true,
                    },
                ))),
                _ => Ok(None),
            }
        }
        _ => Ok(None),
    }
}

/// What a condition tells about the columns of a table: everything that has to hold for a row.
#[derive(Default)]
pub(crate) struct Predicates<'a> {
    /// `=` with a constant.
    pub eq: Vec<(&'a str, &'a Expr)>,
    /// Comparisons with a constant on the right.
    pub range: Vec<(&'a str, BinaryOp, &'a Expr)>,
    /// `LIKE`, `ILIKE`, `starts_with` / `^@` text prefix bounds.
    pub prefix: Vec<(&'a str, PrefixBound)>,
    /// `@>` with a constant.
    pub gin: Vec<(&'a str, &'a Expr)>,
    /// `IS NULL`
    pub null: Vec<&'a str>,
    /// `IS NOT NULL`
    pub not_null: Vec<&'a str>,
}

impl<'a> Predicates<'a> {
    pub fn of(
        expr: &'a Expr,
        schema: &TableSchema,
        alias: Option<&str>,
        env: &RowEnv<'_>,
    ) -> SqlResult<Self> {
        let mut found = Self::default();
        found.add(expr, schema, alias, env)?;
        Ok(found)
    }

    /// Collect `eq`, `range`, `gin`, `null`, and `not_null` without evaluating prefix patterns.
    pub fn of_without_prefixes(expr: &'a Expr, schema: &TableSchema, alias: Option<&str>) -> Self {
        let mut found = Self::default();
        found
            .add_inner(expr, schema, alias, None)
            .expect("infallible without env");
        found
    }

    pub fn add(
        &mut self,
        expr: &'a Expr,
        schema: &TableSchema,
        alias: Option<&str>,
        env: &RowEnv<'_>,
    ) -> SqlResult<()> {
        self.add_inner(expr, schema, alias, Some(env))
    }

    fn add_inner(
        &mut self,
        expr: &'a Expr,
        schema: &TableSchema,
        alias: Option<&str>,
        env: Option<&RowEnv<'_>>,
    ) -> SqlResult<()> {
        match expr {
            Expr::Binary {
                left,
                op: BinaryOp::And,
                right,
            } => {
                self.add_inner(left, schema, alias, env)?;
                self.add_inner(right, schema, alias, env)?;
            }
            Expr::Binary {
                left,
                op: BinaryOp::Eq,
                right,
            } => {
                if let Some(c) = extract_col_for_scan(left, schema, alias)
                    && is_const_or_param(right)
                {
                    self.eq.push((c, right));
                } else if let Some(c) = extract_col_for_scan(right, schema, alias)
                    && is_const_or_param(left)
                {
                    self.eq.push((c, left));
                }
            }
            Expr::Binary {
                left,
                op: op @ (BinaryOp::Gt | BinaryOp::Gte | BinaryOp::Lt | BinaryOp::Lte),
                right,
            } => {
                if let Some(c) = extract_col_for_scan(left, schema, alias)
                    && is_const_or_param(right)
                {
                    self.range.push((c, *op, right));
                } else if let Some(c) = extract_col_for_scan(right, schema, alias)
                    && is_const_or_param(left)
                {
                    let flipped = match op {
                        BinaryOp::Gt => BinaryOp::Lt,
                        BinaryOp::Gte => BinaryOp::Lte,
                        BinaryOp::Lt => BinaryOp::Gt,
                        BinaryOp::Lte => BinaryOp::Gte,
                        _ => *op,
                    };
                    self.range.push((c, flipped, left));
                }
            }
            Expr::Binary {
                left,
                op: BinaryOp::JsonContains,
                right,
            } => {
                if let Some(c) = extract_col_for_scan(left, schema, alias)
                    && is_const_or_param(right)
                {
                    self.gin.push((c, right));
                }
            }
            Expr::Between {
                expr,
                low,
                high,
                negated: false,
            } => {
                if let Some(c) = extract_col_for_scan(expr, schema, alias)
                    && is_const_or_param(low)
                    && is_const_or_param(high)
                {
                    self.range.push((c, BinaryOp::Gte, low));
                    self.range.push((c, BinaryOp::Lte, high));
                }
            }
            Expr::IsNull { expr, negated } => {
                if let Some(c) = null_tested_column(expr, schema, alias)
                    && may_be_null(schema, c)
                {
                    let tests = match negated {
                        true => &mut self.not_null,
                        false => &mut self.null,
                    };
                    tests.push(c);
                }
            }
            _ => {
                if let Some(env) = env
                    && let Some((target, bound)) = eval_prefix_pred(expr, env)?
                    && let Some(c) = extract_col_for_scan(target, schema, alias)
                    && let Some(ci) = schema.col_index(c)
                    && schema.columns[ci].data_type == DataType::Text
                    && schema.columns[ci].type_display.is_none()
                {
                    self.prefix.push((c, bound));
                }
            }
        }
        Ok(())
    }

    /// What `column` has to be, if that is one value or NULL.
    pub fn key_value(&self, column: &str) -> Option<KeyValue> {
        let is_this = |name: &str| name.eq_ignore_ascii_case(column);
        let equal = self.eq.iter().find(|(name, _)| is_this(name));
        match equal {
            Some((_, value)) => Some(KeyValue::Equal((*value).clone())),
            None => (self.null.iter().any(|name| is_this(name))).then_some(KeyValue::Null),
        }
    }
}

/// The column in `column IS NULL`, if its key tells the answer. A row value is NULL if all of its
/// fields are, which has another key.
pub(crate) fn null_tested_column<'a>(
    expr: &'a Expr,
    schema: &TableSchema,
    alias: Option<&str>,
) -> Option<&'a str> {
    let column = extract_col_for_scan(expr, schema, alias)?;
    let data_type = &schema.columns[schema.col_index(column)?].data_type;
    (!matches!(data_type, DataType::Composite(_))).then_some(column)
}

fn may_be_null(schema: &TableSchema, column: &str) -> bool {
    (schema.col_index(column))
        .is_some_and(|c| schema.columns[c].nullable && !schema.primary_key.contains(&c))
}

/// Does `condition` ask for NULLs in a column that cannot have any?
fn wants_missing_nulls(condition: &Expr, schema: &TableSchema, alias: Option<&str>) -> bool {
    let mut conjuncts = Vec::new();
    split_and_conjuncts(condition, &mut conjuncts);
    let mut before = conjuncts.into_iter().take_while(|e| !contains_volatile(e));
    before.any(|e| match e {
        Expr::IsNull {
            expr,
            negated: false,
        } => null_tested_column(expr, schema, alias).is_some_and(|c| !may_be_null(schema, c)),
        _ => false,
    })
}

/// Extract a column name only if `expr` unambiguously refers to this table scan.
pub(crate) fn extract_col_for_scan<'a>(
    expr: &'a Expr,
    schema: &TableSchema,
    alias: Option<&str>,
) -> Option<&'a str> {
    match expr {
        Expr::Identifier(s) => schema.col_index(s).map(|_| s.as_str()),
        Expr::CompoundIdent(parts) => match parts.as_slice() {
            [col] => schema.col_index(col).map(|_| col.as_str()),
            [qual, col] => {
                let matches_qual = match alias {
                    Some(a) => a.eq_ignore_ascii_case(qual),
                    None => schema.name.eq_ignore_ascii_case(qual),
                };
                (matches_qual && schema.col_index(col).is_some()).then_some(col.as_str())
            }
            [sch, tbl, col] => {
                let matches_qual = alias.is_none()
                    && schema.schema.eq_ignore_ascii_case(sch)
                    && schema.name.eq_ignore_ascii_case(tbl);
                (matches_qual && schema.col_index(col).is_some()).then_some(col.as_str())
            }
            _ => None,
        },
        _ => None,
    }
}

/// Is this a float that several values of a column of type `dt` are equal to?
fn is_rounded_constant(constant: &Expr, dt: &DataType, env: &RowEnv<'_>) -> bool {
    use DataType::*;
    matches!(dt, Int2 | Int4 | Oid | Int8 | Numeric)
        // An error is left to the scan.
        && eval_expr(constant, env).is_ok_and(|v| is_rounded(&v, dt))
}

pub(crate) fn is_const_or_param(expr: &Expr) -> bool {
    match expr {
        Expr::Literal(_) | Expr::Param(_) => true,
        Expr::Cast {
            expr,
            is_domain: false,
            ..
        }
        | Expr::Unary { expr, .. } => is_const_or_param(expr),
        _ => false,
    }
}

/// Whether `expr` can be evaluated once, without a row and without the executor.
fn is_same_for_all_rows(expr: &Expr) -> bool {
    match expr {
        Expr::Literal(_) | Expr::Param(_) => true,
        Expr::Cast {
            expr,
            is_domain: false,
            ..
        }
        | Expr::Unary { expr, .. } => is_same_for_all_rows(expr),
        Expr::Binary { left, right, .. } => {
            is_same_for_all_rows(left) && is_same_for_all_rows(right)
        }
        Expr::ArrayLiteral(items) => items.iter().all(is_same_for_all_rows),
        Expr::Function {
            name,
            args,
            over: None,
            filter: None,
            ..
        } => {
            let name = name.to_ascii_lowercase();
            (tsearch::functions::result_type(&name).is_some()
                || matches!(
                    name.as_str(),
                    "coalesce"
                        | "concat"
                        | "lower"
                        | "upper"
                        | "trim"
                        | "btrim"
                        | "replace"
                        | "__kvist_like_escape"
                ))
                && args.iter().all(is_same_for_all_rows)
        }
        _ => false,
    }
}

/// Collect all queries of conditions `indexed @@ query` that must hold for `expr` to be true.
fn collect_text_queries<'a>(
    expr: &'a Expr,
    idx: &IndexSchema,
    schema: &TableSchema,
    alias: Option<&str>,
    out: &mut Vec<&'a Expr>,
) {
    let Expr::Binary { left, op, right } = expr else {
        return;
    };
    match op {
        BinaryOp::And => {
            collect_text_queries(left, idx, schema, alias, out);
            collect_text_queries(right, idx, schema, alias, out);
        }
        BinaryOp::TsMatch => {
            if let Some((_, query)) =
                [(left, right), (right, left)]
                    .into_iter()
                    .find(|(document, query)| {
                        is_index_key(document, idx, 0, schema, alias) && is_same_for_all_rows(query)
                    })
            {
                out.push(query);
            }
        }
        _ => {}
    }
}

fn has_unbound_param(expr: &Expr, num_params: usize) -> bool {
    match expr {
        Expr::Param(n) => *n == 0 || *n > num_params,
        _ => {
            let mut unbound = false;
            for_each_child(expr, &mut |child| {
                unbound = unbound || has_unbound_param(child, num_params);
            });
            unbound
        }
    }
}

/// Choose the lowest-cost GIN JSONB `@>` or text `@@` candidate across all applicable GIN indexes
/// and conjuncts.
fn plan_gin_scan(
    planning: Option<&Planning<'_>>,
    env: &RowEnv<'_>,
    schema: &TableSchema,
    alias: Option<&str>,
    where_clause: Option<&Expr>,
    order_by: &[OrderByExpr],
    gin_preds: &[(&str, &Expr)],
) -> SqlResult<Option<ScanPlan>> {
    enum RawGin<'a> {
        Jsonb(&'a IndexSchema, &'a Expr),
        Text(&'a IndexSchema, &'a Expr),
    }

    let mut raw: Vec<RawGin<'_>> = Vec::new();
    for idx in &schema.indexes {
        if idx.method == IndexMethod::Gin
            && !idx.starts_with_trigrams()
            && !schema.is_text_index(idx)
            && idx.where_clause.is_none()
            && let Some(&first_col) = idx.columns.first()
            && schema.columns[first_col].data_type == DataType::Jsonb
        {
            let idx_col = &schema.columns[first_col].name;
            for (c, needle_expr) in gin_preds {
                if c.eq_ignore_ascii_case(idx_col) {
                    raw.push(RawGin::Jsonb(idx, needle_expr));
                }
            }
        }
    }
    if let Some(w) = where_clause {
        for idx in &schema.indexes {
            if schema.is_text_index(idx) && idx.where_clause.is_none() {
                let mut queries = Vec::new();
                collect_text_queries(w, idx, schema, alias, &mut queries);
                for q in queries {
                    raw.push(RawGin::Text(idx, q));
                }
            }
        }
    }
    if raw.is_empty() {
        return Ok(None);
    }

    let make_jsonb_plan =
        |idx: &IndexSchema,
         needle_expr: &Expr,
         est: Option<GinCost>,
         ranked_tokens: Vec<(u64, String)>,
         prefetched_keys: Option<Vec<Vec<u8>>>| ScanPlan::GinJsonbScan {
            table: schema.name.clone(),
            index_name: idx.name.clone(),
            index_id: idx.id,
            needle_expr: needle_expr.clone(),
            est,
            ranked_tokens,
            prefetched_keys,
        };
    let make_text_plan =
        |idx: &IndexSchema,
         query_expr: &Expr,
         est: Option<GinCost>,
         term_estimates: Vec<TsQueryTermEstimate>,
         prefetched_keys: Option<Vec<Vec<u8>>>| ScanPlan::GinTextScan {
            table: schema.name.clone(),
            index_name: idx.name.clone(),
            index_id: idx.id,
            query_expr: query_expr.clone(),
            est,
            term_estimates,
            prefetched_keys,
        };
    let make_unknown_plan = |cand: &RawGin<'_>| match cand {
        RawGin::Jsonb(idx, needle_expr) => {
            make_jsonb_plan(idx, needle_expr, None, Vec::new(), None)
        }
        RawGin::Text(idx, query_expr) => make_text_plan(idx, query_expr, None, Vec::new(), None),
    };

    let Some(planning) = planning else {
        return Ok(Some(make_unknown_plan(&raw[0])));
    };

    // Decide "small" and `table_rows` strictly from live B-tree state (never from cached
    // `TableStats`, which can be stale at `row_count = 0` after `TRUNCATE` + bulk reload or
    // `< 2,000` after a table or branch grows without `ANALYZE`).
    let allow_small_shortcut = raw.len() == 1
        && order_by.is_empty()
        && !matches!(
            where_clause,
            Some(Expr::Binary {
                op: BinaryOp::And,
                ..
            })
        );
    let cached_table_rows: Cell<Option<u64>> = Cell::new(None);
    let mut table_rows_fn = || -> SqlResult<u64> {
        if let Some(rows) = cached_table_rows.get() {
            return Ok(rows);
        }
        let row_pref = crate::catalog::row_prefix(schema.id);
        let row_end = kvist_store::next_prefix(&row_pref);
        let rows = crate::key_lookup::rough_size(
            planning.view,
            Some(&row_pref),
            row_end.as_deref(),
            crate::key_lookup::FEW_PENDING_WRITES,
        )?;
        cached_table_rows.set(Some(rows));
        Ok(rows)
    };

    let mut empty_plan: Option<ScanPlan> = None;
    let mut best_known: Option<(u64, ScanPlan)> = None;
    let mut first_unknown: Option<ScanPlan> = None;
    for cand in &raw {
        let (est, ranked_tokens, term_estimates, prefetched_keys) = match cand {
            RawGin::Jsonb(idx, needle_expr) => {
                let val =
                    match eval_expr(needle_expr, env).and_then(|v| v.cast_to(&DataType::Jsonb)) {
                        Ok(v) => v,
                        Err(e) if e.is_needs_offload() => return Err(e),
                        Err(_) => {
                            planning.interrupt.check()?;
                            if !has_unbound_param(needle_expr, env.params.len()) {
                                // An invalid constant in any conjunct must raise its error rather
                                // than being masked by an Empty/rare sibling GIN predicate.
                                return Ok(None);
                            }
                            if first_unknown.is_none() {
                                first_unknown = Some(make_unknown_plan(cand));
                            }
                            continue;
                        }
                    };
                match val {
                    Value::Jsonb(j) => {
                        let GinContainsPlan {
                            estimate,
                            ranked_tokens,
                            prefetched_keys,
                        } = gin_estimate_contains_ranked(
                            planning.view,
                            schema.id,
                            idx.id,
                            &j,
                            &mut table_rows_fn,
                            allow_small_shortcut,
                            crate::key_lookup::FEW_PENDING_WRITES,
                        )?;
                        (estimate, ranked_tokens, Vec::new(), prefetched_keys)
                    }
                    _ => (GinEstimate::Empty, Vec::new(), Vec::new(), Some(Vec::new())),
                }
            }
            RawGin::Text(idx, query_expr) => {
                let val =
                    match eval_expr(query_expr, env).and_then(|v| v.cast_to(&DataType::TsQuery)) {
                        Ok(v) => v,
                        Err(e) if e.is_needs_offload() => return Err(e),
                        Err(_) => {
                            planning.interrupt.check()?;
                            if !has_unbound_param(query_expr, env.params.len()) {
                                return Ok(None);
                            }
                            if first_unknown.is_none() {
                                first_unknown = Some(make_unknown_plan(cand));
                            }
                            continue;
                        }
                    };
                match val {
                    Value::TsQuery(q) => {
                        let GinTextPlan {
                            estimate,
                            term_estimates,
                            prefetched_keys,
                        } = gin_estimate_tsquery_ranked(
                            planning.view,
                            schema.id,
                            idx.id,
                            &q,
                            &mut table_rows_fn,
                            allow_small_shortcut,
                            crate::key_lookup::FEW_PENDING_WRITES,
                        )?;
                        (estimate, Vec::new(), term_estimates, prefetched_keys)
                    }
                    _ => (GinEstimate::Empty, Vec::new(), Vec::new(), Some(Vec::new())),
                }
            }
        };
        if matches!(est, GinEstimate::SmallTable) {
            return Ok(Some(match cand {
                RawGin::Jsonb(idx, needle_expr) => {
                    make_jsonb_plan(idx, needle_expr, None, ranked_tokens, None)
                }
                RawGin::Text(idx, query_expr) => {
                    make_text_plan(idx, query_expr, None, Vec::new(), None)
                }
            }));
        }
        let build_plan = |cost: GinCost| match cand {
            RawGin::Jsonb(idx, needle_expr) => {
                make_jsonb_plan(idx, needle_expr, Some(cost), ranked_tokens, prefetched_keys)
            }
            RawGin::Text(idx, query_expr) => {
                make_text_plan(idx, query_expr, Some(cost), term_estimates, prefetched_keys)
            }
        };
        match est {
            GinEstimate::SmallTable => unreachable!("handled above"),
            GinEstimate::FullScan => {
                // Report live full-table cost so `cheapest_scan` replaces non-narrowing GIN
                // predicates (`{}`, `[]`, `!term`) with `SeqScan` or selective B-Tree indexes.
                let rows = table_rows_fn()?;
                let full = GinCost {
                    table_rows: rows,
                    est_rows: rows,
                    cost: rows,
                    exact_postings: false,
                };
                if best_known
                    .as_ref()
                    .is_none_or(|(best, _)| full.cost < *best)
                {
                    best_known = Some((full.cost, build_plan(full)));
                }
            }
            GinEstimate::Empty => {
                if empty_plan.is_none() {
                    let zero = GinCost {
                        table_rows: cached_table_rows.get().unwrap_or(0),
                        est_rows: 0,
                        cost: 0,
                        exact_postings: true,
                    };
                    empty_plan = Some(build_plan(zero));
                }
            }
            GinEstimate::Indexed(c) => {
                if best_known.as_ref().is_none_or(|(best, _)| c.cost < *best) {
                    best_known = Some((c.cost, build_plan(c)));
                }
            }
        }
    }
    Ok(empty_plan
        .or_else(|| best_known.map(|(_, p)| p))
        .or(first_unknown))
}

/// What the expression of `idx` at `position` has to be equal to for `expr` to be true.
fn find_expression_key<'a>(
    expr: &'a Expr,
    idx: &IndexSchema,
    position: usize,
    schema: &TableSchema,
    alias: Option<&str>,
) -> Option<&'a Expr> {
    let Expr::Binary { left, op, right } = expr else {
        return None;
    };
    let find = |e| find_expression_key(e, idx, position, schema, alias);
    match op {
        BinaryOp::And => find(left).or_else(|| find(right)),
        BinaryOp::Eq => [(left, right), (right, left)]
            .into_iter()
            .find(|(key, value)| {
                is_const_or_param(value) && is_index_key(key, idx, position, schema, alias)
            })
            .map(|(_, value)| &**value),
        _ => None,
    }
}

/// The indexes whose first key is an expression that `filter` compares with a constant.
pub(crate) fn expression_lookups<'a>(
    schema: &'a TableSchema,
    alias: Option<&'a str>,
    filter: &'a Expr,
    env: &'a RowEnv<'_>,
) -> impl Iterator<Item = (&'a IndexSchema, ScanPlan)> {
    let indexes = schema.indexes.iter().filter(|i| i.is_expression_index());
    indexes.filter_map(move |idx| {
        let key_type = idx.leading_type(schema)?;
        let key_expr = find_expression_key(filter, idx, 0, schema, alias)?;
        let is_usable = has_one_key_per_value(key_type)
            && !is_rounded_constant(key_expr, key_type, env)
            && has_entries_for_all(idx, schema, alias, Some(filter), env);
        is_usable.then(|| {
            // The others only make the lookup narrower, so leave out what is not one simple key.
            let next_key = |position: usize| {
                let key_type = idx.expression_types.get(position)?.as_ref()?;
                let key = find_expression_key(filter, idx, position, schema, alias)?;
                if !has_one_key_per_value(key_type) || is_rounded_constant(key, key_type, env) {
                    return None;
                }
                let (value, is_exact) = key_bound(eval_expr(key, env).ok()?, key_type).ok()?;
                (is_exact && !value.is_null() && !value.has_other_keys()).then_some(value)
            };
            let plan = ScanPlan::IndexScan {
                table: schema.name.clone(),
                index_name: idx.name.clone(),
                index_id: idx.id,
                key_expr: key_expr.clone(),
                next_keys: (1..idx.key_len()).map_while(next_key).collect(),
            };
            (idx, plan)
        })
    })
}

/// Expression B-Tree indexes whose leading (or post-equality) slot has range or prefix bounds in `filter`.
pub(crate) fn expression_ranges<'a>(
    schema: &'a TableSchema,
    alias: Option<&str>,
    filter: &'a Expr,
    env: &RowEnv<'_>,
) -> SqlResult<Vec<(&'a IndexSchema, ScanPlan)>> {
    if !schema
        .indexes
        .iter()
        .any(|i| i.method == IndexMethod::BTree && i.is_expression_index())
    {
        return Ok(Vec::new());
    }
    let mut out = Vec::new();
    for idx in &schema.indexes {
        if !idx.is_expression_index() || !has_entries_for_all(idx, schema, alias, Some(filter), env)
        {
            continue;
        }
        let Some(slots) = KeySlot::of_index(Some(idx), schema) else {
            continue;
        };
        let mut eq = Vec::new();
        for &slot in &slots {
            let Some(dt) = slot.data_type(schema) else {
                break;
            };
            let Some(kv) = find_slot_key_value(filter, slot, schema, alias) else {
                break;
            };
            let ok = match &kv {
                KeyValue::Equal(val) => {
                    has_one_key_per_value(dt) && crate::key_lookup::has_one_key(val, dt, env)
                }
                KeyValue::Null => true,
            };
            if !ok {
                break;
            }
            eq.push((slot.describe(schema), kv));
        }
        let Some(&next) = slots.get(eq.len()) else {
            continue;
        };
        if let Some((low, high)) =
            build_slot_range_bounds(filter, next, schema, alias, env, !eq.is_empty())?
        {
            out.push((
                idx,
                ScanPlan::IndexRangeScan {
                    table: schema.name.clone(),
                    index: Some((idx.name.clone(), idx.id, eq.len())),
                    eq,
                    low,
                    high,
                    in_table_order: false,
                    limit_pushdown: None,
                },
            ));
        }
    }
    Ok(out)
}

/// A condition that must hold for `expr` to be true and that trigrams help to check: the operator,
/// and what it compares the column or expression at `position` with.
fn find_trigram_query<'a>(
    expr: &'a Expr,
    idx: &IndexSchema,
    position: u8,
    schema: &TableSchema,
    alias: Option<&str>,
) -> Option<(BinaryOp, &'a Expr)> {
    use BinaryOp::*;
    let Expr::Binary { left, op, right } = expr else {
        return None;
    };
    let is_match = |text: &Expr, query: &Expr| {
        is_index_key(text, idx, position.into(), schema, alias) && is_same_for_all_rows(query)
    };
    let query = match op {
        And => {
            return find_trigram_query(left, idx, position, schema, alias)
                .or_else(|| find_trigram_query(right, idx, position, schema, alias));
        }
        Like | ILike | HasSimilarWord | HasStrictSimilarWord => {
            is_match(left, right).then_some(right)
        }
        WordSimilar | StrictWordSimilar => is_match(right, left).then_some(left),
        // `EXPLAIN` does not know the types, but only texts have trigrams.
        Similar | Mod => (is_match(left, right).then_some(right))
            .or_else(|| is_match(right, left).then_some(left)),
        _ => None,
    }?;
    // A pattern like `%a%` says nothing about trigrams.
    let is_useless = matches!((op, &**query), (Like | ILike, Expr::Literal(Value::Text(p)))
        if trgm::index_search(*op, p).is_none());
    (!is_useless).then_some((*op, &**query))
}

/// Whether `expr` is the column or expression at `position` of `idx`.
fn is_index_key(
    expr: &Expr,
    idx: &IndexSchema,
    position: usize,
    schema: &TableSchema,
    alias: Option<&str>,
) -> bool {
    match (idx.expressions.get(position), idx.columns.get(position)) {
        (Some(indexed), _) => {
            let result = idx.expression_types.get(position).and_then(Option::as_ref);
            same_index_expr(expr, indexed, schema, alias) && has_entries_of(indexed, result, schema)
        }
        (None, Some(column)) => extract_col_for_scan(expr, schema, alias)
            .is_some_and(|name| schema.col_index(name) == Some(*column)),
        _ => false,
    }
}

/// Are the entries for `indexed`, which are those of UTC, the ones that this session needs?
/// `result` is the type of the expression.
fn has_entries_of(indexed: &Expr, result: Option<&DataType>, schema: &TableSchema) -> bool {
    time_zone::is_utc()
        || in_table(schema, |env| {
            // Older versions allowed what depends on the time zone.
            !uses_session_zone(indexed, env)
                && !passes_times(indexed, env)
                && !(result.is_some_and(is_time) && !called_functions(indexed).is_empty())
        })
}

/// Whether `expr` means the same table expression as the stored `indexed` expression:
/// same SQL after simplifying column qualifiers and implicit casts, same user functions (including
/// bound function ids when stored), and same literal types.
pub(crate) fn same_index_expr(
    expr: &Expr,
    indexed: &Expr,
    schema: &TableSchema,
    alias: Option<&str>,
) -> bool {
    same_expr(
        simplify_with(expr, schema, alias, false),
        simplify_with(indexed, schema, alias, false),
        schema,
    )
}

/// Like [`same_index_expr`], for partial-index predicates where `expr` comes from a query or
/// `ON CONFLICT` filter processed by `qualify_query_types` (so resolved named casts carry an
/// explicit `"schema.name"`, whereas `indexed` is the stored catalog predicate where `"public."`
/// is omitted).
pub(crate) fn same_partial_index_expr(
    expr: &Expr,
    indexed: &Expr,
    schema: &TableSchema,
    alias: Option<&str>,
) -> bool {
    if has_unqualified_named_cast(expr) {
        return false;
    }
    same_expr(
        simplify_with(expr, schema, alias, true),
        simplify_with(indexed, schema, alias, false),
        schema,
    )
}

/// Returns true if `expr` contains any named cast whose `type_name` lacks a schema qualifier
/// (meaning `qualify_query_types` could not resolve it in `search_path`).
fn has_unqualified_named_cast(expr: &Expr) -> bool {
    let mut found = matches!(
        expr,
        Expr::Cast {
            type_name: Some(tn),
            ..
        } if !tn.contains('.') && !tn.trim_end_matches("[]").eq_ignore_ascii_case("jsonpath")
    );
    if !found {
        for_each_child(expr, &mut |e| {
            found = found || has_unqualified_named_cast(e)
        });
    }
    found
}

fn same_expr(expr: Expr, indexed: Expr, schema: &TableSchema) -> bool {
    // Shown as `...` when there is no SQL for a part of it, which then may differ.
    let sql = |e: &Expr| Some(format_expr_sql(e)).filter(|s| !s.contains("..."));
    // The SQL leaves out the schema `public`, and prints `2` and `2.` the same way.
    let is_same = |expr: &Expr, indexed: &Expr| {
        same_functions(&called_functions(expr), &called_functions(indexed))
            && literal_types(expr) == literal_types(indexed)
            && sql(expr).is_some_and(|s| Some(s) == sql(indexed))
    };
    if is_same(&expr, &indexed) {
        true
    } else if !has_times(&expr) {
        false
    } else {
        // An index has the offset of its times.
        let pinned = in_table(schema, |env| {
            let mut pinned = (expr, indexed);
            let resolve = |e: &mut Expr| drop(crate::typing::resolve(e, env));
            pin_times(&mut pinned.0, resolve).ok()?;
            pin_times(&mut pinned.1, resolve).ok()?;
            Some(pinned)
        });
        pinned.is_some_and(|(expr, indexed)| is_same(&expr, &indexed))
    }
}

/// The names and bound ids of the functions in `expr` that are not built in.
fn called_functions(expr: &Expr) -> Vec<(&str, Option<u32>)> {
    let mut names = match expr {
        Expr::Function {
            name, function_id, ..
        } if !is_builtin(name) => vec![(name.as_str(), *function_id)],
        _ => Vec::new(),
    };
    for_each_child(expr, &mut |e| names.extend(called_functions(e)));
    names
}

fn same_functions(query: &[(&str, Option<u32>)], indexed: &[(&str, Option<u32>)]) -> bool {
    query.len() == indexed.len()
        && query
            .iter()
            .zip(indexed)
            .all(|((qn, qid), (inm, iid))| qn == inm && (iid.is_none() || qid == iid))
}

/// The runtime types of all literals in `expr`, so `2` (int) does not match `2.` (numeric).
fn literal_types(expr: &Expr) -> Vec<(std::mem::Discriminant<Value>, DataType)> {
    let mut types = match expr {
        Expr::Literal(v) => vec![(std::mem::discriminant(v), v.data_type())],
        _ => Vec::new(),
    };
    for_each_child(expr, &mut |e| types.extend(literal_types(e)));
    types
}

/// Whether an index expression always gives a `tsvector`.
pub(crate) fn gives_text_vector(expr: &Expr) -> bool {
    match expr {
        Expr::Function { name, .. } => {
            tsearch::functions::result_type(&name.to_ascii_lowercase()) == Some(DataType::TsVector)
        }
        Expr::Cast { data_type, .. } => *data_type == DataType::TsVector,
        Expr::Binary {
            left,
            op: BinaryOp::Concat,
            right,
        } => gives_text_vector(left) || gives_text_vector(right),
        _ => false,
    }
}

/// Removes differences in spelling between two uses of the same expression: table names, case,
/// enum-order wrappers, implicit casts added by type resolution, and casts of string literals to
/// text (such as `'english'::regconfig`).
fn simplify_with(
    expr: &Expr,
    schema: &TableSchema,
    alias: Option<&str>,
    require_qualified: bool,
) -> Expr {
    if let Some(value) = crate::executor::enum_call_argument(expr) {
        return simplify_with(value, schema, alias, require_qualified);
    }
    if let Some(name) = extract_col_for_scan(expr, schema, alias) {
        return Expr::Identifier(name.to_ascii_lowercase());
    }
    let simplify = |e: &Expr| simplify_with(e, schema, alias, require_qualified);
    match expr {
        Expr::Cast {
            expr: inner,
            implicit: true,
            ..
        } => simplify(inner),
        Expr::Cast {
            expr: inner,
            data_type,
            numeric_precision,
            numeric_scale,
            type_name,
            implicit: false,
            is_domain,
        } => match (&**inner, data_type) {
            (literal @ Expr::Literal(Value::Text(_)), DataType::Text)
                if !*is_domain && numeric_precision.is_none() && type_name.is_none() =>
            {
                literal.clone()
            }
            _ => {
                let type_name = type_name.as_ref().map(|tn| {
                    let base = tn
                        .split_once('.')
                        .filter(|(s, _)| s.eq_ignore_ascii_case("pg_catalog"))
                        .map_or(tn.as_str(), |(_, b)| b);
                    if base.eq_ignore_ascii_case("jsonpath") {
                        "jsonpath".to_string()
                    } else if base.eq_ignore_ascii_case("jsonpath[]") {
                        "jsonpath[]".to_string()
                    } else {
                        tn.clone()
                    }
                });
                Expr::Cast {
                    expr: Box::new(simplify(inner)),
                    data_type: data_type.clone(),
                    numeric_precision: *numeric_precision,
                    numeric_scale: *numeric_scale,
                    type_name,
                    implicit: false,
                    is_domain: *is_domain,
                }
            }
        },
        Expr::Function { name, args, .. }
            if (name == "__kvist_jsonpath" || name == "__kvist_jsonpath_array")
                && let [inner] = args.as_slice() =>
        {
            let is_array = name == "__kvist_jsonpath_array";
            Expr::Cast {
                expr: Box::new(simplify(inner)),
                data_type: if is_array {
                    DataType::Array(Box::new(DataType::Text))
                } else {
                    DataType::Text
                },
                numeric_precision: None,
                numeric_scale: None,
                type_name: Some(if is_array { "jsonpath[]" } else { "jsonpath" }.into()),
                implicit: false,
                is_domain: false,
            }
        }
        Expr::Function { name, args, .. }
            if name == "__kvist_regconfig"
                && let [Expr::Literal(Value::Text(s))] = args.as_slice() =>
        {
            match crate::tsearch::Config::from_name(s) {
                Ok(crate::tsearch::Config::English) => Expr::Literal(Value::Text("english".into())),
                Ok(crate::tsearch::Config::Simple) => Expr::Literal(Value::Text("simple".into())),
                Err(_) => Expr::Literal(Value::Text(s.clone())),
            }
        }
        Expr::Binary { left, op, right } => {
            let (left, right) =
                simplify_enum_comparison(left, *op, right, schema, alias, require_qualified);
            Expr::Binary {
                left: Box::new(left),
                op: *op,
                right: Box::new(right),
            }
        }
        Expr::Unary { op, expr } => Expr::Unary {
            op: *op,
            expr: Box::new(simplify(expr)),
        },
        Expr::IsNull { expr, negated } => Expr::IsNull {
            expr: Box::new(simplify(expr)),
            negated: *negated,
        },
        Expr::Between {
            expr,
            low,
            high,
            negated,
        } => {
            let enum_ty = enum_col_of(expr, schema, alias);
            Expr::Between {
                expr: Box::new(simplify(expr)),
                low: Box::new(simplify_enum_operand(
                    low,
                    enum_ty,
                    schema,
                    alias,
                    require_qualified,
                )),
                high: Box::new(simplify_enum_operand(
                    high,
                    enum_ty,
                    schema,
                    alias,
                    require_qualified,
                )),
                negated: *negated,
            }
        }
        Expr::InList {
            expr,
            list,
            negated,
        } => Expr::InList {
            expr: Box::new(simplify(expr)),
            list: list.iter().map(simplify).collect(),
            negated: *negated,
        },
        Expr::AnyAll {
            expr,
            op,
            all,
            right,
        } => Expr::AnyAll {
            expr: Box::new(simplify(expr)),
            op: *op,
            all: *all,
            right: Box::new(simplify(right)),
        },
        Expr::ArrayLiteral(items) => Expr::ArrayLiteral(items.iter().map(simplify).collect()),
        Expr::Subscript { expr, index } => Expr::Subscript {
            expr: Box::new(simplify(expr)),
            index: Box::new(simplify(index)),
        },
        Expr::Case {
            operand,
            when_then,
            else_expr,
        } => Expr::Case {
            operand: operand.as_deref().map(|e| Box::new(simplify(e))),
            when_then: when_then
                .iter()
                .map(|(w, t)| (simplify(w), simplify(t)))
                .collect(),
            else_expr: else_expr.as_deref().map(|e| Box::new(simplify(e))),
        },
        Expr::Function {
            name,
            function_id,
            args,
            distinct: false,
            over: None,
            filter: None,
            order_by,
        } if order_by.is_empty() => Expr::Function {
            name: name.to_ascii_lowercase(),
            function_id: *function_id,
            args: args.iter().map(simplify).collect(),
            distinct: false,
            over: None,
            filter: None,
            order_by: Vec::new(),
        },
        _ => expr.clone(),
    }
}

fn enum_col_of<'a>(expr: &Expr, schema: &'a TableSchema, alias: Option<&str>) -> Option<&'a str> {
    let inner = crate::executor::enum_call_argument(expr).unwrap_or(expr);
    let name = extract_col_for_scan(inner, schema, alias)?;
    let col = &schema.columns[schema.col_index(name)?];
    crate::partial_index::enum_column_type(col)
}

fn simplify_enum_operand(
    expr: &Expr,
    enum_ty: Option<&str>,
    schema: &TableSchema,
    alias: Option<&str>,
    require_qualified: bool,
) -> Expr {
    let inner = crate::executor::enum_call_argument(expr).unwrap_or(expr);
    if let Some(col_enum) = enum_ty
        && let Expr::Cast {
            expr: lit,
            data_type: DataType::Text,
            numeric_precision: None,
            numeric_scale: None,
            type_name: Some(tn),
            is_domain: false,
            ..
        } = inner
        && matches!(**lit, Expr::Literal(Value::Text(_)))
        && crate::partial_index::matches_enum_cast(tn, col_enum, require_qualified)
    {
        return (**lit).clone();
    }
    simplify_with(expr, schema, alias, require_qualified)
}

fn simplify_enum_comparison(
    left: &Expr,
    op: BinaryOp,
    right: &Expr,
    schema: &TableSchema,
    alias: Option<&str>,
    require_qualified: bool,
) -> (Expr, Expr) {
    if !matches!(
        op,
        BinaryOp::Eq | BinaryOp::Neq | BinaryOp::Lt | BinaryOp::Lte | BinaryOp::Gt | BinaryOp::Gte
    ) {
        return (
            simplify_with(left, schema, alias, require_qualified),
            simplify_with(right, schema, alias, require_qualified),
        );
    }
    let left_enum = enum_col_of(left, schema, alias);
    let right_enum = enum_col_of(right, schema, alias);
    (
        simplify_enum_operand(left, right_enum, schema, alias, require_qualified),
        simplify_enum_operand(right, left_enum, schema, alias, require_qualified),
    )
}

/// How many views inside each other `EXPLAIN` shows.
const MAX_DEPTH: usize = 16;

/// What `EXPLAIN` needs to know about tables.
pub struct ExplainTables<'a> {
    pub find: &'a dyn Fn(&str) -> Option<TableSchema>,
    /// The `WHERE` that a scan of a table gets, which goes by a name (including any active RLS).
    pub condition: &'a ExplainConditionFn<'a>,
    /// `ORDER BY` resolved against the table (casts and search_path-qualified functions).
    pub order_by: &'a ExplainOrderByFn<'a>,
    /// The plan of a query that computes its aggregates while it reads a table.
    pub aggregate: &'a dyn Fn(&SelectStmt) -> SqlResult<Option<String>>,
    /// How a query with this order and limit reads its first table, if it joins only the first rows.
    #[allow(clippy::type_complexity)]
    pub first_of_join:
        &'a dyn Fn(&SelectStmt, &[OrderByExpr], Option<usize>) -> SqlResult<Option<String>>,
    /// The `SELECT` and the order that run in place of these.
    pub merge: &'a MergeFn<'a>,
    /// The query that runs for the first item in `FROM`, if that is a view or subquery.
    pub inside: &'a dyn Fn(&SelectStmt) -> SqlResult<Option<Query>>,
    /// How many of those queries the current one is inside of.
    pub depth: Cell<usize>,
}

pub type ExplainConditionFn<'a> =
    dyn Fn(&TableSchema, &str, Option<&Expr>) -> SqlResult<Option<Expr>> + 'a;

pub type ExplainOrderByFn<'a> =
    dyn Fn(&TableSchema, &str, &[OrderByExpr]) -> SqlResult<Vec<OrderByExpr>> + 'a;

pub type MergeFn<'a> = dyn Fn(
        &SelectStmt,
        &[OrderByExpr],
        Option<usize>,
    ) -> SqlResult<Option<(SelectStmt, Vec<OrderByExpr>)>>
    + 'a;

/// Produce human-readable EXPLAIN lines for a query.
pub fn format_explain_query(
    query: &Query,
    tables: &ExplainTables<'_>,
    planning: &Planning<'_>,
) -> SqlResult<Vec<String>> {
    let mut lines = Vec::new();
    if let Some(lim) = &query.limit {
        lines.push(format!("Limit (expr={lim:?})"));
    }
    if !query.order_by.is_empty() {
        lines.push(format!("Sort (keys={})", query.order_by.len()));
    }
    let number = |e: &Expr| match e {
        Expr::Literal(crate::types::Value::Int64(n)) => usize::try_from(*n).ok(),
        _ => None,
    };
    let wanted = (query.limit.as_ref().and_then(number))
        .and_then(|n| Some(n.saturating_add(query.offset.as_ref().map_or(Some(0), number)?)));
    match &query.body {
        SetExpr::Select(sel) => {
            let (order_by, limit) = explain_hints(&query.body, &query.order_by, wanted);
            // A `WITH` query can have the name of a view.
            let merged = match query.with.is_empty() {
                true => (tables.merge)(sel, &order_by, limit)?,
                false => None,
            };
            let (sel, order_by) = match &merged {
                Some((sel, order_by)) => (sel, order_by.clone()),
                None => (&**sel, order_by),
            };
            format_explain_select(
                sel,
                (order_by, limit),
                query.with.is_empty(),
                tables,
                planning,
                &mut lines,
                1,
            )?;
        }
        SetExpr::Query(q) => {
            for line in format_explain_query(q, tables, planning)? {
                lines.push(format!("  {line}"));
            }
        }
        SetExpr::Union { all, .. } => {
            lines.push(format!("  Union (all={all})"));
        }
        SetExpr::Intersect { all, .. } => {
            lines.push(format!("  Intersect (all={all})"));
        }
        SetExpr::Except { all, .. } => {
            lines.push(format!("  Except (all={all})"));
        }
        SetExpr::Values(rows) => {
            lines.push(format!("  ValuesScan (rows={})", rows.len()));
        }
    }
    Ok(lines)
}

fn format_explain_select(
    sel: &SelectStmt,
    (order_by, lim_hint): (Vec<OrderByExpr>, Option<usize>),
    follow: bool,
    tables: &ExplainTables<'_>,
    planning: &Planning<'_>,
    lines: &mut Vec<String>,
    indent: usize,
) -> SqlResult<()> {
    let pad = "  ".repeat(indent);
    if !sel.group_by.is_empty() {
        lines.push(format!(
            "{pad}VectorizedHashAggregate (chunk=1024, groups={})",
            sel.group_by.len()
        ));
    }
    for j in &sel.joins {
        let mode = if j.on.as_ref().is_some_and(|e| {
            matches!(
                e,
                Expr::Binary {
                    op: BinaryOp::Eq,
                    ..
                }
            )
        }) {
            "VectorizedHashJoin (chunk=1024)"
        } else {
            "NestedLoopJoin"
        };
        lines.push(format!("{pad}{mode} ({:?})", j.join_type));
    }
    if sel.where_clause.is_some() {
        lines.push(format!("{pad}Filter"));
    }
    let inside = match follow && tables.depth.get() < MAX_DEPTH {
        true => (tables.inside)(sel)?,
        false => None,
    };
    if let Some(query) = inside {
        let name = match &sel.from[0] {
            TableFactor::Table { name, alias, .. } => alias.as_ref().or(Some(name)),
            TableFactor::Subquery { alias, .. } => alias.as_ref(),
            _ => None,
        };
        let name = name.map_or("anon", String::as_str);
        lines.push(format!("{pad}  -> SubqueryScan ({name})"));
        tables.depth.set(tables.depth.get() + 1);
        let inner = format_explain_query(&query, tables, planning);
        tables.depth.set(tables.depth.get() - 1);
        lines.extend(inner?.iter().map(|line| format!("{pad}    {line}")));
        return Ok(());
    }
    for tf in &sel.from {
        match tf {
            TableFactor::Table {
                name, alias, as_of, ..
            } => {
                let mut desc = if let Some(plan) = (tables.aggregate)(sel)? {
                    plan
                } else if let Some(desc) = (tables.first_of_join)(sel, &order_by, lim_hint)? {
                    desc
                } else if let Some(schema) = (tables.find)(name) {
                    let alias = alias.as_deref();
                    let of_joins = on_one_table(sel).into_iter().cloned();
                    let wc = of_joins.fold(sel.where_clause.clone(), and);
                    let wc = (tables.condition)(&schema, alias.unwrap_or(name), wc.as_ref())?;
                    let wc = wc.as_ref();
                    let order_by = (tables.order_by)(&schema, alias.unwrap_or(name), &order_by)?;
                    let lim_hint = lim_hint.filter(|_| sel.joins.is_empty());
                    let scan_planning = Planning {
                        stats: if as_of.is_some() {
                            None
                        } else {
                            planning.stats
                        },
                        ..*planning
                    };
                    let base =
                        plan_table_scan(&scan_planning, &schema, alias, wc, &order_by, lim_hint)?;
                    let mut out = plan_ordered_scan(
                        Some(&scan_planning),
                        &schema,
                        alias,
                        wc,
                        &order_by,
                        lim_hint,
                        &base,
                    )?
                    .map_or_else(|| base.describe(), |scan| scan.describe());
                    if as_of.is_none()
                        && !matches!(base, ScanPlan::NoRows { .. })
                        && let Some(stats) = scan_planning.table_stats(schema.id)?
                        && stats.row_count > 0
                    {
                        let sel_frac = match wc {
                            Some(expr) => stats.estimate_conjuncts_selectivity(
                                &schema,
                                alias,
                                &[expr],
                                scan_planning.env,
                            ),
                            None => 1.0,
                        };
                        let mut est = stats.estimate_rows(sel_frac).round() as u64;
                        if let Some(lim) = lim_hint {
                            est = est.min(lim as u64);
                        }
                        out.push_str(&format!(" [est_rows={est}]"));
                    }
                    out
                } else {
                    format!("VirtualScan on {name}")
                };
                if let Some(t) = as_of {
                    desc.push_str(&format!(" AS OF '{t}'"));
                }
                lines.push(format!("{pad}  -> {desc}"));
            }
            TableFactor::Subquery { alias, .. } => {
                lines.push(format!(
                    "{pad}  -> SubqueryScan ({})",
                    alias.as_deref().unwrap_or("anon")
                ));
            }
            TableFactor::GenerateSeries { alias, .. } => {
                lines.push(format!(
                    "{pad}  -> GenerateSeries ({})",
                    alias.as_deref().unwrap_or("generate_series")
                ));
            }
            TableFactor::Unnest { alias, .. } => {
                lines.push(format!(
                    "{pad}  -> Unnest ({})",
                    alias.as_deref().unwrap_or("unnest")
                ));
            }
        }
    }
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::ast::{SetExpr, Statement};
    use crate::parser::parse_one;
    use crate::{Session, catalog::load_table};
    use kvist_store::{KvistStore, SimIo, StoreConfig, SystemClock};
    use std::sync::Arc;

    #[test]
    fn gin_indexes_that_were_left_empty_are_not_used() {
        let store = KvistStore::open_with_io(
            Arc::new(SimIo::new()),
            Arc::new(SimIo::new()),
            Arc::new(SystemClock),
            StoreConfig::default(),
        )
        .unwrap();
        let sql = "CREATE TABLE t (id INT PRIMARY KEY, body TEXT);
            CREATE INDEX ON t USING gin (to_tsvector('english', body))";
        Session::new(store.clone(), "main")
            .execute_sql(sql)
            .unwrap();
        let snapshot = store.read_branch("main").unwrap();
        let mut table = load_table(&snapshot, "t").unwrap().unwrap();
        let sql = "SELECT id FROM t WHERE to_tsvector('english', body) @@ 'fox'::tsquery";
        let Statement::Query(query) = parse_one(sql).unwrap() else {
            panic!("not a query")
        };
        let SetExpr::Select(select) = &query.body else {
            panic!("not a SELECT")
        };
        let filter = select.where_clause.as_ref();
        let env = RowEnv::empty(&[], "main");
        let plan = |table: &TableSchema| plan_by_rules(&env, table, None, filter, &[], None);
        assert!(matches!(plan(&table), ScanPlan::GinTextScan { .. }));
        // Schemas of older versions do not have the flag.
        table.indexes[0].text_expression = false;
        assert!(matches!(plan(&table), ScanPlan::SeqScan { .. }));
    }
}
