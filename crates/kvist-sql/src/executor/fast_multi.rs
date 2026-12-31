//! Compiled fast-path execution for short single-table reads that bypass full SQL planning:
//! - Full-key equality on a plain, non-partial, non-deferrable B-Tree index (unique or non-unique
//!   with `LIMIT`), with optional `ORDER BY` satisfied by the index and `LIMIT`/`OFFSET`.
//! - Leading-key equality on a plain B-Tree index with `ORDER BY` on the exact following index
//!   columns (all ascending or all descending, matching index `NULLS` order) and `LIMIT`/`OFFSET`,
//!   reversing `DESC` tie groups to match the general executor's ascending row-key tie order.
//! - Single-column primary-key `IN (list)` and `= ANY($1)` / `= ANY(ARRAY[...])` lookups with
//!   deduplicated keys in exact ascending (or `ORDER BY pk DESC` descending) row-key order.
//!
//! Every row is decoded through [`RowDecoder`], every index entry is re-checked against the live
//! row's indexed columns (to ignore stale or deleted index entries), and any unusual session
//! state, type coercion, NULL/negative limit, >128-row bound, or oversized tie group falls back
//! cleanly (`Ok(None)`) to the general SQL executor.

use kvist_store::next_prefix;

use super::*;
use crate::ast::{
    BinaryOp, Expr, IndexMethod, OrderByExpr, Query, SelectItem, SetExpr, Statement, TableFactor,
    UnaryOp,
};
use crate::catalog::{
    ColumnInfo, IndexSchema, PREFIX_IDX, RowDecoder, TableSchema, encode_index_lookup_prefix,
    encode_row_key_i64_stack, index_entry_row_key, row_prefix,
};
use crate::error::{SqlError, SqlResult};
use crate::types::{DataType, Value, encode_sort_key, sort_key_value_len};

/// Maximum expected output/key count handled on the fast path (`offset + limit` or deduped keys).
const MAX_FAST_ROWS: usize = 128;
/// Maximum raw index entries scanned before bailing out to the general executor (guards against
/// heavy stale-entry accumulation).
const MAX_INDEX_SCAN_ENTRIES: usize = 256;
/// Maximum entries buffered in a single `DESC` tie group before switching to a bounded forward
/// scan of that tie group's exact key prefix.
const MAX_TIE_GROUP: usize = 64;
/// Maximum syntactic items accepted in `IN (...)` or `ARRAY[...]` lists.
const MAX_IN_LIST_ITEMS: usize = 256;
/// Inline stack buffer width for decoded/projected `Value` slices.
const STACK_COLS: usize = 16;

/// Stack-backed byte slot that avoids heap allocation for keys up to 64 bytes.
struct SmallBytes {
    stack: [u8; 64],
    stack_len: usize,
    heap: Vec<u8>,
}

impl SmallBytes {
    #[inline]
    fn new() -> Self {
        Self {
            stack: [0u8; 64],
            stack_len: 0,
            heap: Vec::new(),
        }
    }

    #[inline]
    fn clear(&mut self) {
        self.stack_len = 0;
        self.heap.clear();
    }

    #[inline]
    fn is_empty(&self) -> bool {
        self.stack_len == 0 && self.heap.is_empty()
    }

    #[inline]
    fn set(&mut self, bytes: &[u8]) {
        if bytes.len() <= self.stack.len() {
            self.heap.clear();
            self.stack[..bytes.len()].copy_from_slice(bytes);
            self.stack_len = bytes.len();
        } else {
            self.stack_len = 0;
            self.heap.clear();
            self.heap.extend_from_slice(bytes);
        }
    }

    #[inline]
    fn set_prefixed(&mut self, prefix: &[u8], suffix: &[u8]) {
        let total = prefix.len() + suffix.len();
        if total <= self.stack.len() {
            self.heap.clear();
            self.stack[..prefix.len()].copy_from_slice(prefix);
            self.stack[prefix.len()..total].copy_from_slice(suffix);
            self.stack_len = total;
        } else {
            self.stack_len = 0;
            self.heap.clear();
            self.heap.extend_from_slice(prefix);
            self.heap.extend_from_slice(suffix);
        }
    }

    #[inline]
    fn as_slice(&self) -> &[u8] {
        if self.stack_len > 0 {
            &self.stack[..self.stack_len]
        } else {
            &self.heap
        }
    }
}

#[inline]
fn split_order_and_row_key(
    entry_key: &[u8],
    order_offset: usize,
    order_col_count: usize,
) -> SqlResult<(&[u8], &[u8])> {
    let mut pos = order_offset;
    for _ in 0..order_col_count {
        let rest = entry_key
            .get(pos..)
            .ok_or_else(|| SqlError::internal("corrupt index entry"))?;
        let len =
            sort_key_value_len(rest).ok_or_else(|| SqlError::internal("corrupt index entry"))?;
        pos += len;
    }
    if pos >= entry_key.len() {
        return Err(SqlError::internal("corrupt index entry"));
    }
    Ok((&entry_key[order_offset..pos], &entry_key[pos..]))
}

#[inline]
fn live_order_matches(
    row: &[Value],
    order_cols: &[usize],
    expected_bytes: &[u8],
    scratch: &mut Vec<u8>,
) -> bool {
    if let &[ci] = order_cols {
        match &row[ci] {
            Value::Null => return expected_bytes == [0xFF],
            Value::Bool(b) => return expected_bytes == [0x01, u8::from(*b)],
            Value::Int64(i) => {
                let mut buf = [0u8; 9];
                buf[0] = 0x02;
                buf[1..9].copy_from_slice(&((*i as u64) ^ (1u64 << 63)).to_be_bytes());
                return expected_bytes == buf;
            }
            Value::Timestamp(us) | Value::LocalTimestamp(us) => {
                let mut buf = [0u8; 9];
                buf[0] = 0x08;
                buf[1..9].copy_from_slice(&((*us as u64) ^ (1u64 << 63)).to_be_bytes());
                return expected_bytes == buf;
            }
            Value::Date(d) => {
                let mut buf = [0u8; 5];
                buf[0] = 0x07;
                buf[1..5].copy_from_slice(&((*d as u32) ^ (1u32 << 31)).to_be_bytes());
                return expected_bytes == buf;
            }
            Value::Uuid(u) => {
                let mut buf = [0u8; 17];
                buf[0] = 0x06;
                buf[1..17].copy_from_slice(u.as_bytes());
                return expected_bytes == buf;
            }
            _ => {}
        }
    }
    scratch.clear();
    for &ci in order_cols {
        encode_sort_key(std::slice::from_ref(&row[ci]), scratch);
    }
    scratch.as_slice() == expected_bytes
}

#[allow(clippy::large_enum_variant)]
enum ValueBuf {
    Stack([Value; STACK_COLS], usize),
    Heap(Vec<Value>),
}

impl ValueBuf {
    #[inline]
    fn new(len: usize) -> Self {
        if len <= STACK_COLS {
            Self::Stack([const { Value::Null }; STACK_COLS], len)
        } else {
            Self::Heap(vec![Value::Null; len])
        }
    }

    #[inline]
    fn as_slice(&self) -> &[Value] {
        match self {
            Self::Stack(arr, len) => &arr[..*len],
            Self::Heap(v) => v,
        }
    }

    #[inline]
    fn as_mut_slice(&mut self) -> &mut [Value] {
        match self {
            Self::Stack(arr, len) => &mut arr[..*len],
            Self::Heap(v) => v,
        }
    }
}

enum BoundValues {
    One([Value; 1]),
    Many(Vec<Value>),
}

impl BoundValues {
    #[inline]
    fn as_slice(&self) -> &[Value] {
        match self {
            Self::One(v) => v,
            Self::Many(v) => v,
        }
    }
}

#[inline]
fn next_prefix_fixed<const N: usize>(start: &[u8; N]) -> Option<([u8; N], usize)> {
    let mut end = *start;
    for i in (0..N).rev() {
        if end[i] < 0xFF {
            end[i] += 1;
            return Some((end, i + 1));
        }
    }
    None
}

#[inline]
fn encode_index_i64_stack(table_id: u32, index_id: u32, val: i64) -> [u8; 18] {
    let mut k = [0u8; 18];
    k[0] = PREFIX_IDX;
    k[1..5].copy_from_slice(&table_id.to_be_bytes());
    k[5..9].copy_from_slice(&index_id.to_be_bytes());
    k[9] = 0x02;
    let u = (val as u64) ^ (1u64 << 63);
    k[10..18].copy_from_slice(&u.to_be_bytes());
    k
}

/// Bound parameter view that avoids allocating `Vec<Value>` when `kvist-wire` decoded all
/// parameters into its stack `fast_i64_params` buffer.
#[derive(Clone, Copy)]
pub enum FastParams<'a> {
    Ints(&'a [Option<i64>]),
    Values(&'a [Value]),
}

impl<'a> FastParams<'a> {
    #[inline]
    fn len(self) -> usize {
        match self {
            Self::Ints(s) => s.len(),
            Self::Values(s) => s.len(),
        }
    }

    /// `Some(None)` is SQL `NULL`; `None` means out of bounds or not an integer.
    #[inline]
    fn get_int(self, idx: usize) -> Option<Option<i64>> {
        if idx >= self.len() {
            return None;
        }
        match self {
            Self::Ints(s) => s.get(idx).copied(),
            Self::Values(s) => match s.get(idx)? {
                Value::Int64(n) => Some(Some(*n)),
                Value::Null => Some(None),
                _ => None,
            },
        }
    }

    #[inline]
    fn get_value(self, idx: usize) -> Option<&'a Value> {
        match self {
            Self::Ints(_) => None,
            Self::Values(s) => s.get(idx),
        }
    }
}

fn normalized_role(session: &Session) -> Option<&str> {
    session
        .setting("role")
        .filter(|r| !r.is_empty() && !r.eq_ignore_ascii_case("none"))
}

/// Scope that invalidates a compiled [`FastMultiPlan`].
struct MultiPlanScope {
    catalog_ver: u64,
    branch: String,
    branch_id: Option<u64>,
    database: String,
    search_path: Option<String>,
    role: Option<String>,
    param_types: Vec<Option<DataType>>,
}

impl MultiPlanScope {
    fn capture(session: &Session) -> Option<(u64, Option<u64>)> {
        if session.has_staged_ddl()
            || session.is_historical_read()
            || !session.pending_settings.borrow().is_empty()
            || session.fork.borrow().is_some()
        {
            return None;
        }
        Some((session.visible_catalog_version(), session.branch_id()))
    }

    fn from_captured(
        session: &Session,
        catalog_ver: u64,
        branch_id: Option<u64>,
        param_types: &[Option<DataType>],
    ) -> Self {
        Self {
            catalog_ver,
            branch: session.branch().to_string(),
            branch_id,
            database: session.database().to_string(),
            search_path: session.setting("search_path").map(str::to_string),
            role: normalized_role(session).map(str::to_string),
            param_types: param_types.to_vec(),
        }
    }

    fn matches(&self, session: &Session, param_types: &[Option<DataType>]) -> bool {
        self.catalog_ver == session.visible_catalog_version()
            && self.branch_id == session.branch_id()
            && self.branch == session.branch()
            && self.database == session.database()
            && self.search_path.as_deref() == session.setting("search_path")
            && self.param_types.as_slice() == param_types
            && session.pending_settings.borrow().is_empty()
            && session.fork.borrow().is_none()
            && self.role.as_deref() == normalized_role(session)
            && !session.has_staged_ddl()
            && !session.is_historical_read()
    }
}

/// Column types with a single exact sort-key encoding, no legacy float/numeric odd keys, and no
/// enum/collation/timezone ambiguity.
#[derive(Clone, Copy, PartialEq, Eq)]
enum FastKeyType {
    Int,
    Uuid,
    Text,
    Timestamptz,
    Bool,
    Date,
}

impl FastKeyType {
    fn of(col: &ColumnDef) -> Option<Self> {
        match &col.data_type {
            DataType::Int2 | DataType::Int4 | DataType::Int8 => Some(Self::Int),
            DataType::Uuid => Some(Self::Uuid),
            // Exclude enums and bpchar (`type_display.is_some()`): invalid enum labels must raise
            // `22P02` and `char(n)` has trailing-space comparison rules.
            DataType::Text if col.type_display.is_none() => Some(Self::Text),
            DataType::Timestamptz => Some(Self::Timestamptz),
            DataType::Bool => Some(Self::Bool),
            DataType::Date => Some(Self::Date),
            _ => None,
        }
    }
}

#[derive(Clone, Copy)]
enum IntArg {
    Param(usize),
    Literal(i64),
}

impl IntArg {
    fn of(expr: &Expr) -> Option<Self> {
        match expr {
            Expr::Param(n) if *n >= 1 => Some(Self::Param(*n - 1)),
            Expr::Literal(Value::Int64(v)) => Some(Self::Literal(*v)),
            Expr::Unary {
                op: UnaryOp::Neg,
                expr,
            } => match expr.as_ref() {
                Expr::Literal(Value::Int64(v)) => v.checked_neg().map(Self::Literal),
                _ => None,
            },
            _ => None,
        }
    }

    fn eval_opt(self, params: FastParams<'_>) -> Option<Option<i64>> {
        match self {
            Self::Param(i) => params.get_int(i),
            Self::Literal(v) => Some(Some(v)),
        }
    }
}

#[derive(Clone, Copy)]
enum LimitArg {
    None,
    Null,
    Int(IntArg),
}

impl LimitArg {
    fn of(expr: Option<&Expr>) -> Option<Self> {
        match expr {
            None => Some(Self::None),
            Some(Expr::Literal(Value::Null)) => Some(Self::Null),
            Some(e) => IntArg::of(e).map(Self::Int),
        }
    }

    /// `None` means fall back (negative or non-integer). `Some(None)` means unbounded / 0 offset.
    fn eval(self, params: FastParams<'_>) -> Option<Option<u64>> {
        match self {
            Self::None | Self::Null => Some(None),
            Self::Int(arg) => match arg.eval_opt(params)? {
                None => Some(None),
                Some(n) if n >= 0 => Some(Some(n as u64)),
                Some(_) => None,
            },
        }
    }
}

#[derive(Clone)]
enum FastKeyArg {
    Int {
        arg: IntArg,
        /// Optional narrowing range if unwrapped from `::int2` or `::int4` cast.
        cast_range: Option<(i64, i64)>,
    },
    UuidParam(usize),
    UuidLit(uuid::Uuid),
    TextParam(usize),
    TextLit(String),
    TsParam(usize),
    TsLit(i64),
    BoolParam(usize),
    BoolLit(bool),
    DateParam(usize),
    DateLit(i32),
}

fn int_cast_range(dt: &DataType) -> Option<Option<(i64, i64)>> {
    match dt {
        DataType::Int2 => Some(Some((i16::MIN as i64, i16::MAX as i64))),
        DataType::Int4 => Some(Some((i32::MIN as i64, i32::MAX as i64))),
        DataType::Int8 => Some(None),
        _ => None,
    }
}

fn narrow_range(a: Option<(i64, i64)>, b: Option<(i64, i64)>) -> Option<(i64, i64)> {
    match (a, b) {
        (None, x) | (x, None) => x,
        (Some((lo1, hi1)), Some((lo2, hi2))) => Some((lo1.max(lo2), hi1.min(hi2))),
    }
}

impl FastKeyArg {
    fn of(expr: &Expr, ty: FastKeyType) -> Option<Self> {
        match ty {
            FastKeyType::Int => Self::of_int(expr, None),
            FastKeyType::Uuid => match expr {
                Expr::Param(n) if *n >= 1 => Some(Self::UuidParam(*n - 1)),
                Expr::Literal(Value::Uuid(u)) => Some(Self::UuidLit(*u)),
                Expr::Literal(Value::Text(s)) => uuid::Uuid::parse_str(s).ok().map(Self::UuidLit),
                Expr::Cast {
                    expr,
                    data_type: DataType::Uuid,
                    type_name: None,
                    ..
                } => Self::of(expr, FastKeyType::Uuid),
                _ => None,
            },
            FastKeyType::Text => match expr {
                Expr::Param(n) if *n >= 1 => Some(Self::TextParam(*n - 1)),
                Expr::Literal(Value::Text(s)) => Some(Self::TextLit(s.clone())),
                Expr::Cast {
                    expr,
                    data_type: DataType::Text,
                    type_name: None,
                    numeric_precision: None,
                    ..
                } => Self::of(expr, FastKeyType::Text),
                _ => None,
            },
            FastKeyType::Timestamptz => match expr {
                Expr::Param(n) if *n >= 1 => Some(Self::TsParam(*n - 1)),
                Expr::Literal(Value::Timestamp(us)) => Some(Self::TsLit(*us)),
                Expr::Cast {
                    expr,
                    data_type: DataType::Timestamptz,
                    type_name: None,
                    ..
                } => Self::of(expr, FastKeyType::Timestamptz),
                _ => None,
            },
            FastKeyType::Bool => match expr {
                Expr::Param(n) if *n >= 1 => Some(Self::BoolParam(*n - 1)),
                Expr::Literal(Value::Bool(b)) => Some(Self::BoolLit(*b)),
                Expr::Cast {
                    expr,
                    data_type: DataType::Bool,
                    type_name: None,
                    ..
                } => Self::of(expr, FastKeyType::Bool),
                _ => None,
            },
            FastKeyType::Date => match expr {
                Expr::Param(n) if *n >= 1 => Some(Self::DateParam(*n - 1)),
                Expr::Literal(Value::Date(d)) => Some(Self::DateLit(*d)),
                Expr::Cast {
                    expr,
                    data_type: DataType::Date,
                    type_name: None,
                    ..
                } => Self::of(expr, FastKeyType::Date),
                _ => None,
            },
        }
    }

    fn of_int(expr: &Expr, range: Option<(i64, i64)>) -> Option<Self> {
        if let Some(arg) = IntArg::of(expr) {
            return Some(Self::Int {
                arg,
                cast_range: range,
            });
        }
        if let Expr::Cast {
            expr,
            data_type,
            type_name: None,
            ..
        } = expr
            && let Some(cast_r) = int_cast_range(data_type)
        {
            return Self::of_int(expr, narrow_range(range, cast_r));
        }
        None
    }

    /// Evaluate to `Some(Some(val))` for a non-NULL exact key value, `Some(None)` for SQL NULL,
    /// or `None` to fall back to the general executor (wrong type, out-of-range cast, bad UUID).
    fn eval_opt(&self, params: FastParams<'_>) -> Option<Option<Value>> {
        match self {
            Self::Int { arg, cast_range } => match arg.eval_opt(params)? {
                None => Some(None),
                Some(n) => {
                    if let Some((lo, hi)) = *cast_range
                        && !(lo..=hi).contains(&n)
                    {
                        return None;
                    }
                    Some(Some(Value::Int64(n)))
                }
            },
            Self::UuidLit(u) => Some(Some(Value::Uuid(*u))),
            Self::UuidParam(i) => match params.get_value(*i)? {
                Value::Null => Some(None),
                Value::Uuid(u) => Some(Some(Value::Uuid(*u))),
                Value::Text(s) => uuid::Uuid::parse_str(s).ok().map(|u| Some(Value::Uuid(u))),
                _ => None,
            },
            Self::TextLit(s) => Some(Some(Value::Text(s.clone()))),
            Self::TextParam(i) => match params.get_value(*i)? {
                Value::Null => Some(None),
                Value::Text(s) => Some(Some(Value::Text(s.clone()))),
                _ => None,
            },
            Self::TsLit(us) => Some(Some(Value::Timestamp(*us))),
            Self::TsParam(i) => match params.get_value(*i)? {
                Value::Null => Some(None),
                Value::Timestamp(us) => Some(Some(Value::Timestamp(*us))),
                _ => None,
            },
            Self::BoolLit(b) => Some(Some(Value::Bool(*b))),
            Self::BoolParam(i) => match params.get_value(*i)? {
                Value::Null => Some(None),
                Value::Bool(b) => Some(Some(Value::Bool(*b))),
                _ => None,
            },
            Self::DateLit(d) => Some(Some(Value::Date(*d))),
            Self::DateParam(i) => match params.get_value(*i)? {
                Value::Null => Some(None),
                Value::Date(d) => Some(Some(Value::Date(*d))),
                _ => None,
            },
        }
    }
}

/// Decode mask stored inline for tables up to 64 columns and on the heap for wider tables.
enum DecodeMask {
    Inline([bool; 64]),
    Heap(Vec<bool>),
}

impl DecodeMask {
    fn new(cols: impl IntoIterator<Item = usize>, max_col: usize) -> Self {
        if max_col <= 64 {
            let mut m = [false; 64];
            for ci in cols {
                m[ci] = true;
            }
            Self::Inline(m)
        } else {
            let mut m = vec![false; max_col];
            for ci in cols {
                m[ci] = true;
            }
            Self::Heap(m)
        }
    }

    #[inline]
    fn as_slice(&self, max_col: usize) -> &[bool] {
        match self {
            Self::Inline(m) => &m[..max_col],
            Self::Heap(m) => m,
        }
    }
}

enum MultiProj {
    /// Single projected column (allows `RowDecoder::decode_single` when no extra re-check columns
    /// are needed).
    Single(usize),
    Many {
        cols: Vec<usize>,
        /// True when `cols == 0..cols.len()` so `&row_buf[..cols.len()]` can be emitted directly
        /// without copying into a second `Vec<Value>`.
        identity_prefix: bool,
    },
}

enum PkInSource {
    /// `pk IN (item1, item2, ...)` — `None` items are SQL `NULL` literals.
    List(Vec<Option<FastKeyArg>>),
    /// `pk = ANY($1)` (optionally cast to an array of matching type).
    AnyParam {
        idx: usize,
        cast_int_range: Option<(i64, i64)>,
    },
    /// `pk = ANY(ARRAY[...])` — `None` items are SQL `NULL` literals.
    AnyArray(Vec<Option<FastKeyArg>>),
}

enum MultiShape {
    IndexSelect {
        index_id: u32,
        unique: bool,
        idx_cols: Vec<usize>,
        key_args: Vec<FastKeyArg>,
        desc: bool,
    },
    IndexOrder {
        index_id: u32,
        eq_cols: Vec<usize>,
        order_cols: Vec<usize>,
        key_args: Vec<FastKeyArg>,
        desc: bool,
        /// True when scanning in `DESC` order and multiple live rows may share identical
        /// `(eq_cols, order_cols)`, requiring each tie group to be reversed to ascending
        /// `row_key` order.
        reverse_ties: bool,
    },
    PkInSelect {
        pk_type: FastKeyType,
        source: PkInSource,
        desc: bool,
    },
}

/// Compiled fast-path plan for secondary-index equality lookups and single-column `PK IN / ANY`
/// lookups.
pub struct FastMultiPlan {
    scope: MultiPlanScope,
    table_id: u32,
    decoder: RowDecoder,
    shape: MultiShape,
    limit: LimitArg,
    offset: LimitArg,
    proj: MultiProj,
    decode_mask: DecodeMask,
    decode_max_col: usize,
    /// `None` borrows `PreparedStmt.cols`; `Some` is populated when compiled without `described`.
    col_infos: Option<Vec<ColumnInfo>>,
}

fn is_system_table_ref(schema: Option<&str>, name: &str) -> bool {
    match schema {
        Some(s) => {
            s.eq_ignore_ascii_case("pg_catalog") || s.eq_ignore_ascii_case("information_schema")
        }
        None => name.get(..3).is_some_and(|p| p.eq_ignore_ascii_case("pg_")),
    }
}

fn is_always_true(expr: &Expr) -> bool {
    match expr {
        Expr::Literal(Value::Bool(true)) => true,
        Expr::Binary {
            left,
            op: BinaryOp::Eq,
            right,
        } => match (left.as_ref(), right.as_ref()) {
            (Expr::Literal(Value::Int64(a)), Expr::Literal(Value::Int64(b))) => a == b,
            (Expr::Literal(Value::Bool(a)), Expr::Literal(Value::Bool(b))) => a == b,
            _ => false,
        },
        _ => false,
    }
}

fn collect_conjuncts<'a>(expr: &'a Expr, out: &mut Vec<&'a Expr>) {
    match expr {
        Expr::Binary {
            left,
            op: BinaryOp::And,
            right,
        } => {
            collect_conjuncts(left, out);
            collect_conjuncts(right, out);
        }
        e if is_always_true(e) => {}
        e => out.push(e),
    }
}

fn col_ref_idx(expr: &Expr, schema: &TableSchema, qual: &str) -> Option<usize> {
    let name = match expr {
        Expr::Identifier(c) => c.as_str(),
        Expr::CompoundIdent(parts) if parts.len() == 2 && parts[0].eq_ignore_ascii_case(qual) => {
            parts[1].as_str()
        }
        _ => return None,
    };
    schema.col_index(name)
}

/// Resolve an `ORDER BY` expression to a table column index, rejecting unqualified identifiers
/// shadowed by an explicit output alias in the `SELECT` list.
fn order_col_ref(
    expr: &Expr,
    schema: &TableSchema,
    qual: &str,
    explicit_aliases: &[&str],
) -> Option<usize> {
    match expr {
        Expr::Identifier(c) => {
            if explicit_aliases.iter().any(|a| a.eq_ignore_ascii_case(c)) {
                return None;
            }
            schema.col_index(c)
        }
        Expr::CompoundIdent(parts) if parts.len() == 2 && parts[0].eq_ignore_ascii_case(qual) => {
            schema.col_index(&parts[1])
        }
        _ => None,
    }
}

/// Verify that `order_by` is satisfied by scanning the index prefix in ascending (`Ok(false)`) or
/// descending (`Ok(true)`) row-key order, matching the general executor's stable-sort tie-breaking
/// (ties always come out in ascending row-key order).
fn check_index_order_by(
    order_by: &[OrderByExpr],
    schema: &TableSchema,
    qual: &str,
    idx_cols: &[usize],
    explicit_aliases: &[&str],
) -> Option<bool> {
    if order_by.is_empty() {
        return Some(false);
    }
    let mut rem: Vec<(usize, bool)> = Vec::with_capacity(order_by.len());
    for item in order_by {
        let ci = order_col_ref(&item.expr, schema, qual, explicit_aliases)?;
        // Every matching row has the exact same non-NULL value for every equality-bound index
        // column, so those ORDER BY items tie for all rows regardless of ASC/DESC/NULLS.
        if idx_cols.contains(&ci) {
            continue;
        }
        rem.push((ci, item.asc));
    }
    if rem.is_empty() {
        // Ties break by ascending row_key order.
        return Some(false);
    }
    if !schema.has_pk_row_key() || schema.primary_key.is_empty() {
        return None;
    }
    // Every PK column must be NOT NULL (always true for PK) and have an exact sort-key order.
    if !schema
        .primary_key
        .iter()
        .all(|&c| !schema.columns[c].nullable && FastKeyType::of(&schema.columns[c]).is_some())
    {
        return None;
    }
    let all_asc = rem.iter().all(|&(_, asc)| asc);
    let all_desc = rem.iter().all(|&(_, asc)| !asc);
    if all_asc {
        // Any prefix of the primary key in ASC order matches ascending row_key order (ties on a
        // prefix break by the remaining PK columns in ASC order).
        if rem.len() <= schema.primary_key.len()
            && rem
                .iter()
                .zip(&schema.primary_key)
                .all(|(&(c, _), &pk)| c == pk)
        {
            return Some(false);
        }
        return None;
    }
    if all_desc {
        // Reversing the entire row_key reverses ALL PK columns, so only exact full-PK DESC has no
        // ties and matches `range_rev`.
        if rem.len() == schema.primary_key.len()
            && rem
                .iter()
                .zip(&schema.primary_key)
                .all(|(&(c, _), &pk)| c == pk)
        {
            return Some(true);
        }
    }
    None
}

fn check_pk_in_order_by(
    order_by: &[OrderByExpr],
    schema: &TableSchema,
    qual: &str,
    pk_col: usize,
    explicit_aliases: &[&str],
) -> Option<bool> {
    if order_by.is_empty() {
        return Some(false);
    }
    // Single-column PK has no ties, so `ORDER BY pk [ASC|DESC]` (and any redundant duplicates of
    // pk) is fully decided by the first item.
    let mut first_desc: Option<bool> = None;
    for item in order_by {
        let ci = order_col_ref(&item.expr, schema, qual, explicit_aliases)?;
        if ci != pk_col {
            return None;
        }
        if first_desc.is_none() {
            first_desc = Some(!item.asc);
        }
    }
    first_desc
}

fn compile_in_items(items: &[Expr], ty: FastKeyType) -> Option<Vec<Option<FastKeyArg>>> {
    if items.len() > MAX_IN_LIST_ITEMS {
        return None;
    }
    let mut out = Vec::with_capacity(items.len());
    for item in items {
        if matches!(item, Expr::Literal(Value::Null)) {
            out.push(None);
        } else {
            out.push(Some(FastKeyArg::of(item, ty)?));
        }
    }
    Some(out)
}

fn compile_any_source(
    right: &Expr,
    pk_type: FastKeyType,
    cast_int_range: Option<(i64, i64)>,
) -> Option<PkInSource> {
    match right {
        Expr::Param(n) if *n >= 1 => Some(PkInSource::AnyParam {
            idx: *n - 1,
            cast_int_range,
        }),
        Expr::ArrayLiteral(items) => {
            if cast_int_range.is_some() {
                // Narrowing array cast on literal elements: leave to general path so `22003` errors
                // run identically.
                return None;
            }
            Some(PkInSource::AnyArray(compile_in_items(items, pk_type)?))
        }
        Expr::Cast {
            expr,
            data_type: DataType::Array(elem),
            type_name: None,
            numeric_precision: None,
            ..
        } => match pk_type {
            FastKeyType::Int => {
                let r = int_cast_range(elem)?;
                compile_any_source(expr, pk_type, narrow_range(cast_int_range, r))
            }
            FastKeyType::Uuid if **elem == DataType::Uuid => {
                compile_any_source(expr, pk_type, None)
            }
            FastKeyType::Text if **elem == DataType::Text => {
                compile_any_source(expr, pk_type, None)
            }
            FastKeyType::Timestamptz if **elem == DataType::Timestamptz => {
                compile_any_source(expr, pk_type, None)
            }
            FastKeyType::Bool if **elem == DataType::Bool => {
                compile_any_source(expr, pk_type, None)
            }
            FastKeyType::Date if **elem == DataType::Date => {
                compile_any_source(expr, pk_type, None)
            }
            _ => None,
        },
        _ => None,
    }
}

fn compile_pk_in(
    schema: &TableSchema,
    qual: &str,
    conjuncts: &[&Expr],
    order_by: &[OrderByExpr],
    explicit_aliases: &[&str],
) -> Option<MultiShape> {
    if !schema.has_pk_row_key() {
        return None;
    }
    let [pk_col] = schema.primary_key[..] else {
        return None;
    };
    let pk_type = FastKeyType::of(&schema.columns[pk_col])?;
    let [cond] = conjuncts else {
        return None;
    };
    let desc = check_pk_in_order_by(order_by, schema, qual, pk_col, explicit_aliases)?;
    let source = match cond {
        Expr::InList {
            expr,
            list,
            negated: false,
        } if col_ref_idx(expr, schema, qual) == Some(pk_col) => {
            PkInSource::List(compile_in_items(list, pk_type)?)
        }
        Expr::AnyAll {
            expr,
            op: BinaryOp::Eq,
            all: false,
            right,
        } if col_ref_idx(expr, schema, qual) == Some(pk_col) => {
            compile_any_source(right, pk_type, None)?
        }
        _ => return None,
    };
    Some(MultiShape::PkInSelect {
        pk_type,
        source,
        desc,
    })
}

fn is_plain_btree_index(idx: &IndexSchema) -> bool {
    idx.method == IndexMethod::BTree
        && idx.expressions.is_empty()
        && idx.where_clause.is_none()
        && !idx.deferrable
        && !idx.columns.is_empty()
}

/// Column types with exact bijection sort-key ordering (no float `-0.0`/`NaN`, no numeric odd
/// keys, no enum/bpchar). `DataType::Timestamp` (without time zone) is also exact for `ORDER BY`.
fn is_exact_order_column(col: &ColumnDef) -> bool {
    FastKeyType::of(col).is_some() || col.data_type == DataType::Timestamp
}

/// Verify that `order_by` matches `order_cols` (the exact trailing index columns after `eq_cols`)
/// in all-ASC or all-DESC direction with matching `NULLS` order.
/// Returns `Some((desc, reverse_ties))` if supported.
fn check_index_prefix_order_by(
    order_by: &[OrderByExpr],
    schema: &TableSchema,
    qual: &str,
    eq_cols: &[usize],
    order_cols: &[usize],
    idx_unique: bool,
    explicit_aliases: &[&str],
) -> Option<(bool, bool)> {
    if order_by.is_empty() || order_cols.is_empty() {
        return None;
    }
    if !order_cols
        .iter()
        .all(|&c| !eq_cols.contains(&c) && is_exact_order_column(&schema.columns[c]))
    {
        return None;
    }
    let mut rem: Vec<(usize, bool, Option<bool>)> = Vec::with_capacity(order_by.len());
    for item in order_by {
        let ci = order_col_ref(&item.expr, schema, qual, explicit_aliases)?;
        if eq_cols.contains(&ci) {
            continue;
        }
        rem.push((ci, item.asc, item.nulls_first));
    }
    if rem.len() < order_cols.len() {
        return None;
    }
    let first_asc = rem[0].1;
    if !rem.iter().all(|&(_, asc, _)| asc == first_asc) {
        return None;
    }
    let desc = !first_asc;

    // `Value::Null` encodes as 0xFF -> index gives ASC NULLS LAST and DESC NULLS FIRST.
    for (&(ci, asc, nulls_first), &expected) in rem.iter().zip(order_cols) {
        if ci != expected {
            return None;
        }
        let col = &schema.columns[ci];
        let has_nulls = col.nullable && !schema.primary_key.contains(&ci);
        if has_nulls && nulls_first.is_some_and(|first| first == asc) {
            return None;
        }
    }

    let tail = &rem[order_cols.len()..];
    if tail.is_empty() {
        let unique_no_ties = idx_unique
            && order_cols
                .iter()
                .all(|&c| !schema.columns[c].nullable || schema.primary_key.contains(&c));
        return Some((desc, desc && !unique_no_ties));
    }

    if !schema.has_pk_row_key() || schema.primary_key.is_empty() {
        return None;
    }
    if !schema
        .primary_key
        .iter()
        .all(|&c| !schema.columns[c].nullable && FastKeyType::of(&schema.columns[c]).is_some())
    {
        return None;
    }
    if !desc {
        if tail.len() <= schema.primary_key.len()
            && tail
                .iter()
                .zip(&schema.primary_key)
                .all(|(&(c, _, _), &pk)| c == pk)
        {
            return Some((false, false));
        }
    } else if tail.len() == schema.primary_key.len()
        && tail
            .iter()
            .zip(&schema.primary_key)
            .all(|(&(c, _, _), &pk)| c == pk)
    {
        return Some((true, false));
    }
    None
}

fn compile_index_select(
    schema: &TableSchema,
    qual: &str,
    conjuncts: &[&Expr],
    order_by: &[OrderByExpr],
    has_limit: bool,
    explicit_aliases: &[&str],
) -> Option<MultiShape> {
    if conjuncts.is_empty() {
        return None;
    }
    // Every conjunct must be `col = val` on a distinct column of `schema`.
    let mut eq_pairs: Vec<(usize, &Expr)> = Vec::with_capacity(conjuncts.len());
    for &c in conjuncts {
        let Expr::Binary {
            left,
            op: BinaryOp::Eq,
            right,
        } = c
        else {
            return None;
        };
        let (ci, val_expr) = if let Some(ci) = col_ref_idx(left, schema, qual) {
            (ci, right.as_ref())
        } else {
            let ci = col_ref_idx(right, schema, qual)?;
            (ci, left.as_ref())
        };
        if eq_pairs.iter().any(|&(seen, _)| seen == ci) {
            return None;
        }
        eq_pairs.push((ci, val_expr));
    }

    // Prefer a full-key match (unique first, then non-unique) over a leading-prefix + ORDER BY
    // match, since full-key equality is at least as selective and avoids tie buffering.
    let mut best_full: Option<MultiShape> = None;
    let mut best_order: Option<(bool, usize, MultiShape)> = None;
    for idx in &schema.indexes {
        if !is_plain_btree_index(idx) || idx.columns.len() < eq_pairs.len() {
            continue;
        }
        if idx.columns.len() == eq_pairs.len() {
            if !idx.unique && !has_limit {
                continue;
            }
            let Some(desc) =
                check_index_order_by(order_by, schema, qual, &idx.columns, explicit_aliases)
            else {
                continue;
            };
            let mut key_args = Vec::with_capacity(idx.columns.len());
            let mut ok = true;
            for &col_idx in &idx.columns {
                let Some(ty) = FastKeyType::of(&schema.columns[col_idx]) else {
                    ok = false;
                    break;
                };
                let Some(&(_, val_expr)) = eq_pairs.iter().find(|&&(c, _)| c == col_idx) else {
                    ok = false;
                    break;
                };
                let Some(arg) = FastKeyArg::of(val_expr, ty) else {
                    ok = false;
                    break;
                };
                key_args.push(arg);
            }
            if !ok {
                continue;
            }
            let shape = MultiShape::IndexSelect {
                index_id: idx.id,
                unique: idx.unique,
                idx_cols: idx.columns.clone(),
                key_args,
                desc,
            };
            if idx.unique {
                return Some(shape);
            }
            if best_full.is_none() {
                best_full = Some(shape);
            }
            continue;
        }

        // Leading-prefix equality + ORDER BY on the exact remaining index columns (LIMIT required).
        if !has_limit || order_by.is_empty() {
            continue;
        }
        let eq_cols = &idx.columns[..eq_pairs.len()];
        let order_cols = &idx.columns[eq_pairs.len()..];
        let Some((desc, reverse_ties)) = check_index_prefix_order_by(
            order_by,
            schema,
            qual,
            eq_cols,
            order_cols,
            idx.unique,
            explicit_aliases,
        ) else {
            continue;
        };
        let mut key_args = Vec::with_capacity(eq_cols.len());
        let mut ok = true;
        for &col_idx in eq_cols {
            let Some(ty) = FastKeyType::of(&schema.columns[col_idx]) else {
                ok = false;
                break;
            };
            let Some(&(_, val_expr)) = eq_pairs.iter().find(|&&(c, _)| c == col_idx) else {
                ok = false;
                break;
            };
            let Some(arg) = FastKeyArg::of(val_expr, ty) else {
                ok = false;
                break;
            };
            key_args.push(arg);
        }
        if !ok {
            continue;
        }
        let shape = MultiShape::IndexOrder {
            index_id: idx.id,
            eq_cols: eq_cols.to_vec(),
            order_cols: order_cols.to_vec(),
            key_args,
            desc,
            reverse_ties,
        };
        let replace = best_order
            .as_ref()
            .is_none_or(|(b_rev, b_len, _)| (reverse_ties, order_cols.len()) < (*b_rev, *b_len));
        if replace {
            best_order = Some((reverse_ties, order_cols.len(), shape));
        }
    }
    best_full.or_else(|| best_order.map(|(_, _, s)| s))
}

fn encode_phys_row_key(db_prefix: &[u8], table_id: u32, val: &Value) -> Vec<u8> {
    let mut out = Vec::with_capacity(db_prefix.len() + 24);
    out.extend_from_slice(db_prefix);
    out.extend_from_slice(&row_prefix(table_id));
    encode_sort_key(std::slice::from_ref(val), &mut out);
    out
}

fn coerce_array_item(
    v: &Value,
    pk_type: FastKeyType,
    cast_int_range: Option<(i64, i64)>,
) -> Option<Option<Value>> {
    match (v, pk_type) {
        (Value::Null, _) => Some(None),
        (Value::Int64(n), FastKeyType::Int) => {
            if let Some((lo, hi)) = cast_int_range
                && !(lo..=hi).contains(n)
            {
                return None;
            }
            Some(Some(Value::Int64(*n)))
        }
        (Value::Uuid(u), FastKeyType::Uuid) => Some(Some(Value::Uuid(*u))),
        (Value::Text(s), FastKeyType::Uuid) => {
            uuid::Uuid::parse_str(s).ok().map(|u| Some(Value::Uuid(u)))
        }
        (Value::Text(s), FastKeyType::Text) => Some(Some(Value::Text(s.clone()))),
        (Value::Timestamp(us), FastKeyType::Timestamptz) => Some(Some(Value::Timestamp(*us))),
        (Value::Bool(b), FastKeyType::Bool) => Some(Some(Value::Bool(*b))),
        (Value::Date(d), FastKeyType::Date) => Some(Some(Value::Date(*d))),
        _ => None,
    }
}

fn is_simple_col_ref(expr: &Expr) -> bool {
    match expr {
        Expr::Identifier(_) => true,
        Expr::CompoundIdent(parts) => parts.len() == 2,
        _ => false,
    }
}

fn projection_is_simple(items: &[SelectItem]) -> bool {
    !items.is_empty()
        && items.iter().all(|item| match item {
            SelectItem::Wildcard | SelectItem::QualifiedWildcard(_) => true,
            SelectItem::Expr { expr, .. } => is_simple_col_ref(expr),
        })
}

fn where_is_candidate(expr: &Expr, has_pred: &mut bool) -> bool {
    match expr {
        Expr::Binary {
            left,
            op: BinaryOp::And,
            right,
        } => where_is_candidate(left, has_pred) && where_is_candidate(right, has_pred),
        e if is_always_true(e) => true,
        Expr::Binary {
            left,
            op: BinaryOp::Eq,
            right,
        } => {
            *has_pred = true;
            is_simple_col_ref(left) || is_simple_col_ref(right)
        }
        Expr::InList {
            expr,
            list,
            negated: false,
        } => {
            *has_pred = true;
            list.len() <= MAX_IN_LIST_ITEMS && is_simple_col_ref(expr)
        }
        Expr::AnyAll {
            expr,
            op: BinaryOp::Eq,
            all: false,
            ..
        } => {
            *has_pred = true;
            is_simple_col_ref(expr)
        }
        _ => false,
    }
}

fn literal_bounds_fit(limit: LimitArg, offset: LimitArg) -> bool {
    let lim = match limit {
        LimitArg::Int(IntArg::Literal(n)) => {
            if n < 0 || n as u64 > MAX_FAST_ROWS as u64 {
                return false;
            }
            Some(n as u64)
        }
        _ => None,
    };
    let off = match offset {
        LimitArg::Int(IntArg::Literal(n)) => {
            if n < 0 || n as u64 > MAX_FAST_ROWS as u64 {
                return false;
            }
            Some(n as u64)
        }
        _ => None,
    };
    if let (Some(l), Some(o)) = (lim, off)
        && o.saturating_add(l) > MAX_FAST_ROWS as u64
    {
        return false;
    }
    true
}

impl FastMultiPlan {
    /// Compile a short secondary-index equality or single-column `PK IN / = ANY` query.
    /// Returns `None` for any query that should use the general executor.
    pub fn compile(
        session: &Session,
        stmt: &Statement,
        q: &Query,
        described: Option<&[ColumnInfo]>,
        param_types: &[Option<DataType>],
    ) -> Option<Self> {
        if !session.fast_multi_enabled() {
            return None;
        }
        // Reject non-qualifying AST shapes before touching the catalog or allocating scope strings.
        if !q.with.is_empty() || q.locking.is_some() {
            return None;
        }
        let SetExpr::Select(sel) = &q.body else {
            return None;
        };
        if sel.distinct
            || !sel.distinct_on.is_empty()
            || !sel.group_by.is_empty()
            || sel.having.is_some()
            || !sel.joins.is_empty()
        {
            return None;
        }
        let [
            TableFactor::Table {
                schema: tbl_schema,
                name: tbl_name,
                as_of: None,
                alias,
            },
        ] = &sel.from[..]
        else {
            return None;
        };
        if is_system_table_ref(tbl_schema.as_deref(), tbl_name) {
            return None;
        }
        let wc = sel.where_clause.as_ref()?;
        let limit = LimitArg::of(q.limit.as_ref())?;
        let offset = LimitArg::of(q.offset.as_ref())?;
        if !literal_bounds_fit(limit, offset) {
            return None;
        }
        if !projection_is_simple(&sel.projection) {
            return None;
        }
        let mut has_pred = false;
        if !where_is_candidate(wc, &mut has_pred) || !has_pred {
            return None;
        }

        // Capture catalog_ver before resolving the table so a concurrent DDL commit invalidates
        // this plan instead of slipping past.
        let (catalog_ver, branch_id) = MultiPlanScope::capture(session)?;
        let schema = session
            .resolve_table_cached(tbl_schema.as_deref(), tbl_name)
            .ok()??;
        if schema.row_security_enabled || schema.is_matview() {
            return None;
        }
        let qual = alias.as_deref().unwrap_or(&schema.name);

        let mut conjuncts = Vec::new();
        collect_conjuncts(wc, &mut conjuncts);
        if conjuncts.is_empty() {
            return None;
        }

        let explicit_aliases: Vec<&str> = sel
            .projection
            .iter()
            .filter_map(|item| match item {
                SelectItem::Expr { alias: Some(a), .. } => Some(a.as_str()),
                _ => None,
            })
            .collect();

        let shape = compile_pk_in(&schema, qual, &conjuncts, &q.order_by, &explicit_aliases)
            .or_else(|| {
                compile_index_select(
                    &schema,
                    qual,
                    &conjuncts,
                    &q.order_by,
                    q.limit.is_some(),
                    &explicit_aliases,
                )
            })?;

        let mut proj_cols: Vec<usize> = Vec::with_capacity(sel.projection.len());
        let mut col_infos = if described.is_some() {
            Vec::new()
        } else {
            Vec::with_capacity(sel.projection.len())
        };
        let mut project = |ci: usize, name: Option<&String>| -> Option<()> {
            let col = &schema.columns[ci];
            if col.data_type.composite().is_some() {
                return None;
            }
            let out_name = name.unwrap_or(&col.name);
            if let Some(cols) = described {
                let d = cols.get(proj_cols.len())?;
                if d.name != *out_name || d.data_type != col.data_type {
                    return None;
                }
            } else {
                col_infos.push(ColumnInfo {
                    name: out_name.clone(),
                    data_type: col.data_type.clone(),
                    own_oid: None,
                });
            }
            proj_cols.push(ci);
            Some(())
        };
        for item in &sel.projection {
            match item {
                SelectItem::Wildcard => {
                    for ci in 0..schema.columns.len() {
                        project(ci, None)?;
                    }
                }
                SelectItem::QualifiedWildcard(qname) if qname.eq_ignore_ascii_case(qual) => {
                    for ci in 0..schema.columns.len() {
                        project(ci, None)?;
                    }
                }
                SelectItem::Expr {
                    expr: Expr::Identifier(c),
                    alias,
                } => project(schema.col_index(c)?, alias.as_ref())?,
                SelectItem::Expr {
                    expr: Expr::CompoundIdent(parts),
                    alias,
                } if parts.len() == 2 && parts[0].eq_ignore_ascii_case(qual) => {
                    project(schema.col_index(&parts[1])?, alias.as_ref())?
                }
                _ => return None,
            }
        }
        let owned_col_infos = if let Some(cols) = described {
            if proj_cols.len() != cols.len() || cols.is_empty() {
                return None;
            }
            None
        } else {
            if col_infos.is_empty() {
                return None;
            }
            session.name_types(stmt, &[], &mut col_infos);
            Some(col_infos)
        };

        let mut needed: Vec<usize> = proj_cols.clone();
        match &shape {
            MultiShape::IndexSelect { idx_cols, .. } => needed.extend_from_slice(idx_cols),
            MultiShape::IndexOrder {
                eq_cols,
                order_cols,
                ..
            } => {
                needed.extend_from_slice(eq_cols);
                needed.extend_from_slice(order_cols);
            }
            MultiShape::PkInSelect { .. } => {}
        }
        let decode_max_col = needed.iter().copied().max().map_or(0, |m| m + 1);
        let decode_mask = DecodeMask::new(needed, decode_max_col);

        let proj = if proj_cols.len() == 1 {
            MultiProj::Single(proj_cols[0])
        } else {
            let identity_prefix = proj_cols.iter().enumerate().all(|(i, &c)| i == c);
            MultiProj::Many {
                cols: proj_cols,
                identity_prefix,
            }
        };

        let scope = MultiPlanScope::from_captured(session, catalog_ver, branch_id, param_types);
        Some(Self {
            scope,
            table_id: schema.id,
            decoder: RowDecoder::new(&schema),
            shape,
            limit,
            offset,
            proj,
            decode_mask,
            decode_max_col,
            col_infos: owned_col_infos,
        })
    }

    /// Column metadata when compiled without `described`; `None` borrows `PreparedStmt.cols`.
    pub fn col_infos(&self) -> Option<&[ColumnInfo]> {
        self.col_infos.as_deref()
    }

    /// Execute the plan, streaming each output row to `emit`.
    /// Returns `Ok(Some(rows))` on completion, `Ok(None)` to fall back to the general executor, or
    /// `Err(e)` on a runtime/interrupt/encoding error. Callers must truncate any buffered output if
    /// `Ok(None)` or `Err(_)` is returned.
    pub fn run(
        &self,
        session: &mut Session,
        params: FastParams<'_>,
        param_types: &[Option<DataType>],
        mut emit: impl FnMut(&[Value]) -> SqlResult<()>,
    ) -> SqlResult<Option<u64>> {
        if !session.fast_multi_enabled()
            || !session.allows_fast_path()
            || session.tx.as_ref().is_some_and(|tx| !tx.overlay.is_empty())
            || !self.scope.matches(session, param_types)
        {
            return Ok(None);
        }

        let Some(limit) = self.limit.eval(params) else {
            return Ok(None);
        };
        let Some(offset_opt) = self.offset.eval(params) else {
            return Ok(None);
        };
        let offset = offset_opt.unwrap_or(0);
        if offset > MAX_FAST_ROWS as u64 {
            return Ok(None);
        }
        if let Some(lim) = limit
            && offset.saturating_add(lim) > MAX_FAST_ROWS as u64
        {
            return Ok(None);
        }

        session.check_transaction_timeout()?;
        session.start_interrupt()?;
        let prev_used = session.tx.as_ref().map(|tx| tx.used);
        let res = session.interrupt.check().and_then(|()| match &self.shape {
            MultiShape::IndexSelect {
                index_id,
                unique,
                idx_cols,
                key_args,
                desc,
            } => self.run_index_select(
                session, params, *index_id, *unique, idx_cols, key_args, *desc, limit, offset,
                &mut emit,
            ),
            MultiShape::IndexOrder {
                index_id,
                eq_cols,
                order_cols,
                key_args,
                desc,
                reverse_ties,
            } => self.run_index_order_select(
                session,
                params,
                *index_id,
                eq_cols,
                order_cols,
                key_args,
                *desc,
                *reverse_ties,
                limit,
                offset,
                &mut emit,
            ),
            MultiShape::PkInSelect {
                pk_type,
                source,
                desc,
            } => self.run_pk_in(
                session, params, *pk_type, source, *desc, limit, offset, &mut emit,
            ),
        });
        if res.as_ref().is_err_and(SqlError::is_needs_offload) {
            if let (Some(tx), Some(used)) = (&mut session.tx, prev_used) {
                tx.used = used;
            }
            session.interrupt.mark_handoff();
        } else {
            if matches!(res, Ok(None))
                && let (Some(tx), Some(used)) = (&mut session.tx, prev_used)
            {
                tx.used = used;
            }
            session.interrupt.finish();
        }
        res
    }

    #[allow(clippy::too_many_arguments)]
    fn run_index_select(
        &self,
        session: &mut Session,
        params: FastParams<'_>,
        index_id: u32,
        unique: bool,
        idx_cols: &[usize],
        key_args: &[FastKeyArg],
        desc: bool,
        limit: Option<u64>,
        offset: u64,
        emit: &mut impl FnMut(&[Value]) -> SqlResult<()>,
    ) -> SqlResult<Option<u64>> {
        if !unique && limit.is_none() {
            return Ok(None);
        }
        let bound = if let [only] = key_args {
            let Some(Some(val)) = only.eval_opt(params) else {
                return Ok(None);
            };
            BoundValues::One([val])
        } else {
            let mut vals = Vec::with_capacity(key_args.len());
            for arg in key_args {
                // Fall back on NULL or non-matching parameter types so edge cases and errors match
                // the general executor.
                let Some(Some(val)) = arg.eval_opt(params) else {
                    return Ok(None);
                };
                vals.push(val);
            }
            BoundValues::Many(vals)
        };
        let bound_values = bound.as_slice();

        let ver = self.scope.catalog_ver;
        if limit == Some(0) || (unique && offset >= 1) {
            if !session.fast_no_rows(ver)? {
                return Ok(None);
            }
            return Ok(Some(0));
        }

        let (snap, snap_ver) = session.store.read_branch_versioned(&session.branch)?;
        if snap_ver != ver || !session.is_branch_current() {
            return Ok(None);
        }
        if let Some(tx) = &mut session.tx {
            tx.used = true;
        }

        let stack_start;
        let stack_end;
        let heap_start;
        let heap_end;
        let (start_slice, end_slice): (&[u8], Option<&[u8]>) = if session.db_prefix.is_empty()
            && let [Value::Int64(v)] = bound_values
        {
            stack_start = encode_index_i64_stack(self.table_id, index_id, *v);
            stack_end = next_prefix_fixed(&stack_start);
            (
                &stack_start[..],
                stack_end.as_ref().map(|(buf, len)| &buf[..*len]),
            )
        } else {
            let logical_prefix = encode_index_lookup_prefix(self.table_id, index_id, bound_values);
            heap_start = if session.db_prefix.is_empty() {
                logical_prefix
            } else {
                let mut p = Vec::with_capacity(session.db_prefix.len() + logical_prefix.len());
                p.extend_from_slice(&session.db_prefix);
                p.extend_from_slice(&logical_prefix);
                p
            };
            heap_end = next_prefix(&heap_start);
            (&heap_start[..], heap_end.as_deref())
        };

        let db_prefix = &session.db_prefix;
        let mask = self.decode_mask.as_slice(self.decode_max_col);
        let mut row_buf = ValueBuf::new(self.decode_max_col);
        let mut proj_buf = match &self.proj {
            MultiProj::Single(_) => ValueBuf::new(0),
            MultiProj::Many {
                cols,
                identity_prefix: false,
            } => ValueBuf::new(cols.len()),
            MultiProj::Many {
                identity_prefix: true,
                ..
            } => ValueBuf::new(0),
        };
        let mut stack_rk = [0u8; 64];
        let mut heap_rk = Vec::new();
        let mut scanned = 0usize;
        let mut skipped = 0u64;
        let mut emitted = 0u64;
        let mut bailed = false;

        let scan_res = snap.for_each_in_range(
            (Some(start_slice), end_slice),
            desc,
            None,
            |entry_key, _| -> SqlResult<bool> {
                session.interrupt.check()?;
                scanned += 1;
                if scanned > MAX_INDEX_SCAN_ENTRIES {
                    bailed = true;
                    return Ok(false);
                }
                let logical_entry = entry_key
                    .get(db_prefix.len()..)
                    .ok_or_else(|| SqlError::internal("corrupt index entry"))?;
                let row_key = index_entry_row_key(logical_entry, idx_cols.len())?;
                let phys_rk: &[u8] = if db_prefix.is_empty() {
                    row_key
                } else if db_prefix.len() + row_key.len() <= stack_rk.len() {
                    let p = db_prefix.len();
                    stack_rk[..p].copy_from_slice(db_prefix);
                    stack_rk[p..p + row_key.len()].copy_from_slice(row_key);
                    &stack_rk[..p + row_key.len()]
                } else {
                    heap_rk.clear();
                    heap_rk.extend_from_slice(db_prefix);
                    heap_rk.extend_from_slice(row_key);
                    &heap_rk
                };

                let found = snap
                    .get_with(phys_rk, |raw| {
                        self.decoder.decode_into_mask(
                            raw,
                            mask,
                            self.decode_max_col,
                            row_buf.as_mut_slice(),
                        )
                    })
                    .map_err(SqlError::from)?;
                let Some(decoded) = found else {
                    // Deleted row / dangling index entry.
                    return Ok(true);
                };
                decoded?;

                // Re-check indexed columns against bound values in case stale index entries remain.
                let row_slice = row_buf.as_slice();
                for (&ci, expected) in idx_cols.iter().zip(bound_values) {
                    if row_slice[ci] != *expected {
                        return Ok(true);
                    }
                }

                if skipped < offset {
                    skipped += 1;
                    return Ok(!unique);
                }

                self.emit_from_buf(row_slice, proj_buf.as_mut_slice(), emit)?;
                emitted += 1;
                Ok(!(unique || limit.is_some_and(|l| emitted >= l)))
            },
        );

        match scan_res {
            Ok(()) => {}
            Err(Ok(store_err)) => return Err(store_err.into()),
            Err(Err(sql_err)) => return Err(sql_err),
        }

        if bailed {
            return Ok(None);
        }
        session.on_own_branch(Ok(Some(emitted)))
    }

    #[allow(clippy::too_many_arguments)]
    fn run_index_order_select(
        &self,
        session: &mut Session,
        params: FastParams<'_>,
        index_id: u32,
        eq_cols: &[usize],
        order_cols: &[usize],
        key_args: &[FastKeyArg],
        desc: bool,
        reverse_ties: bool,
        limit: Option<u64>,
        offset: u64,
        emit: &mut impl FnMut(&[Value]) -> SqlResult<()>,
    ) -> SqlResult<Option<u64>> {
        let Some(eff_limit) = limit else {
            return Ok(None);
        };

        let mut has_null = false;
        let bound = if let [only] = key_args {
            match only.eval_opt(params) {
                None => return Ok(None),
                Some(None) => {
                    has_null = true;
                    BoundValues::One([Value::Null])
                }
                Some(Some(val)) => BoundValues::One([val]),
            }
        } else {
            let mut vals = Vec::with_capacity(key_args.len());
            for arg in key_args {
                match arg.eval_opt(params) {
                    None => return Ok(None),
                    Some(None) => has_null = true,
                    Some(Some(val)) => vals.push(val),
                }
            }
            BoundValues::Many(vals)
        };

        let ver = self.scope.catalog_ver;
        if has_null || eff_limit == 0 {
            if !session.fast_no_rows(ver)? {
                return Ok(None);
            }
            return Ok(Some(0));
        }
        let bound_values = bound.as_slice();

        let (snap, snap_ver) = session.store.read_branch_versioned(&session.branch)?;
        if snap_ver != ver || !session.is_branch_current() {
            return Ok(None);
        }
        if let Some(tx) = &mut session.tx {
            tx.used = true;
        }

        let stack_start;
        let stack_end;
        let heap_start;
        let heap_end;
        let (start_slice, end_slice): (&[u8], Option<&[u8]>) = if session.db_prefix.is_empty()
            && let [Value::Int64(v)] = bound_values
        {
            stack_start = encode_index_i64_stack(self.table_id, index_id, *v);
            stack_end = next_prefix_fixed(&stack_start);
            (
                &stack_start[..],
                stack_end.as_ref().map(|(buf, len)| &buf[..*len]),
            )
        } else {
            let logical_prefix = encode_index_lookup_prefix(self.table_id, index_id, bound_values);
            heap_start = if session.db_prefix.is_empty() {
                logical_prefix
            } else {
                let mut p = Vec::with_capacity(session.db_prefix.len() + logical_prefix.len());
                p.extend_from_slice(&session.db_prefix);
                p.extend_from_slice(&logical_prefix);
                p
            };
            heap_end = next_prefix(&heap_start);
            (&heap_start[..], heap_end.as_deref())
        };

        let db_prefix = &session.db_prefix;
        let order_offset = start_slice.len();
        let mask = self.decode_mask.as_slice(self.decode_max_col);
        let mut row_buf = ValueBuf::new(self.decode_max_col);
        let mut proj_buf = match &self.proj {
            MultiProj::Single(_) => ValueBuf::new(0),
            MultiProj::Many {
                cols,
                identity_prefix: false,
            } => ValueBuf::new(cols.len()),
            MultiProj::Many {
                identity_prefix: true,
                ..
            } => ValueBuf::new(0),
        };
        let mut order_check_buf = Vec::new();
        let mut scanned = 0usize;
        let mut skipped = 0u64;
        let mut emitted = 0u64;
        let mut bailed = false;

        let mut process_rk = |phys_rk: &[u8], expected_order: &[u8]| -> SqlResult<bool> {
            let found = snap
                .get_with(phys_rk, |raw| {
                    self.decoder.decode_into_mask(
                        raw,
                        mask,
                        self.decode_max_col,
                        row_buf.as_mut_slice(),
                    )
                })
                .map_err(SqlError::from)?;
            let Some(decoded) = found else {
                // Deleted row / dangling index entry.
                return Ok(false);
            };
            decoded?;

            let row_slice = row_buf.as_slice();
            for (&ci, expected) in eq_cols.iter().zip(bound_values) {
                if row_slice[ci] != *expected {
                    return Ok(false);
                }
            }
            if !live_order_matches(row_slice, order_cols, expected_order, &mut order_check_buf) {
                return Ok(false);
            }

            if skipped < offset {
                skipped += 1;
                return Ok(false);
            }
            self.emit_from_buf(row_slice, proj_buf.as_mut_slice(), emit)?;
            emitted += 1;
            Ok(emitted >= eff_limit)
        };

        if !reverse_ties {
            let mut stack_rk = [0u8; 64];
            let mut heap_rk = Vec::new();
            let scan_res = snap.for_each_in_range(
                (Some(start_slice), end_slice),
                desc,
                None,
                |entry_key, _| -> SqlResult<bool> {
                    session.interrupt.check()?;
                    scanned += 1;
                    if scanned > MAX_INDEX_SCAN_ENTRIES {
                        bailed = true;
                        return Ok(false);
                    }
                    let (order_bytes, row_key) =
                        split_order_and_row_key(entry_key, order_offset, order_cols.len())?;
                    let phys_rk: &[u8] = if db_prefix.is_empty() {
                        row_key
                    } else if db_prefix.len() + row_key.len() <= stack_rk.len() {
                        let p = db_prefix.len();
                        stack_rk[..p].copy_from_slice(db_prefix);
                        stack_rk[p..p + row_key.len()].copy_from_slice(row_key);
                        &stack_rk[..p + row_key.len()]
                    } else {
                        heap_rk.clear();
                        heap_rk.extend_from_slice(db_prefix);
                        heap_rk.extend_from_slice(row_key);
                        &heap_rk
                    };
                    let done = process_rk(phys_rk, order_bytes)?;
                    Ok(!done)
                },
            );
            match scan_res {
                Ok(()) => {}
                Err(Ok(store_err)) => return Err(store_err.into()),
                Err(Err(sql_err)) => return Err(sql_err),
            }
        } else {
            // `DESC` scan with possible ties on `(eq_cols, order_cols)`: buffer small tie groups
            // (<= MAX_TIE_GROUP) and reverse on flush; if a tie group exceeds MAX_TIE_GROUP,
            // switch to a bounded forward scan over `[start_slice][cur_order]` (which is already
            // in ascending `row_key` order) and, if `eff_limit` is still not reached, resume the
            // reverse scan strictly before `[start_slice][cur_order]`.
            struct TieGroup {
                order: SmallBytes,
                first_rk: SmallBytes,
                extra_rks: Vec<u8>,
                extra_ends: Vec<usize>,
            }
            impl TieGroup {
                fn clear(&mut self) {
                    self.order.clear();
                    self.first_rk.clear();
                    self.extra_rks.clear();
                    self.extra_ends.clear();
                }

                fn flush(
                    &mut self,
                    interrupt: &Interrupt,
                    process_rk: &mut impl FnMut(&[u8], &[u8]) -> SqlResult<bool>,
                ) -> SqlResult<bool> {
                    let expected = self.order.as_slice();
                    let mut done = false;
                    for i in (0..self.extra_ends.len()).rev() {
                        interrupt.check()?;
                        let start = if i == 0 { 0 } else { self.extra_ends[i - 1] };
                        let end = self.extra_ends[i];
                        if process_rk(&self.extra_rks[start..end], expected)? {
                            done = true;
                            break;
                        }
                    }
                    if !done {
                        interrupt.check()?;
                        done = process_rk(self.first_rk.as_slice(), expected)?;
                    }
                    self.clear();
                    Ok(done)
                }
            }

            let mut group = TieGroup {
                order: SmallBytes::new(),
                first_rk: SmallBytes::new(),
                extra_rks: Vec::new(),
                extra_ends: Vec::new(),
            };
            let mut limit_reached = false;
            let mut cur_end_buf: Option<Vec<u8>> = None;
            let mut stack_rk = [0u8; 64];
            let mut heap_rk = Vec::new();

            loop {
                let mut overflow_tie = false;
                let rev_end = cur_end_buf.as_deref().or(end_slice);
                let scan_res = snap.for_each_in_range(
                    (Some(start_slice), rev_end),
                    true,
                    None,
                    |entry_key, _| -> SqlResult<bool> {
                        session.interrupt.check()?;
                        scanned += 1;
                        if scanned > MAX_INDEX_SCAN_ENTRIES {
                            bailed = true;
                            return Ok(false);
                        }
                        let (order_bytes, row_key) =
                            split_order_and_row_key(entry_key, order_offset, order_cols.len())?;
                        if !group.order.is_empty()
                            && group.order.as_slice() != order_bytes
                            && group.flush(&session.interrupt, &mut process_rk)?
                        {
                            limit_reached = true;
                            return Ok(false);
                        }
                        if group.order.is_empty() {
                            group.order.set(order_bytes);
                            group.first_rk.set_prefixed(db_prefix, row_key);
                        } else {
                            if 1 + group.extra_ends.len() >= MAX_TIE_GROUP {
                                overflow_tie = true;
                                return Ok(false);
                            }
                            group.extra_rks.extend_from_slice(db_prefix);
                            group.extra_rks.extend_from_slice(row_key);
                            group.extra_ends.push(group.extra_rks.len());
                        }
                        Ok(true)
                    },
                );
                match scan_res {
                    Ok(()) => {}
                    Err(Ok(store_err)) => return Err(store_err.into()),
                    Err(Err(sql_err)) => return Err(sql_err),
                }
                if bailed || limit_reached {
                    break;
                }
                if !overflow_tie {
                    if !group.order.is_empty() {
                        group.flush(&session.interrupt, &mut process_rk)?;
                    }
                    break;
                }

                // Switch this oversized tie group to a bounded forward scan over
                // `[start_slice][order_bytes] .. next_prefix([start_slice][order_bytes])`.
                let mut tie_prefix =
                    Vec::with_capacity(start_slice.len() + group.order.as_slice().len());
                tie_prefix.extend_from_slice(start_slice);
                tie_prefix.extend_from_slice(group.order.as_slice());
                let tie_end = next_prefix(&tie_prefix);
                let expected_order = &tie_prefix[start_slice.len()..];
                group.clear();

                let fwd_res = snap.for_each_in_range(
                    (Some(tie_prefix.as_slice()), tie_end.as_deref()),
                    false,
                    None,
                    |entry_key, _| -> SqlResult<bool> {
                        session.interrupt.check()?;
                        scanned += 1;
                        if scanned > MAX_INDEX_SCAN_ENTRIES {
                            bailed = true;
                            return Ok(false);
                        }
                        let row_key = entry_key
                            .get(tie_prefix.len()..)
                            .filter(|rk| !rk.is_empty())
                            .ok_or_else(|| SqlError::internal("corrupt index entry"))?;
                        let phys_rk: &[u8] = if db_prefix.is_empty() {
                            row_key
                        } else if db_prefix.len() + row_key.len() <= stack_rk.len() {
                            let p = db_prefix.len();
                            stack_rk[..p].copy_from_slice(db_prefix);
                            stack_rk[p..p + row_key.len()].copy_from_slice(row_key);
                            &stack_rk[..p + row_key.len()]
                        } else {
                            heap_rk.clear();
                            heap_rk.extend_from_slice(db_prefix);
                            heap_rk.extend_from_slice(row_key);
                            &heap_rk
                        };
                        if process_rk(phys_rk, expected_order)? {
                            limit_reached = true;
                            return Ok(false);
                        }
                        Ok(true)
                    },
                );
                match fwd_res {
                    Ok(()) => {}
                    Err(Ok(store_err)) => return Err(store_err.into()),
                    Err(Err(sql_err)) => return Err(sql_err),
                }
                if bailed || limit_reached {
                    break;
                }
                // All live rows in this tie group were emitted without reaching `eff_limit`:
                // continue the reverse scan strictly before `tie_prefix`.
                cur_end_buf = Some(tie_prefix);
            }
        }

        if bailed {
            return Ok(None);
        }
        session.on_own_branch(Ok(Some(emitted)))
    }

    #[allow(clippy::too_many_arguments)]
    fn run_pk_in(
        &self,
        session: &mut Session,
        params: FastParams<'_>,
        pk_type: FastKeyType,
        source: &PkInSource,
        desc: bool,
        limit: Option<u64>,
        offset: u64,
        emit: &mut impl FnMut(&[Value]) -> SqlResult<()>,
    ) -> SqlResult<Option<u64>> {
        // Zero-allocation fast path for single-column integer PKs on the default database:
        // ascending `i64` order matches ascending sort-key byte order identically.
        if pk_type == FastKeyType::Int && session.db_prefix.is_empty() {
            return self.run_pk_in_ints(session, params, source, desc, limit, offset, emit);
        }

        let mut keys: Vec<Vec<u8>> = Vec::new();
        match source {
            PkInSource::List(items) | PkInSource::AnyArray(items) => {
                keys.reserve(items.len());
                for item in items {
                    let Some(arg) = item else {
                        continue;
                    };
                    let Some(opt_val) = arg.eval_opt(params) else {
                        return Ok(None);
                    };
                    if let Some(val) = opt_val {
                        keys.push(encode_phys_row_key(&session.db_prefix, self.table_id, &val));
                    }
                }
            }
            PkInSource::AnyParam {
                idx,
                cast_int_range,
            } => {
                let Some(param) = params.get_value(*idx) else {
                    return Ok(None);
                };
                match param {
                    Value::Null => {
                        // `pk = ANY(NULL)` matches zero rows.
                    }
                    Value::Array(items) => {
                        if items.len() > MAX_IN_LIST_ITEMS {
                            return Ok(None);
                        }
                        keys.reserve(items.len());
                        for item in items {
                            let Some(opt_val) = coerce_array_item(item, pk_type, *cast_int_range)
                            else {
                                return Ok(None);
                            };
                            if let Some(val) = opt_val {
                                keys.push(encode_phys_row_key(
                                    &session.db_prefix,
                                    self.table_id,
                                    &val,
                                ));
                            }
                        }
                    }
                    _ => return Ok(None),
                }
            }
        }

        keys.sort_unstable();
        keys.dedup();
        if keys.len() > MAX_FAST_ROWS {
            return Ok(None);
        }

        let ver = self.scope.catalog_ver;
        if keys.is_empty() || limit == Some(0) || offset as usize >= keys.len() {
            if !session.fast_no_rows(ver)? {
                return Ok(None);
            }
            return Ok(Some(0));
        }
        if desc {
            keys.reverse();
        }

        let (snap, snap_ver) = session.store.read_branch_versioned(&session.branch)?;
        if snap_ver != ver || !session.is_branch_current() {
            return Ok(None);
        }
        if let Some(tx) = &mut session.tx {
            tx.used = true;
        }

        let mut skipped = 0u64;
        let mut emitted = 0u64;
        match &self.proj {
            MultiProj::Single(col) => {
                let col = *col;
                for phys_rk in &keys {
                    session.interrupt.check()?;
                    let found = snap
                        .get_with(phys_rk, |raw| self.decoder.decode_single(raw, col))
                        .map_err(SqlError::from)?;
                    let Some(val) = found else {
                        continue;
                    };
                    let val = val?;
                    if skipped < offset {
                        skipped += 1;
                        continue;
                    }
                    emit(std::slice::from_ref(&val))?;
                    emitted += 1;
                    if limit.is_some_and(|l| emitted >= l) {
                        break;
                    }
                }
            }
            MultiProj::Many {
                cols,
                identity_prefix,
            } => {
                let mask = self.decode_mask.as_slice(self.decode_max_col);
                let mut row_buf = ValueBuf::new(self.decode_max_col);
                let mut proj_buf = if *identity_prefix {
                    ValueBuf::new(0)
                } else {
                    ValueBuf::new(cols.len())
                };
                for phys_rk in &keys {
                    session.interrupt.check()?;
                    let found = snap
                        .get_with(phys_rk, |raw| {
                            self.decoder.decode_into_mask(
                                raw,
                                mask,
                                self.decode_max_col,
                                row_buf.as_mut_slice(),
                            )
                        })
                        .map_err(SqlError::from)?;
                    let Some(decoded) = found else {
                        continue;
                    };
                    decoded?;
                    if skipped < offset {
                        skipped += 1;
                        continue;
                    }
                    self.emit_from_buf(row_buf.as_slice(), proj_buf.as_mut_slice(), emit)?;
                    emitted += 1;
                    if limit.is_some_and(|l| emitted >= l) {
                        break;
                    }
                }
            }
        }

        session.on_own_branch(Ok(Some(emitted)))
    }

    #[allow(clippy::too_many_arguments)]
    fn run_pk_in_ints(
        &self,
        session: &mut Session,
        params: FastParams<'_>,
        source: &PkInSource,
        desc: bool,
        limit: Option<u64>,
        offset: u64,
        emit: &mut impl FnMut(&[Value]) -> SqlResult<()>,
    ) -> SqlResult<Option<u64>> {
        let mut stack_ints = [0i64; 16];
        let mut stack_len = 0usize;
        let mut heap_ints: Vec<i64> = Vec::new();
        let mut use_heap = false;
        let mut push_int = |n: i64| {
            if !use_heap && stack_len < stack_ints.len() {
                stack_ints[stack_len] = n;
                stack_len += 1;
            } else {
                if !use_heap {
                    heap_ints.reserve(stack_len + 16);
                    heap_ints.extend_from_slice(&stack_ints[..stack_len]);
                    use_heap = true;
                }
                heap_ints.push(n);
            }
        };

        match source {
            PkInSource::List(items) | PkInSource::AnyArray(items) => {
                for item in items {
                    let Some(arg) = item else {
                        continue;
                    };
                    let FastKeyArg::Int { arg, cast_range } = arg else {
                        return Ok(None);
                    };
                    let Some(opt_n) = arg.eval_opt(params) else {
                        return Ok(None);
                    };
                    if let Some(n) = opt_n {
                        if let Some((lo, hi)) = *cast_range
                            && !(lo..=hi).contains(&n)
                        {
                            return Ok(None);
                        }
                        push_int(n);
                    }
                }
            }
            PkInSource::AnyParam {
                idx,
                cast_int_range,
            } => {
                let Some(param) = params.get_value(*idx) else {
                    return Ok(None);
                };
                match param {
                    Value::Null => {}
                    Value::Array(items) => {
                        if items.len() > MAX_IN_LIST_ITEMS {
                            return Ok(None);
                        }
                        for item in items {
                            match item {
                                Value::Null => {}
                                Value::Int64(n) => {
                                    if let Some((lo, hi)) = *cast_int_range
                                        && !(lo..=hi).contains(n)
                                    {
                                        return Ok(None);
                                    }
                                    push_int(*n);
                                }
                                _ => return Ok(None),
                            }
                        }
                    }
                    _ => return Ok(None),
                }
            }
        }

        let ints: &mut [i64] = if use_heap {
            heap_ints.sort_unstable();
            heap_ints.dedup();
            &mut heap_ints
        } else {
            let s = &mut stack_ints[..stack_len];
            s.sort_unstable();
            let mut write = 0usize;
            for read in 0..s.len() {
                if write == 0 || s[read] != s[write - 1] {
                    s[write] = s[read];
                    write += 1;
                }
            }
            &mut stack_ints[..write]
        };

        if ints.len() > MAX_FAST_ROWS {
            return Ok(None);
        }

        let ver = self.scope.catalog_ver;
        if ints.is_empty() || limit == Some(0) || offset as usize >= ints.len() {
            if !session.fast_no_rows(ver)? {
                return Ok(None);
            }
            return Ok(Some(0));
        }
        if desc {
            ints.reverse();
        }

        let (snap, snap_ver) = session.store.read_branch_versioned(&session.branch)?;
        if snap_ver != ver || !session.is_branch_current() {
            return Ok(None);
        }
        if let Some(tx) = &mut session.tx {
            tx.used = true;
        }

        let mut skipped = 0u64;
        let mut emitted = 0u64;
        match &self.proj {
            MultiProj::Single(col) => {
                let col = *col;
                for &pk in ints.iter() {
                    session.interrupt.check()?;
                    let key = encode_row_key_i64_stack(self.table_id, pk);
                    let found = snap
                        .get_with(&key, |raw| self.decoder.decode_single(raw, col))
                        .map_err(SqlError::from)?;
                    let Some(val) = found else {
                        continue;
                    };
                    let val = val?;
                    if skipped < offset {
                        skipped += 1;
                        continue;
                    }
                    emit(std::slice::from_ref(&val))?;
                    emitted += 1;
                    if limit.is_some_and(|l| emitted >= l) {
                        break;
                    }
                }
            }
            MultiProj::Many {
                cols,
                identity_prefix,
            } => {
                let mask = self.decode_mask.as_slice(self.decode_max_col);
                let mut row_buf = ValueBuf::new(self.decode_max_col);
                let mut proj_buf = if *identity_prefix {
                    ValueBuf::new(0)
                } else {
                    ValueBuf::new(cols.len())
                };
                for &pk in ints.iter() {
                    session.interrupt.check()?;
                    let key = encode_row_key_i64_stack(self.table_id, pk);
                    let found = snap
                        .get_with(&key, |raw| {
                            self.decoder.decode_into_mask(
                                raw,
                                mask,
                                self.decode_max_col,
                                row_buf.as_mut_slice(),
                            )
                        })
                        .map_err(SqlError::from)?;
                    let Some(decoded) = found else {
                        continue;
                    };
                    decoded?;
                    if skipped < offset {
                        skipped += 1;
                        continue;
                    }
                    self.emit_from_buf(row_buf.as_slice(), proj_buf.as_mut_slice(), emit)?;
                    emitted += 1;
                    if limit.is_some_and(|l| emitted >= l) {
                        break;
                    }
                }
            }
        }

        session.on_own_branch(Ok(Some(emitted)))
    }

    #[inline]
    fn emit_from_buf(
        &self,
        row_buf: &[Value],
        proj_buf: &mut [Value],
        emit: &mut impl FnMut(&[Value]) -> SqlResult<()>,
    ) -> SqlResult<()> {
        match &self.proj {
            MultiProj::Single(col) => emit(std::slice::from_ref(&row_buf[*col])),
            MultiProj::Many {
                cols,
                identity_prefix: true,
            } => emit(&row_buf[..cols.len()]),
            MultiProj::Many {
                cols,
                identity_prefix: false,
            } => {
                for (dst, &ci) in proj_buf.iter_mut().zip(cols) {
                    dst.clone_from(&row_buf[ci]);
                }
                emit(proj_buf)
            }
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::parser::parse_one;
    use kvist_store::{KvistStore, SimIo, StoreConfig, SystemClock};
    use std::sync::Arc;

    fn test_store() -> KvistStore {
        KvistStore::open_with_io(
            Arc::new(SimIo::new()),
            Arc::new(SimIo::new()),
            Arc::new(SystemClock),
            StoreConfig::default(),
        )
        .unwrap()
    }

    fn compile_sql(session: &Session, sql: &str) -> Option<FastMultiPlan> {
        let stmt = parse_one(sql).unwrap();
        let Statement::Query(q) = &stmt else {
            return None;
        };
        FastMultiPlan::compile(session, &stmt, q, None, &[])
    }

    #[test]
    fn compiles_and_rejects_expected_shapes() {
        let store = test_store();
        let mut s = Session::new(store, "main");
        s.execute_sql(
            "CREATE TYPE status_e AS ENUM ('a', 'b');
             CREATE TABLE t (
                id INT8 PRIMARY KEY,
                email TEXT UNIQUE,
                user_id INT8,
                tag TEXT,
                st status_e,
                score DOUBLE PRECISION,
                created_at TIMESTAMPTZ
             );
             CREATE INDEX t_user ON t (user_id);
             CREATE INDEX t_user_tag ON t (user_id, tag);
             CREATE INDEX t_partial ON t (tag) WHERE user_id > 0;
             CREATE INDEX t_expr ON t (lower(email));
             CREATE INDEX t_st ON t (st);
             CREATE INDEX t_score ON t (score);
             CREATE INDEX t_ts ON t (created_at);
             CREATE VIEW v AS SELECT * FROM t;
             CREATE MATERIALIZED VIEW mv AS SELECT * FROM t;",
        )
        .unwrap();

        // Accepted shapes
        assert!(compile_sql(&s, "SELECT id, email FROM t WHERE email = $1").is_some());
        assert!(compile_sql(&s, "SELECT * FROM t WHERE user_id = $1 LIMIT 20").is_some());
        assert!(
            compile_sql(
                &s,
                "SELECT id FROM t WHERE user_id = $1 ORDER BY id DESC LIMIT 10"
            )
            .is_some()
        );
        assert!(
            compile_sql(
                &s,
                "SELECT id FROM t WHERE user_id = $1 AND tag = $2 LIMIT 5"
            )
            .is_some()
        );
        assert!(compile_sql(&s, "SELECT id FROM t WHERE created_at = $1 LIMIT 5").is_some());
        assert!(compile_sql(&s, "SELECT * FROM t WHERE id IN ($1, $2, $3)").is_some());
        assert!(compile_sql(&s, "SELECT * FROM t WHERE id = ANY($1)").is_some());
        assert!(
            compile_sql(
                &s,
                "SELECT * FROM t WHERE id = ANY($1::int8[]) ORDER BY id DESC"
            )
            .is_some()
        );

        // Rejected shapes
        // Non-unique index without LIMIT
        assert!(compile_sql(&s, "SELECT * FROM t WHERE user_id = $1").is_none());
        // Partial index only
        assert!(compile_sql(&s, "SELECT * FROM t WHERE tag = $1 LIMIT 5").is_none());
        // Enum index
        assert!(compile_sql(&s, "SELECT * FROM t WHERE st = $1 LIMIT 5").is_none());
        // Float index
        assert!(compile_sql(&s, "SELECT * FROM t WHERE score = $1 LIMIT 5").is_none());
        // FOR UPDATE
        assert!(compile_sql(&s, "SELECT * FROM t WHERE email = $1 FOR UPDATE").is_none());
        // View & materialized view
        assert!(compile_sql(&s, "SELECT * FROM v WHERE id IN (1, 2)").is_none());
        assert!(compile_sql(&s, "SELECT * FROM mv WHERE id IN (1, 2)").is_none());
        // ORDER BY non-index/non-PK column
        assert!(
            compile_sql(
                &s,
                "SELECT * FROM t WHERE user_id = $1 ORDER BY email LIMIT 5"
            )
            .is_none()
        );
        // ORDER BY shadowed by output alias
        assert!(
            compile_sql(
                &s,
                "SELECT user_id AS id FROM t WHERE user_id = $1 ORDER BY id DESC LIMIT 5"
            )
            .is_none()
        );
        // Literal LIMIT/OFFSET exceeding MAX_FAST_ROWS or negative
        assert!(compile_sql(&s, "SELECT * FROM t WHERE user_id = $1 LIMIT 200").is_none());
        assert!(
            compile_sql(&s, "SELECT * FROM t WHERE user_id = $1 LIMIT 100 OFFSET 50").is_none()
        );
        assert!(compile_sql(&s, "SELECT * FROM t WHERE user_id = $1 LIMIT -1").is_none());
        // Early-rejected non-qualifying shapes
        assert!(compile_sql(&s, "SELECT 1").is_none());
        assert!(compile_sql(&s, "SELECT COUNT(*) FROM t WHERE user_id = $1").is_none());
        assert!(compile_sql(&s, "SELECT id FROM t WHERE user_id > $1 LIMIT 5").is_none());
        assert!(
            compile_sql(
                &s,
                "SELECT a.id FROM t a JOIN t b ON a.user_id = b.id WHERE a.id = $1 LIMIT 5"
            )
            .is_none()
        );
        // Leading-prefix equality + ORDER BY trailing index columns
        s.execute_sql(
            "CREATE TABLE feed (
                id INT8 PRIMARY KEY,
                user_id INT4 NOT NULL,
                created_at TIMESTAMPTZ NOT NULL,
                opt_ts TIMESTAMPTZ,
                tag TEXT NOT NULL,
                score DOUBLE PRECISION,
                amount NUMERIC
             );
             CREATE INDEX feed_u_ts ON feed (user_id, created_at);
             CREATE INDEX feed_u_opt ON feed (user_id, opt_ts);
             CREATE INDEX feed_u_tag_ts ON feed (user_id, tag, created_at);
             CREATE INDEX feed_u_score ON feed (user_id, score);
             CREATE INDEX feed_u_amount ON feed (user_id, amount);",
        )
        .unwrap();
        assert!(
            compile_sql(
                &s,
                "SELECT id, created_at FROM feed WHERE user_id = $1 ORDER BY created_at DESC LIMIT 20"
            )
            .is_some()
        );
        assert!(
            compile_sql(
                &s,
                "SELECT id, created_at FROM feed WHERE user_id = $1 ORDER BY created_at ASC LIMIT $2 OFFSET $3"
            )
            .is_some()
        );
        assert!(
            compile_sql(
                &s,
                "SELECT id FROM feed WHERE user_id = $1 ORDER BY created_at DESC, id DESC LIMIT 10"
            )
            .is_some()
        );
        assert!(
            compile_sql(
                &s,
                "SELECT id FROM feed WHERE user_id = $1 ORDER BY tag DESC, created_at DESC LIMIT 10"
            )
            .is_some()
        );
        assert!(
            compile_sql(
                &s,
                "SELECT id FROM feed WHERE user_id = $1 AND tag = $2 ORDER BY created_at DESC LIMIT 10"
            )
            .is_some()
        );
        // Nullable order column: default NULLS order accepted, opposite rejected
        assert!(
            compile_sql(
                &s,
                "SELECT id FROM feed WHERE user_id = $1 ORDER BY opt_ts DESC NULLS FIRST LIMIT 10"
            )
            .is_some()
        );
        assert!(
            compile_sql(
                &s,
                "SELECT id FROM feed WHERE user_id = $1 ORDER BY opt_ts ASC NULLS LAST LIMIT 10"
            )
            .is_some()
        );
        assert!(
            compile_sql(
                &s,
                "SELECT id FROM feed WHERE user_id = $1 ORDER BY opt_ts DESC NULLS LAST LIMIT 10"
            )
            .is_none()
        );
        assert!(
            compile_sql(
                &s,
                "SELECT id FROM feed WHERE user_id = $1 ORDER BY opt_ts ASC NULLS FIRST LIMIT 10"
            )
            .is_none()
        );
        // Missing LIMIT, mixed direction, partial suffix, float/numeric order keys rejected
        assert!(
            compile_sql(
                &s,
                "SELECT id FROM feed WHERE user_id = $1 ORDER BY created_at DESC"
            )
            .is_none()
        );
        assert!(
            compile_sql(
                &s,
                "SELECT id FROM feed WHERE user_id = $1 ORDER BY tag DESC, created_at ASC LIMIT 10"
            )
            .is_none()
        );
        assert!(
            compile_sql(
                &s,
                "SELECT id FROM feed WHERE user_id = $1 ORDER BY tag DESC LIMIT 10"
            )
            .is_none()
        );
        assert!(
            compile_sql(
                &s,
                "SELECT id FROM feed WHERE user_id = $1 ORDER BY score DESC LIMIT 10"
            )
            .is_none()
        );
        assert!(
            compile_sql(
                &s,
                "SELECT id FROM feed WHERE user_id = $1 ORDER BY amount DESC LIMIT 10"
            )
            .is_none()
        );
        // RLS enabled
        s.execute_sql("ALTER TABLE t ENABLE ROW LEVEL SECURITY")
            .unwrap();
        assert!(compile_sql(&s, "SELECT id FROM t WHERE email = $1").is_none());
        assert!(compile_sql(&s, "SELECT id FROM t WHERE id IN (1, 2)").is_none());
    }

    #[test]
    fn live_order_matches_agrees_with_encode_sort_key() {
        let samples = vec![
            Value::Null,
            Value::Bool(false),
            Value::Bool(true),
            Value::Int64(i16::MIN as i64),
            Value::Int64(i16::MAX as i64),
            Value::Int64(i32::MIN as i64),
            Value::Int64(i32::MAX as i64),
            Value::Int64(i64::MIN),
            Value::Int64(i64::MAX),
            Value::Int64(-1),
            Value::Int64(0),
            Value::Int64(1),
            Value::Date(i32::MIN), // -infinity
            Value::Date(i32::MAX), // +infinity
            Value::Date(-1),
            Value::Date(0),
            Value::Date(19_800),
            Value::Uuid(uuid::Uuid::nil()),
            Value::Uuid(uuid::Uuid::max()),
            Value::Uuid(uuid::Uuid::parse_str("12345678-9abc-4def-8123-456789abcdef").unwrap()),
            Value::Timestamp(i64::MIN), // -infinity
            Value::Timestamp(i64::MAX), // +infinity
            Value::Timestamp(-1),
            Value::Timestamp(0),
            Value::Timestamp(1_700_000_000_000_000),
            Value::LocalTimestamp(i64::MIN), // -infinity
            Value::LocalTimestamp(i64::MAX), // +infinity
            Value::LocalTimestamp(-1),
            Value::LocalTimestamp(0),
            Value::LocalTimestamp(1_700_000_000_000_000),
            Value::Text(String::new()),
            Value::Text("alpha".into()),
            Value::Text("élan\0zero".into()),
        ];
        let mut scratch = Vec::new();
        for v in &samples {
            let mut expected = Vec::new();
            encode_sort_key(std::slice::from_ref(v), &mut expected);
            let row = std::slice::from_ref(v);
            assert!(
                live_order_matches(row, &[0], &expected, &mut scratch),
                "single-col mismatch for {v:?}"
            );
            // Flipping any byte must fail to match.
            let mut wrong = expected.clone();
            wrong[0] ^= 0x01;
            assert!(
                !live_order_matches(row, &[0], &wrong, &mut scratch),
                "mutated bytes unexpectedly matched {v:?}"
            );
        }
        // Multi-column order_cols agreement.
        let pair = [Value::Int64(42), Value::Timestamp(i64::MAX)];
        let mut expected_pair = Vec::new();
        encode_sort_key(&pair, &mut expected_pair);
        assert!(live_order_matches(
            &pair,
            &[0, 1],
            &expected_pair,
            &mut scratch
        ));
        let mut wrong_pair = expected_pair.clone();
        *wrong_pair.last_mut().unwrap() ^= 0x01;
        assert!(!live_order_matches(
            &pair,
            &[0, 1],
            &wrong_pair,
            &mut scratch
        ));
    }

    #[test]
    fn oversized_desc_tie_group_stays_on_fast_path_and_is_bounded() {
        let store = test_store();
        let mut s = Session::new(store, "main");
        s.execute_sql(
            "CREATE TABLE t (id INT8 PRIMARY KEY, u INT4 NOT NULL, d DATE NOT NULL);
             INSERT INTO t
               SELECT i, 1, DATE '2025-06-01' FROM generate_series(1, 5000) i;
             CREATE INDEX t_u_d ON t (u, d);",
        )
        .unwrap();

        for (sql, expected_first, expected_last) in [
            (
                "SELECT id FROM t WHERE u = $1 ORDER BY d DESC LIMIT 20",
                1i64,
                20i64,
            ),
            (
                "SELECT id FROM t WHERE u = $1 ORDER BY d DESC LIMIT 20 OFFSET 100",
                101i64,
                120i64,
            ),
        ] {
            let plan = compile_sql(&s, sql).unwrap();
            let mut ids = Vec::new();
            let count = plan
                .run(&mut s, FastParams::Ints(&[Some(1)]), &[], |row| {
                    let Value::Int64(id) = row[0] else { panic!() };
                    ids.push(id);
                    Ok(())
                })
                .unwrap();
            assert_eq!(
                count,
                Some(20),
                "must not bail out on 5,000-row tie group: {sql}"
            );
            assert_eq!(ids.first().copied(), Some(expected_first));
            assert_eq!(ids.last().copied(), Some(expected_last));
        }
    }
}
