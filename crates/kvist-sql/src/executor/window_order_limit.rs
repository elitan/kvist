//! Early-stop execution for ordered window queries with `LIMIT`:
//! `SELECT ..., f(...) OVER ([PARTITION BY ...] ORDER BY ...) FROM t [WHERE ...] ORDER BY ... LIMIT k [OFFSET o]`.
//!
//! When every window's `(PARTITION BY, ORDER BY)` aligns with a prefix of the outer `ORDER BY`
//! supported by the primary key or an index, we walk only `offset + limit + max_lookahead` rows
//! (finishing the last peer group so `RANGE` frames, `rank`, `lead`, and PK tie-breaking stay
//! bit-for-bit identical), sort the fetched rows by `row_key`, and run the existing window and
//! projection pipeline on that bounded prefix.

use super::exists::is_volatile;
use super::select::{Bindings, collect_windows, column_of, contains_srf, for_each_child};
use super::topk::MAX_TOPK_CAP;
use super::*;
use crate::interrupt::with_budget;
use crate::planner::{KeyValue, Predicates};

/// Maximum `lead` / `ROWS ... FOLLOWING` lookahead allowed on the early-stop path.
const MAX_LOOKAHEAD: usize = 1_024;

/// Small waste budget (matching PR #393) so selective unindexed `WHERE` clauses or huge peer
/// groups abort in <1 ms and fall back to the parallel full scan.
const MIN_WASTE_BUDGET: usize = 2_048;
const MAX_SMALL_WASTE_BUDGET: usize = 4_096;

#[cfg(test)]
thread_local! {
    /// Counts executions of the ordered-window early-stop path.
    pub(crate) static WINDOW_ORDER_LIMIT_HITS: Cell<usize> = const { Cell::new(0) };
    /// Forces the early-stop path off so tests can compare against the full-scan path.
    pub(crate) static DISABLE_WINDOW_ORDER_LIMIT: Cell<bool> = const { Cell::new(false) };
    /// Optional test hook invoked inside the budgeted scan block.
    pub(crate) static BEFORE_WINDOW_ORDER_SCAN: RefCell<Option<Box<dyn FnMut()>>> = const { RefCell::new(None) };
}

/// Calls that can depend on or mutate session state and must not run for fewer rows.
fn is_impure_call(call: &Expr, name: &str) -> bool {
    let lower = name.to_ascii_lowercase();
    is_volatile_call(call)
        || lower.contains("advisory_")
        || lower.starts_with("kvist_register_")
        || lower.starts_with("kvist_unregister_")
        || matches!(lower.as_str(), "set_config" | "currval" | "lastval")
}

/// True if `expr` has no volatile/session-mutating calls, subqueries, or SRFs anywhere inside.
pub(super) fn is_pure_tree(expr: &Expr) -> bool {
    let mut ok = match expr {
        Expr::Function { name, .. } => !is_impure_call(expr, name),
        Expr::Subquery(_) | Expr::Exists { .. } | Expr::InSubquery { .. } => false,
        _ => true,
    };
    if ok {
        ok = !is_volatile(expr) && !contains_srf(expr);
    }
    if ok {
        for_each_child(expr, &mut |e| ok = ok && is_pure_tree(e));
    }
    ok
}

/// Can `expr` (containing no window calls) be evaluated only for returned rows without risking a
/// missed runtime error on skipped rows? Matches the strict guard of PR #393.
pub(super) fn is_infallible_value_expr(expr: &Expr) -> bool {
    match expr {
        Expr::Literal(_) | Expr::Param(_) | Expr::Identifier(_) | Expr::CompoundIdent(_) => true,
        Expr::Unary {
            op: UnaryOp::Neg,
            expr: inner,
        } => match inner.as_ref() {
            Expr::Literal(Value::Int64(n)) => *n != i64::MIN,
            Expr::Literal(Value::Float64(_) | Value::Numeric(_)) => true,
            _ => false,
        },
        Expr::IsNull { expr, .. } => is_infallible_value_expr(expr),
        Expr::Unary {
            op: UnaryOp::Not,
            expr,
        } => is_infallible_value_expr(expr),
        Expr::Binary {
            left,
            op: BinaryOp::And | BinaryOp::Or,
            right,
        } => is_infallible_value_expr(left) && is_infallible_value_expr(right),
        Expr::Function {
            name,
            args,
            distinct: false,
            over: None,
            filter: None,
            order_by,
            ..
        } if order_by.is_empty() && name.eq_ignore_ascii_case("coalesce") => {
            args.iter().all(is_infallible_value_expr)
        }
        _ => false,
    }
}

/// Strict infallibility check for a projection expression that may contain window calls.
fn is_infallible_proj_expr(expr: &Expr) -> bool {
    match expr {
        Expr::Function { over: Some(_), .. } => true,
        Expr::Literal(_) | Expr::Param(_) | Expr::Identifier(_) | Expr::CompoundIdent(_) => true,
        Expr::Unary {
            op: UnaryOp::Neg,
            expr: inner,
        } => match inner.as_ref() {
            Expr::Literal(Value::Int64(n)) => *n != i64::MIN,
            Expr::Literal(Value::Float64(_) | Value::Numeric(_)) => true,
            _ => false,
        },
        Expr::IsNull { expr, .. } => is_infallible_proj_expr(expr),
        Expr::Unary {
            op: UnaryOp::Not,
            expr,
        } => is_infallible_proj_expr(expr),
        Expr::Binary {
            left,
            op: BinaryOp::And | BinaryOp::Or,
            right,
        } => is_infallible_proj_expr(left) && is_infallible_proj_expr(right),
        Expr::Function {
            name,
            args,
            distinct: false,
            over: None,
            filter: None,
            order_by,
            ..
        } if order_by.is_empty() && name.eq_ignore_ascii_case("coalesce") => {
            args.iter().all(is_infallible_proj_expr)
        }
        _ => false,
    }
}

fn expr_type(
    expr: &Expr,
    bindings: &Bindings,
    types: &[DataType],
    params: &[Value],
) -> Option<Option<DataType>> {
    match expr {
        Expr::Literal(Value::Null) => Some(None),
        Expr::Literal(v) => Some(Some(v.data_type())),
        Expr::Param(idx) => {
            let v = params.get(idx.checked_sub(1)?)?;
            Some((!v.is_null()).then(|| v.data_type()))
        }
        Expr::Identifier(_) | Expr::CompoundIdent(_) => {
            let i = column_of(expr, bindings)?;
            Some(Some(types[i].clone()))
        }
        Expr::Unary {
            op: UnaryOp::Neg,
            expr: inner,
        } => expr_type(inner, bindings, types, params),
        _ => None,
    }
}

fn is_exact_int(dt: &DataType) -> bool {
    matches!(
        dt,
        DataType::Int2 | DataType::Int4 | DataType::Int8 | DataType::Oid
    )
}

fn is_numeric_family(dt: &DataType) -> bool {
    matches!(
        dt,
        DataType::Int2
            | DataType::Int4
            | DataType::Int8
            | DataType::Oid
            | DataType::Numeric
            | DataType::Float4
            | DataType::Float8
    )
}

/// True if comparing `a` and `b` cannot trigger string parsing or type-coercion errors.
fn safe_comparable(a: &Option<DataType>, b: &Option<DataType>) -> bool {
    let (Some(a), Some(b)) = (a, b) else {
        return true;
    };
    if a == b {
        return true;
    }
    if is_exact_int(a) && is_exact_int(b) {
        return true;
    }
    if is_numeric_family(a) && is_numeric_family(b) {
        return true;
    }
    matches!(
        (a, b),
        (
            DataType::Date | DataType::Timestamp | DataType::Timestamptz,
            DataType::Date | DataType::Timestamp | DataType::Timestamptz
        )
    )
}

/// Strict infallibility check for a boolean predicate (`WHERE` or window `FILTER`).
pub(super) fn is_infallible_pred(
    expr: &Expr,
    bindings: &Bindings,
    types: &[DataType],
    params: &[Value],
) -> bool {
    match expr {
        Expr::Literal(Value::Bool(_) | Value::Null) => true,
        Expr::Param(idx) => params
            .get(idx.wrapping_sub(1))
            .is_some_and(|v| matches!(v, Value::Bool(_) | Value::Null)),
        Expr::Identifier(_) | Expr::CompoundIdent(_) => {
            column_of(expr, bindings).is_some_and(|i| types[i] == DataType::Bool)
        }
        Expr::IsNull { expr, .. } => is_infallible_value_expr(expr),
        Expr::Unary {
            op: UnaryOp::Not,
            expr,
        } => is_infallible_pred(expr, bindings, types, params),
        Expr::Binary {
            left,
            op: BinaryOp::And | BinaryOp::Or,
            right,
        } => {
            is_infallible_pred(left, bindings, types, params)
                && is_infallible_pred(right, bindings, types, params)
        }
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
        } => {
            is_infallible_value_expr(left)
                && is_infallible_value_expr(right)
                && expr_type(left, bindings, types, params)
                    .zip(expr_type(right, bindings, types, params))
                    .is_some_and(|(lt, rt)| safe_comparable(&lt, &rt))
        }
        Expr::Binary {
            left,
            op: BinaryOp::Like | BinaryOp::ILike,
            right,
        } => {
            is_infallible_value_expr(left)
                && is_infallible_value_expr(right)
                && expr_type(left, bindings, types, params)
                    .is_some_and(|t| t.is_none_or(|dt| dt == DataType::Text))
                && expr_type(right, bindings, types, params)
                    .is_some_and(|t| t.is_none_or(|dt| dt == DataType::Text))
        }
        Expr::Between {
            expr, low, high, ..
        } => {
            is_infallible_value_expr(expr)
                && is_infallible_value_expr(low)
                && is_infallible_value_expr(high)
                && expr_type(expr, bindings, types, params)
                    .zip(expr_type(low, bindings, types, params))
                    .zip(expr_type(high, bindings, types, params))
                    .is_some_and(|((et, lt), ht)| {
                        safe_comparable(&et, &lt) && safe_comparable(&et, &ht)
                    })
        }
        Expr::InList { expr, list, .. } => {
            if !is_infallible_value_expr(expr) {
                return false;
            }
            let Some(et) = expr_type(expr, bindings, types, params) else {
                return false;
            };
            list.iter().all(|item| {
                is_infallible_value_expr(item)
                    && expr_type(item, bindings, types, params)
                        .is_some_and(|it| safe_comparable(&et, &it))
            })
        }
        _ => false,
    }
}

/// Extract a constant integer from a literal, negated literal, or bound parameter.
pub(super) fn const_i64(expr: &Expr, params: &[Value]) -> Option<i64> {
    match expr {
        Expr::Literal(Value::Int64(n)) => Some(*n),
        Expr::Unary {
            op: UnaryOp::Neg,
            expr: inner,
        } => match inner.as_ref() {
            Expr::Literal(Value::Int64(n)) => n.checked_neg(),
            _ => None,
        },
        Expr::Param(idx) => match params.get(idx.checked_sub(1)?)? {
            Value::Int64(n) => Some(*n),
            _ => None,
        },
        _ => None,
    }
}

/// Non-negative constant frame offset for `ROWS` / `GROUPS`.
fn const_frame_offset(expr: &Expr, params: &[Value]) -> Option<usize> {
    let n = const_i64(expr, params)?;
    usize::try_from(n).ok()
}

/// Check frame bounds and return how many rows past row `K - 1` the frame may inspect.
/// Returns `None` if the frame needs the rest of the partition or can fail dynamically.
fn frame_lookahead(frame: Option<&WindowFrame>, params: &[Value]) -> Option<usize> {
    let Some(f) = frame else {
        // Default RANGE BETWEEN UNBOUNDED PRECEDING AND CURRENT ROW: peers only, 0 rows beyond.
        return Some(0);
    };
    if f.by_rows {
        match &f.start {
            FrameBound::UnboundedPreceding | FrameBound::CurrentRow => {}
            FrameBound::Preceding(e) => {
                const_frame_offset(e, params)?;
            }
            FrameBound::Following(e) => {
                if const_frame_offset(e, params)? > MAX_LOOKAHEAD {
                    return None;
                }
            }
            FrameBound::UnboundedFollowing => return None,
        }
        return match &f.end {
            FrameBound::UnboundedFollowing => None,
            FrameBound::UnboundedPreceding | FrameBound::CurrentRow => Some(0),
            FrameBound::Preceding(e) => {
                const_frame_offset(e, params)?;
                Some(0)
            }
            FrameBound::Following(e) => {
                let d = const_frame_offset(e, params)?;
                (d <= MAX_LOOKAHEAD).then_some(d)
            }
        };
    }
    if f.by_groups {
        match &f.start {
            FrameBound::UnboundedPreceding | FrameBound::CurrentRow => {}
            FrameBound::Preceding(e) => {
                const_frame_offset(e, params)?;
            }
            FrameBound::Following(_) | FrameBound::UnboundedFollowing => return None,
        }
        return match &f.end {
            FrameBound::UnboundedPreceding | FrameBound::CurrentRow => Some(0),
            FrameBound::Preceding(e) => {
                const_frame_offset(e, params)?;
                Some(0)
            }
            FrameBound::Following(_) | FrameBound::UnboundedFollowing => None,
        };
    }
    // RANGE: only UNBOUNDED PRECEDING / CURRENT ROW (value bounds can error on type/overflow).
    match (&f.start, &f.end) {
        (
            FrameBound::UnboundedPreceding | FrameBound::CurrentRow,
            FrameBound::UnboundedPreceding | FrameBound::CurrentRow,
        ) => Some(0),
        _ => None,
    }
}

/// Validate a single window call and return its required lookahead in rows, or `None` if it must
/// stay on the general path.
#[allow(clippy::too_many_arguments)]
fn window_lookahead(
    session: &Session,
    call: &Expr,
    bindings: &Bindings,
    types: &[DataType],
    params: &[Value],
    ctes: &CteMap,
) -> Option<usize> {
    let Expr::Function {
        name,
        args,
        distinct: false,
        over: Some(spec),
        filter,
        order_by,
        ..
    } = call
    else {
        return None;
    };
    if !order_by.is_empty() || spec.order_by.is_empty() {
        return None;
    }
    // Reject nested window calls (SQL error handled by the general path).
    if args.iter().any(contains_window) || filter.as_deref().is_some_and(contains_window) {
        return None;
    }
    if let Some(f) = filter
        && !is_infallible_pred(f, bindings, types, params)
    {
        return None;
    }
    let lower = name.to_ascii_lowercase();
    let is_agg = is_agg_name(&lower);
    if filter.is_some() && !is_agg {
        return None;
    }
    match lower.as_str() {
        "row_number" | "rank" | "dense_rank" => args.is_empty().then_some(0),
        "lag" | "lead" => {
            if args.is_empty() || args.len() > 3 {
                return None;
            }
            if !is_infallible_value_expr(&args[0]) {
                return None;
            }
            if args.len() == 3 && !is_infallible_value_expr(&args[2]) {
                return None;
            }
            let offset = if args.len() >= 2 {
                const_i64(&args[1], params)?
            } else {
                1
            };
            let ahead = if lower == "lead" {
                offset
            } else {
                offset.checked_neg()?
            };
            if ahead <= 0 {
                Some(0)
            } else {
                let d = usize::try_from(ahead).ok()?;
                (d <= MAX_LOOKAHEAD).then_some(d)
            }
        }
        "first_value" | "last_value" => {
            if args.len() != 1 || !is_infallible_value_expr(&args[0]) {
                return None;
            }
            frame_lookahead(spec.frame.as_deref(), params)
        }
        "nth_value" => {
            if args.len() != 2 || !is_infallible_value_expr(&args[0]) {
                return None;
            }
            let k = const_i64(&args[1], params)?;
            if k <= 0 {
                return None;
            }
            frame_lookahead(spec.frame.as_deref(), params)
        }
        "count" => {
            let arg_ok = match args.as_slice() {
                [] | [Expr::Wildcard] => true,
                [a] => is_infallible_value_expr(a),
                _ => false,
            };
            if !arg_ok {
                return None;
            }
            frame_lookahead(spec.frame.as_deref(), params)
        }
        "sum" | "avg" => {
            let [a] = args.as_slice() else {
                return None;
            };
            if !is_infallible_value_expr(a) {
                return None;
            }
            let ty = session.with_types(bindings, types, ctes, |env| static_type(a, env))?;
            if !is_numeric_family(&ty) {
                return None;
            }
            frame_lookahead(spec.frame.as_deref(), params)
        }
        "min" | "max" => {
            let [a] = args.as_slice() else {
                return None;
            };
            if !is_infallible_value_expr(a) {
                return None;
            }
            session.with_types(bindings, types, ctes, |env| static_type(a, env))?;
            frame_lookahead(spec.frame.as_deref(), params)
        }
        "bool_and" | "bool_or" => {
            let [a] = args.as_slice() else {
                return None;
            };
            if !is_infallible_value_expr(a) {
                return None;
            }
            let ty = session.with_types(bindings, types, ctes, |env| static_type(a, env))?;
            if ty != DataType::Bool {
                return None;
            }
            frame_lookahead(spec.frame.as_deref(), params)
        }
        _ => None,
    }
}

/// Column index in `table` if `expr` is a plain reference to one of its columns.
pub(super) fn table_col(expr: &Expr, table: &TableSchema, alias: Option<&str>) -> Option<usize> {
    extract_col_for_scan(expr, table, alias).and_then(|name| table.col_index(name))
}

/// Columns fixed to a single exact value (or NULL) by top-level `WHERE` equalities.
fn fixed_where_cols(
    where_clause: Option<&Expr>,
    table: &TableSchema,
    alias: Option<&str>,
) -> Vec<usize> {
    let Some(wc) = where_clause else {
        return Vec::new();
    };
    let found = Predicates::of_without_prefixes(wc, table, alias);
    let mut fixed = Vec::new();
    for (i, col) in table.columns.iter().enumerate() {
        // Floats (-0.0 vs 0.0) and numerics (1.0 vs 1.00) can hold distinct bit patterns for equal values.
        let is_exact_type = !matches!(
            col.data_type,
            DataType::Float4 | DataType::Float8 | DataType::Numeric
        );
        match found.key_value(&col.name) {
            Some(KeyValue::Null) => fixed.push(i),
            Some(KeyValue::Equal(_)) if is_exact_type => fixed.push(i),
            _ => {}
        }
    }
    fixed
}

/// Check that a window's `(PARTITION BY, ORDER BY)` aligns with a prefix of `scan_order`.
/// Returns `(depth, seen_cols)` where `depth` is how many leading `scan_order` entries define this
/// window's peer group, or `None`.
fn align_window_with_order(
    spec: &WindowSpec,
    scan_order: &[OrderByExpr],
    fixed_cols: &[usize],
    table: &TableSchema,
    alias: Option<&str>,
) -> Option<(usize, Vec<usize>)> {
    // Resolve PARTITION BY to distinct non-fixed column indices.
    let mut unfixed_part = Vec::new();
    for e in &spec.partition_by {
        let c = table_col(e, table, alias)?;
        if !fixed_cols.contains(&c) && !unfixed_part.contains(&c) {
            unfixed_part.push(c);
        }
    }

    // Resolve ORDER BY of the window to plain table columns.
    let mut win_order = Vec::new();
    let mut seen_win = fixed_cols.to_vec();
    seen_win.extend_from_slice(&unfixed_part);
    for ob in &spec.order_by {
        let c = table_col(&ob.expr, table, alias)?;
        if seen_win.contains(&c) {
            continue;
        }
        seen_win.push(c);
        win_order.push((c, ob.asc, ob.nulls_first.unwrap_or(!ob.asc)));
    }

    // Walk scan_order: first match every unfixed partition column (in any order/direction), then
    // match win_order in exact order, direction, and NULL placement.
    let mut matched_part = Vec::with_capacity(unfixed_part.len());
    let mut seen_q = fixed_cols.to_vec();
    let mut q_idx = 0usize;

    while matched_part.len() < unfixed_part.len() {
        let ob = scan_order.get(q_idx)?;
        let c = table_col(&ob.expr, table, alias)?;
        q_idx += 1;
        if seen_q.contains(&c) {
            continue;
        }
        if !unfixed_part.contains(&c) {
            return None;
        }
        seen_q.push(c);
        matched_part.push(c);
    }

    let mut w_idx = 0usize;
    while w_idx < win_order.len() {
        let ob = scan_order.get(q_idx)?;
        let c = table_col(&ob.expr, table, alias)?;
        q_idx += 1;
        if seen_q.contains(&c) {
            continue;
        }
        let (wc, wasc, wnf) = win_order[w_idx];
        let col = &table.columns[c];
        let has_nulls = col.nullable && !table.primary_key.contains(&c);
        let qnf = ob.nulls_first.unwrap_or(!ob.asc);
        if c != wc || ob.asc != wasc || (has_nulls && qnf != wnf) {
            return None;
        }
        seen_q.push(c);
        w_idx += 1;
    }

    (q_idx > 0).then_some((q_idx, seen_q))
}

/// True if the outer `ORDER BY` entries after `depth` cannot reorder ties differently from
/// ascending `row_key` order (required when a window looks ahead past its current row).
fn tail_matches_row_key_order(
    scan_order: &[OrderByExpr],
    depth: usize,
    seen_prefix: &[usize],
    table: &TableSchema,
    alias: Option<&str>,
) -> bool {
    let tail = &scan_order[depth..];
    // Collect distinct non-redundant columns remaining after the window's own prefix.
    let mut rem: Vec<(usize, bool)> = Vec::new();
    let mut seen = seen_prefix.to_vec();
    for ob in tail {
        let Some(c) = table_col(&ob.expr, table, alias) else {
            return false;
        };
        if seen.contains(&c) {
            continue;
        }
        seen.push(c);
        rem.push((c, ob.asc));
    }
    if rem.is_empty() {
        return true;
    }
    if !table.has_pk_row_key() {
        return false;
    }
    // Row keys compare in SQL ASC order only when every PK column has exact sortable keys.
    let pk_sortable = table.primary_key.iter().all(|&c| {
        let col = &table.columns[c];
        ordered::is_sortable_column(col)
            && !matches!(
                col.data_type,
                DataType::Float4 | DataType::Float8 | DataType::Numeric
            )
    });
    if !pk_sortable {
        return false;
    }
    let remaining_pk: Vec<usize> = table
        .primary_key
        .iter()
        .copied()
        .filter(|c| !seen_prefix.contains(c))
        .collect();
    if rem.len() < remaining_pk.len() {
        return false;
    }
    // Leading tail columns must cover the full primary key ascending in PK order; anything after
    // the full PK cannot break ties.
    rem.iter()
        .zip(&remaining_pk)
        .all(|(&(c, asc), &pk)| c == pk && asc)
}

impl Session {
    /// Try executing a `LIMIT`-bounded query whose windows all align with an indexed `ORDER BY`
    /// by scanning only the required prefix (plus lookahead and complete trailing peer group).
    /// Returns `Ok(None)` to fall back to the general path.
    #[inline(never)]
    #[allow(clippy::too_many_arguments)]
    pub(super) fn try_exec_ordered_window_limit(
        &self,
        body: &SetExpr,
        plan: &OutputPlan,
        order_by: &[OrderByExpr],
        scan_order: &[OrderByExpr],
        enum_keys: &[Option<EnumType>],
        (lim_val, off_val): (Option<usize>, usize),
        limit_hint: Option<usize>,
        params: &[Value],
        ctes: &CteMap,
    ) -> SqlResult<Option<QueryResult>> {
        #[cfg(test)]
        if DISABLE_WINDOW_ORDER_LIMIT.get() {
            return Ok(None);
        }
        let SetExpr::Select(sel) = body else {
            return Ok(None);
        };
        let (Some(lim), Some(cap)) = (lim_val, limit_hint) else {
            return Ok(None);
        };
        if cap > MAX_TOPK_CAP
            || !(self.in_statement || self.tx.is_some())
            || !self.outer().is_empty()
            || self.is_tracking_reads()
            || self.needs_ctid.get()
            || self.read_all_columns.get()
            || sel.distinct
            || !sel.distinct_on.is_empty()
            || !sel.group_by.is_empty()
            || sel.having.is_some()
            || has_aggregates(sel)
            || sel.from.len() != 1
            || !sel.joins.is_empty()
            || scan_order.is_empty()
            || !enum_keys.iter().all(Option::is_none)
            || plan.sort.iter().any(|k| matches!(k, SortKey::Expr))
            || scan_order.iter().any(|ob| contains_window(&ob.expr))
            || sel
                .where_clause
                .as_ref()
                .is_some_and(|wc| !is_pure_tree(wc))
        {
            return Ok(None);
        }

        // Collect all window expressions and reject non-window queries or impure/fallible projections.
        let mut win_exprs: Vec<Expr> = Vec::new();
        for item in &sel.projection {
            if let SelectItem::Expr { expr, .. } = item {
                if !is_pure_tree(expr) || !is_infallible_proj_expr(expr) {
                    return Ok(None);
                }
                collect_windows(expr, &mut win_exprs);
            }
        }
        if win_exprs.is_empty() {
            return Ok(None);
        }

        let Some((qual, table)) = self.plain_table(&sel.from[0], ctes)? else {
            return Ok(None);
        };
        let alias = match &sel.from[0] {
            TableFactor::Table { alias, .. } => alias.as_deref(),
            _ => None,
        };
        let names = column_bindings(&table, qual);
        let types = column_types(&table);

        // Apply enum ordering rewrites (no-op when no enum columns exist) and resolve WHERE.
        let sel_cow = self.with_enum_order(sel, params, ctes)?;
        let sel = sel_cow.as_ref();
        let resolved_where = match &sel.where_clause {
            Some(wc) => {
                if !is_infallible_pred(wc, &names, &types, params) {
                    return Ok(None);
                }
                Some(self.resolve_condition(wc, "WHERE", &names, &types, ctes)?)
            }
            None => None,
        };
        let folded_where = resolved_where
            .as_deref()
            .map(|c| self.condition_for_indexes((&table, qual), c, params));
        let wc = folded_where.as_deref();

        // Re-collect windows from the enum-rewritten select list and validate each one.
        win_exprs.clear();
        for item in &sel.projection {
            if let SelectItem::Expr { expr, .. } = item {
                collect_windows(expr, &mut win_exprs);
            }
        }
        let fixed_cols = fixed_where_cols(wc, &table, alias);
        let mut max_lookahead = 0usize;
        let mut min_group_depth = usize::MAX;
        for w in &win_exprs {
            let Some(ahead) = window_lookahead(self, w, &names, &types, params, ctes) else {
                return Ok(None);
            };
            max_lookahead = max_lookahead.max(ahead);
            let Expr::Function {
                over: Some(spec), ..
            } = w
            else {
                return Ok(None);
            };
            let Some((depth, seen_cols)) =
                align_window_with_order(spec, scan_order, &fixed_cols, &table, alias)
            else {
                return Ok(None);
            };
            if ahead > 0
                && !tail_matches_row_key_order(scan_order, depth, &seen_cols, &table, alias)
            {
                return Ok(None);
            }
            min_group_depth = min_group_depth.min(depth);
        }
        // Every window must have a known static type so a page with only NULLs cannot infer a
        // different column type than a full scan.
        let all_typed = win_exprs.iter().all(|w| {
            self.with_types(&names, &types, ctes, |env| static_type(w, env))
                .is_some()
        });
        if !all_typed {
            return Ok(None);
        }
        let prefix_order = &scan_order[..min_group_depth];
        if self.limit_depends_on_time(wc, prefix_order, (&table, alias), params) {
            return Ok(None);
        }

        let need_rows = if lim == 0 {
            0
        } else {
            cap.saturating_add(max_lookahead)
        };
        if need_rows > MAX_TOPK_CAP {
            return Ok(None);
        }

        // Skip tiny tables or huge offsets where walking an index does not beat a full scan.
        let rough_rows = self.rough_rows(&table)?;
        if lim > 0 && rough_rows > 0 && rough_rows / 4 <= need_rows as u64 {
            return Ok(None);
        }

        // LIMIT 0: no rows needed; every window already has a known static type.
        if lim == 0 {
            let resolved_sel = self.resolve_select(sel, &names, &types, ctes)?;
            let (mut cols, _) = self.project_items(
                &resolved_sel.projection,
                &names,
                &types,
                Vec::new(),
                None,
                params,
                ctes,
            )?;
            let width = cols.len().saturating_sub(plan.hidden.len());
            if !cols.is_empty() {
                plan.check_width(width)?;
            }
            if !plan.hidden.is_empty() {
                cols.truncate(width);
            }
            #[cfg(test)]
            WINDOW_ORDER_LIMIT_HITS.set(WINDOW_ORDER_LIMIT_HITS.get() + 1);
            return Ok(Some(QueryResult::rows(cols, Vec::new())));
        }

        let waste_budget = if need_rows <= 512 {
            need_rows
                .saturating_mul(16)
                .clamp(MIN_WASTE_BUDGET, MAX_SMALL_WASTE_BUDGET)
        } else {
            need_rows.saturating_mul(4).min(MAX_TOPK_CAP)
        };
        let row_budget = (waste_budget as u64)
            .saturating_add(need_rows as u64)
            .max(MIN_WASTE_BUDGET as u64);
        let scan_budget = (rough_rows / 8).max(1);

        let tracks_reads =
            (self.tx.as_ref()).is_some_and(|tx| tx.isolation == IsolationLevel::Serializable);

        let used = UsedNames::of(sel, scan_order, &[]);
        let mut columns = used.columns_of(qual, &table);
        if let Some(where_clause) = wc {
            let all = || Columns::new(table.id, vec![true; table.columns.len()]);
            columns = Some(columns.unwrap_or_else(all).with_filter(LazyFilter {
                where_clause,
                table: &table,
                names: &names,
                params,
                made: OnceLock::new(),
            }));
        }

        // Walk the planned index/PK prefix under a strict row & waste budget.
        let walked = self.try_plan(|| {
            let res = with_budget(row_budget, scan_budget, || {
                #[cfg(test)]
                BEFORE_WINDOW_ORDER_SCAN.with_borrow_mut(|hook| {
                    if let Some(f) = hook.as_mut() {
                        f();
                    }
                });
                self.with_scan_view(|view| {
                    let stats_lookup = self.stats_lookup();
                    let planning = Planning {
                        view,
                        env: &RowEnv::empty(params, &self.branch),
                        interrupt: &self.interrupt,
                        max_lookup_cost: u64::MAX,
                        known_rows: &[],
                        stats: Some(&stats_lookup),
                    };
                    let base = plan_table_scan(
                        &planning,
                        &table,
                        alias,
                        wc,
                        prefix_order,
                        Some(need_rows),
                    )?;
                    let Some(mut scan) = ordered::plan_ordered_scan(
                        Some(&planning),
                        &table,
                        alias,
                        wc,
                        prefix_order,
                        Some(need_rows),
                        &base,
                    )?
                    else {
                        return Ok(None);
                    };
                    if !scan.sorted {
                        return Ok(None);
                    }
                    // Keep SERIALIZABLE read sets free of wasted index probes on fallback.
                    if tracks_reads && scan.other.is_some() && !scan.starts_at_lookup() {
                        return Ok(None);
                    }
                    scan.for_window_prefix(waste_budget);

                    let columns_view = columns.map(|c| RowColumnsView::new(view, &table, c));
                    let row_view: &dyn KvView = match &columns_view {
                        Some(v) => v,
                        None => view,
                    };
                    let empty_ctes = CteMap::new();
                    let Some(mut walked) = ordered::run(
                        self,
                        &scan,
                        row_view,
                        &table,
                        alias,
                        wc,
                        params,
                        &empty_ctes,
                        0,
                        false,
                    )?
                    else {
                        return Ok(None);
                    };
                    self.count_read(view, table.id, Some(walked.seen))?;
                    // Match full-scan ascending row_key order (PK or implicit rowid) for exact tie
                    // stability in eval_window and sort_query_rows.
                    walked.rows.sort_by(|(a, _), (b, _)| a.cmp(b));
                    Ok(Some(
                        walked
                            .rows
                            .into_iter()
                            .map(|(_, row)| row)
                            .collect::<Vec<_>>(),
                    ))
                })
            });
            match res {
                Ok(rows) => Ok(rows),
                // Only budget exhaustion falls back quietly; real cancel/timeout/store errors go through.
                Err(e) if e.sqlstate() == "57014" => self.if_retry_may_help(e).map(|()| None),
                Err(e) => Err(e),
            }
        })?;

        let Some(rows) = walked else {
            return Ok(None);
        };

        // Run the normal window + projection + sort + OFFSET/LIMIT pipeline on the bounded prefix.
        let resolved_sel = self.resolve_select(sel, &names, &types, ctes)?;
        let (mut cols, mut out_rows) = self.project_items(
            &resolved_sel.projection,
            &names,
            &types,
            rows,
            None,
            params,
            ctes,
        )?;
        let width = cols.len().saturating_sub(plan.hidden.len());
        if !cols.is_empty() {
            plan.check_width(width)?;
        }
        if !plan.sort.is_empty() {
            out_rows = self.sort_query_rows(
                out_rows,
                &cols,
                &plan.sort,
                order_by,
                enum_keys,
                width,
                Some((lim, off_val)),
                params,
                ctes,
            )?;
        }
        if !plan.hidden.is_empty() {
            cols.truncate(width);
            out_rows.iter_mut().for_each(|row| row.truncate(width));
        }
        if off_val > 0 {
            if off_val >= out_rows.len() {
                out_rows.clear();
            } else {
                out_rows.drain(0..off_val);
            }
        }
        out_rows.truncate(lim);

        #[cfg(test)]
        WINDOW_ORDER_LIMIT_HITS.set(WINDOW_ORDER_LIMIT_HITS.get() + 1);
        Ok(Some(QueryResult::rows(cols, out_rows)))
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::parser::parse_one;
    use kvist_store::{SimIo, StoreConfig, SystemClock};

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

    fn assert_matches_old(s: &mut Session, sql: &str, expect_hit: bool) {
        WINDOW_ORDER_LIMIT_HITS.set(0);
        let got = exec(s, sql);
        let hits = WINDOW_ORDER_LIMIT_HITS.get();
        if expect_hit {
            assert_eq!(hits, 1, "expected fast path hit for: {sql}");
        } else {
            assert_eq!(hits, 0, "expected fallback for: {sql}");
        }
        DISABLE_WINDOW_ORDER_LIMIT.set(true);
        let want = exec(s, sql);
        DISABLE_WINDOW_ORDER_LIMIT.set(false);
        assert_eq!(got.columns, want.columns, "columns mismatch: {sql}");
        assert_eq!(got.rows, want.rows, "rows mismatch: {sql}");
    }

    #[test]
    fn core_windows_frames_and_partitions_match_old_path() {
        let store = new_store();
        let mut s = Session::new(store, "main");
        // Keep OFFSET 500 comfortably below a quarter of the estimated
        // table size, even when row versions change the leaf page density.
        s.execute_sql(
            "CREATE TABLE t (
                id INT8 PRIMARY KEY,
                a INT8,
                b INT8,
                x INT8,
                flag BOOL,
                label TEXT
            );
            INSERT INTO t SELECT
                i,
                CASE WHEN i % 15 = 0 THEN NULL ELSE (i - 1) % 20 END,
                CASE WHEN i % 17 = 0 THEN NULL ELSE ((i * 7919) % 400) / 4 END,
                CASE WHEN i % 11 = 0 THEN NULL ELSE (i % 50) + 1 END,
                i % 3 = 0,
                CASE WHEN i % 13 = 0 THEN NULL ELSE 'åäö-' || (i % 30) END
            FROM generate_series(1, 3200) i;
            CREATE INDEX idx_b ON t (b);
            CREATE INDEX idx_ab ON t (a, b);
            CREATE INDEX idx_label ON t (label);",
        )
        .unwrap();

        for sql in [
            "SELECT id, row_number() OVER (ORDER BY id) FROM t ORDER BY id LIMIT 10",
            "SELECT id, row_number() OVER (ORDER BY id) FROM t ORDER BY id LIMIT 10 OFFSET 100",
            "SELECT id, row_number() OVER (ORDER BY id DESC) FROM t ORDER BY id DESC LIMIT 10",
            "SELECT id, b, rank() OVER (ORDER BY b), dense_rank() OVER (ORDER BY b) FROM t ORDER BY b LIMIT 15 OFFSET 20",
            "SELECT id, b, rank() OVER (ORDER BY b DESC), dense_rank() OVER (ORDER BY b DESC) FROM t ORDER BY b DESC LIMIT 15 OFFSET 20",
            "SELECT id, b, sum(x) OVER (ORDER BY b), count(x) OVER (ORDER BY b), min(x) OVER (ORDER BY b), max(x) OVER (ORDER BY b), avg(x) OVER (ORDER BY b) FROM t ORDER BY b LIMIT 15",
            "SELECT id, bool_and(flag) OVER (ORDER BY id), bool_or(flag) OVER (ORDER BY id) FROM t ORDER BY id LIMIT 10",
            "SELECT id, lag(x) OVER (ORDER BY id), lag(x, 3, -1) OVER (ORDER BY id), lead(x) OVER (ORDER BY id), lead(x, 4, 0) OVER (ORDER BY id) FROM t ORDER BY id LIMIT 12 OFFSET 5",
            "SELECT id, b, lag(x, 2) OVER (ORDER BY b DESC), lead(x, 3, -9) OVER (ORDER BY b DESC) FROM t ORDER BY b DESC LIMIT 12",
            "SELECT id, b, first_value(x) OVER (ORDER BY b), last_value(x) OVER (ORDER BY b), nth_value(x, 2) OVER (ORDER BY b) FROM t ORDER BY b LIMIT 12",
            "SELECT id, sum(x) OVER (ORDER BY id ROWS BETWEEN 2 PRECEDING AND 3 FOLLOWING) FROM t ORDER BY id LIMIT 10 OFFSET 5",
            "SELECT id, b, sum(x) OVER (ORDER BY b GROUPS BETWEEN 1 PRECEDING AND CURRENT ROW EXCLUDE CURRENT ROW) FROM t ORDER BY b LIMIT 12",
            "SELECT id, count(*) FILTER (WHERE x > 25) OVER (ORDER BY id) FROM t ORDER BY id LIMIT 10",
            "SELECT id, a, b, row_number() OVER (PARTITION BY a ORDER BY b), sum(x) OVER (PARTITION BY a ORDER BY b) FROM t ORDER BY a, b LIMIT 15 OFFSET 30",
            "SELECT id, a, b, row_number() OVER (PARTITION BY a ORDER BY b DESC) FROM t ORDER BY a DESC, b DESC LIMIT 15",
            "SELECT id, a, b, row_number() OVER (PARTITION BY a ORDER BY b) FROM t WHERE a = 5 ORDER BY b LIMIT 10",
            "SELECT id, b, row_number() OVER (ORDER BY b NULLS FIRST) FROM t ORDER BY b NULLS FIRST LIMIT 12",
            "SELECT id, b, row_number() OVER (ORDER BY b DESC NULLS LAST) FROM t ORDER BY b DESC NULLS LAST LIMIT 12",
            "SELECT id, label, row_number() OVER (ORDER BY label) FROM t ORDER BY label LIMIT 12",
            // Multiple compatible windows with different depths & lookahead
            "SELECT id, b, sum(x) OVER (ORDER BY b), row_number() OVER (ORDER BY b, id), lead(x, 5) OVER (ORDER BY b) FROM t ORDER BY b, id LIMIT 15",
            // Hidden ORDER BY column & aliased columns
            "SELECT row_number() OVER (ORDER BY id) FROM t ORDER BY id LIMIT 10",
            "SELECT id AS b, b AS id, row_number() OVER (ORDER BY b) FROM t ORDER BY id LIMIT 10",
            // LIMIT 0, empty match, and OFFSET past end
            "SELECT id, row_number() OVER (ORDER BY id), sum(x) OVER (ORDER BY id) FROM t ORDER BY id LIMIT 0",
            "SELECT id, row_number() OVER (ORDER BY id) FROM t WHERE id > 100000 ORDER BY id LIMIT 10",
            "SELECT id, row_number() OVER (PARTITION BY a ORDER BY b) FROM t WHERE a = 999 ORDER BY b LIMIT 10",
            "SELECT id, row_number() OVER (PARTITION BY a ORDER BY b) FROM t WHERE a = 5 ORDER BY b LIMIT 10 OFFSET 500",
        ] {
            assert_matches_old(&mut s, sql, true);
        }

        // Cases that must stay on the old path.
        for sql in [
            "SELECT id, percent_rank() OVER (ORDER BY id) FROM t ORDER BY id LIMIT 10",
            "SELECT id, cume_dist() OVER (ORDER BY id) FROM t ORDER BY id LIMIT 10",
            "SELECT id, ntile(4) OVER (ORDER BY id) FROM t ORDER BY id LIMIT 10",
            "SELECT id, sum(x) OVER (ORDER BY id ROWS BETWEEN UNBOUNDED PRECEDING AND UNBOUNDED FOLLOWING) FROM t ORDER BY id LIMIT 10",
            "SELECT id, sum(x) OVER (ORDER BY id RANGE BETWEEN 5 PRECEDING AND 5 FOLLOWING) FROM t ORDER BY id LIMIT 10",
            "SELECT id, row_number() OVER (ORDER BY b) FROM t ORDER BY id LIMIT 10",
            "SELECT id, row_number() OVER (ORDER BY id), sum(x) OVER (ORDER BY b) FROM t ORDER BY id LIMIT 10",
            "SELECT id, row_number() OVER (ORDER BY id), count(*) OVER () FROM t ORDER BY id LIMIT 10",
            "SELECT DISTINCT b, row_number() OVER (ORDER BY b) FROM t ORDER BY b LIMIT 10",
            "SELECT DISTINCT ON (b) b, row_number() OVER (ORDER BY b) FROM t ORDER BY b LIMIT 10",
            "SELECT id, row_number() OVER (ORDER BY x) FROM t ORDER BY x LIMIT 10",
            "SELECT id, lag(x, (id % 3)::int) OVER (ORDER BY id) FROM t ORDER BY id LIMIT 10",
            "SELECT id, row_number() OVER (ORDER BY id) AS rn FROM t ORDER BY rn LIMIT 10",
            // Dynamic/unknown static types stay off so all-NULL pages never change column types.
            "SELECT id, lag(NULL) OVER (ORDER BY id) FROM t ORDER BY id LIMIT 10",
            "SELECT id, bit_or(x) OVER (ORDER BY id) FROM t ORDER BY id LIMIT 10",
        ] {
            assert_matches_old(&mut s, sql, false);
        }
    }

    #[test]
    fn table_without_pk_and_uncommitted_tx_and_savepoints() {
        let store = new_store();
        let mut s = Session::new(store, "main");
        s.execute_sql(
            "CREATE TABLE npk (a INT8, b INT8, x INT8);
             INSERT INTO npk SELECT i % 10, (i * 17) % 50, i FROM generate_series(1, 1500) i;
             CREATE INDEX idx_npk_b ON npk (b);
             CREATE INDEX idx_npk_ab ON npk (a, b);",
        )
        .unwrap();

        for sql in [
            "SELECT a, b, x, row_number() OVER (ORDER BY b), sum(x) OVER (ORDER BY b) FROM npk ORDER BY b LIMIT 15 OFFSET 5",
            "SELECT a, b, x, row_number() OVER (ORDER BY b DESC), lead(x, 2) OVER (ORDER BY b DESC) FROM npk ORDER BY b DESC LIMIT 15",
            "SELECT a, b, x, row_number() OVER (PARTITION BY a ORDER BY b DESC) FROM npk ORDER BY a DESC, b DESC LIMIT 15",
        ] {
            assert_matches_old(&mut s, sql, true);
        }

        // Open transaction with uncommitted INSERT/UPDATE/DELETE and savepoint rollback.
        s.execute_sql("BEGIN").unwrap();
        s.execute_sql("INSERT INTO npk VALUES (0, -5, 9999), (0, 0, 8888)")
            .unwrap();
        s.execute_sql("SAVEPOINT sp1").unwrap();
        s.execute_sql("DELETE FROM npk WHERE b = 0 AND x < 500")
            .unwrap();
        s.execute_sql("UPDATE npk SET x = x + 10000 WHERE b = 1")
            .unwrap();
        for sql in [
            "SELECT a, b, x, row_number() OVER (ORDER BY b), sum(x) OVER (ORDER BY b) FROM npk ORDER BY b LIMIT 20",
            "SELECT a, b, x, row_number() OVER (ORDER BY b DESC), rank() OVER (ORDER BY b DESC) FROM npk ORDER BY b DESC LIMIT 20",
        ] {
            assert_matches_old(&mut s, sql, true);
        }
        s.execute_sql("ROLLBACK TO SAVEPOINT sp1").unwrap();
        assert_matches_old(
            &mut s,
            "SELECT a, b, x, row_number() OVER (ORDER BY b), sum(x) OVER (ORDER BY b) FROM npk ORDER BY b LIMIT 20",
            true,
        );
        s.execute_sql("ROLLBACK").unwrap();
    }

    #[test]
    fn serializable_as_of_prepared_live_and_errors() {
        let store = new_store();
        let mut s = Session::new(store.clone(), "main");
        s.execute_sql(
            "CREATE TABLE t (id INT8 PRIMARY KEY, b INT8, x INT8, status TEXT);
             INSERT INTO t SELECT i, i * 2, i % 100,
                 CASE WHEN i > 2985 THEN 'rare' ELSE 'common' END
             FROM generate_series(1, 3000) i;
             CREATE INDEX idx_b ON t (b);
             CREATE TABLE log (v INT);
             CREATE SEQUENCE seq_win;",
        )
        .unwrap();

        // SERIALIZABLE: concurrent insert inside scanned prefix conflicts (40001).
        let mut s1 = Session::new(store.clone(), "main");
        let mut s2 = Session::new(store.clone(), "main");
        WINDOW_ORDER_LIMIT_HITS.set(0);
        s1.execute_sql(
            "BEGIN ISOLATION LEVEL SERIALIZABLE;
             SELECT id, b, row_number() OVER (ORDER BY b) FROM t ORDER BY b LIMIT 5;",
        )
        .unwrap();
        assert_eq!(WINDOW_ORDER_LIMIT_HITS.get(), 1);
        s2.execute_sql("INSERT INTO t VALUES (9999, 5, 1, 'common')")
            .unwrap();
        s1.execute_sql("INSERT INTO log VALUES (1)").unwrap();
        assert_eq!(s1.execute_sql("COMMIT").unwrap_err().sqlstate(), "40001");

        // SERIALIZABLE: concurrent insert far past scanned prefix commits cleanly.
        let mut s1 = Session::new(store.clone(), "main");
        WINDOW_ORDER_LIMIT_HITS.set(0);
        s1.execute_sql(
            "BEGIN ISOLATION LEVEL SERIALIZABLE;
             SELECT id, row_number() OVER (ORDER BY id) FROM t ORDER BY id LIMIT 5;",
        )
        .unwrap();
        assert_eq!(WINDOW_ORDER_LIMIT_HITS.get(), 1);
        s2.execute_sql("INSERT INTO t VALUES (20000, 40000, 1, 'common')")
            .unwrap();
        s1.execute_sql("INSERT INTO log VALUES (2)").unwrap();
        s1.execute_sql("COMMIT").unwrap();

        // Session kvist.as_of_commit hits fast path and sees pinned snapshot.
        let pin = exec(&mut s, "SELECT kvist_current_commit()").rows[0][0].to_pg_text();
        s.execute_sql("INSERT INTO t VALUES (0, -100, 7, 'common')")
            .unwrap();
        s.execute_sql(&format!("SET kvist.as_of_commit = {pin}"))
            .unwrap();
        assert_matches_old(
            &mut s,
            "SELECT id, row_number() OVER (ORDER BY id) FROM t ORDER BY id LIMIT 5",
            true,
        );
        assert_eq!(
            exec(
                &mut s,
                "SELECT id, row_number() OVER (ORDER BY id) FROM t ORDER BY id LIMIT 1"
            )
            .rows[0][0],
            Value::Int64(1)
        );
        s.execute_sql("SET kvist.as_of_commit = 'latest'").unwrap();

        // Uniform table-level AS OF hits the fast path and returns historical rows.
        std::thread::sleep(std::time::Duration::from_millis(20));
        let before = exec(&mut s, "SELECT now()").rows[0][0].to_pg_text();
        std::thread::sleep(std::time::Duration::from_millis(20));
        s.execute_sql("INSERT INTO t VALUES (-1, -200, 9, 'common')")
            .unwrap();
        assert_matches_old(
            &mut s,
            &format!(
                "SELECT id, row_number() OVER (ORDER BY id) FROM t AS OF '{before}' ORDER BY id LIMIT 5"
            ),
            true,
        );

        // Prepared statement with parameters in WHERE, lead offset, LIMIT, OFFSET.
        let stmt = parse_one(
            "SELECT id, lead(x, $1) OVER (ORDER BY id), sum(x) OVER (ORDER BY id)
             FROM t WHERE status = $2 ORDER BY id LIMIT $3 OFFSET $4",
        )
        .unwrap();
        let params = [
            Value::Int64(2),
            Value::Text("common".into()),
            Value::Int64(5),
            Value::Int64(10),
        ];
        WINDOW_ORDER_LIMIT_HITS.set(0);
        let got = s.execute_stmt(&stmt, &params).unwrap();
        assert_eq!(WINDOW_ORDER_LIMIT_HITS.get(), 1);
        DISABLE_WINDOW_ORDER_LIMIT.set(true);
        let want = s.execute_stmt(&stmt, &params).unwrap();
        DISABLE_WINDOW_ORDER_LIMIT.set(false);
        assert_eq!(got.columns, want.columns);
        assert_eq!(got.rows, want.rows);

        // Live query (track_reads) stays off fast path.
        WINDOW_ORDER_LIMIT_HITS.set(0);
        s.execute_sql(
            "BEGIN; SET LOCAL kvist.track_reads = on;
             SELECT id, row_number() OVER (ORDER BY id) FROM t ORDER BY id LIMIT 5;
             COMMIT;",
        )
        .unwrap();
        assert_eq!(WINDOW_ORDER_LIMIT_HITS.get(), 0);

        // Selective unindexed WHERE exceeds small waste budget and falls back cleanly.
        assert_matches_old(
            &mut s,
            "SELECT id, row_number() OVER (ORDER BY id) FROM t WHERE status = 'rare' ORDER BY id LIMIT 5",
            false,
        );

        // Subqueries in WHERE stay off fast path.
        assert_matches_old(
            &mut s,
            "SELECT id, row_number() OVER (ORDER BY id) FROM t WHERE id IN (SELECT id FROM t WHERE id > 2990) ORDER BY id LIMIT 5",
            false,
        );

        // Errors in skipped rows (projection, window arg, FILTER, WHERE) still fire.
        for sql in [
            "SELECT id, 1 / (id - 500), row_number() OVER (ORDER BY id) FROM t ORDER BY id LIMIT 5",
            "SELECT id, sum(1 / (id - 500)) OVER (ORDER BY id) FROM t ORDER BY id LIMIT 5",
            "SELECT id, count(*) FILTER (WHERE 1 / (id - 500) > 0) OVER (ORDER BY id) FROM t ORDER BY id LIMIT 5",
            "SELECT id, row_number() OVER (ORDER BY id) FROM t WHERE 1 / (id - 500) >= 0 ORDER BY id LIMIT 5",
        ] {
            WINDOW_ORDER_LIMIT_HITS.set(0);
            let err = s.execute_sql(sql).unwrap_err();
            assert_eq!(WINDOW_ORDER_LIMIT_HITS.get(), 0, "{sql}");
            assert_eq!(err.sqlstate(), "22012", "{sql}");
        }

        // Volatile functions stay off fast path and run for every row.
        WINDOW_ORDER_LIMIT_HITS.set(0);
        let _ = exec(
            &mut s,
            "SELECT id, row_number() OVER (ORDER BY id) FROM t WHERE id >= 1 AND id <= 20 AND nextval('seq_win') > 0 ORDER BY id LIMIT 5",
        );
        assert_eq!(WINDOW_ORDER_LIMIT_HITS.get(), 0);
        assert_eq!(
            exec(&mut s, "SELECT last_value FROM seq_win").rows[0][0],
            Value::Int64(20)
        );

        // Real cancellation inside the budgeted scan propagates as 57014 (does not fall back).
        let intr = s.interrupt();
        let cancel_handle = Arc::clone(&intr);
        let fired = Arc::new(std::sync::atomic::AtomicBool::new(false));
        let fired_c = Arc::clone(&fired);
        BEFORE_WINDOW_ORDER_SCAN.set(Some(Box::new(move || {
            fired_c.store(true, std::sync::atomic::Ordering::SeqCst);
            cancel_handle.cancel();
        })));
        let err = s
            .execute_sql("SELECT id, row_number() OVER (ORDER BY id) FROM t ORDER BY id LIMIT 5")
            .unwrap_err();
        BEFORE_WINDOW_ORDER_SCAN.set(None);
        assert!(fired.load(std::sync::atomic::Ordering::SeqCst));
        assert_eq!(err.sqlstate(), "57014");
    }

    #[test]
    fn random_queries_match_old_path() {
        let store = new_store();
        let mut s = Session::new(store, "main");
        s.execute_sql(
            "CREATE TYPE mood AS ENUM ('sad', 'ok', 'happy');
             CREATE TABLE t (
                 id INT8 PRIMARY KEY,
                 a INT8,
                 b INT8,
                 x INT8,
                 f FLOAT8,
                 n NUMERIC,
                 m mood,
                 txt TEXT
             );
             INSERT INTO t SELECT
                 i,
                 CASE WHEN i % 13 = 0 THEN NULL ELSE (i * 3) % 12 END,
                 CASE WHEN i % 11 = 0 THEN NULL ELSE ((i * 7919) % 300) / 3 END,
                 CASE WHEN i % 9 = 0 THEN NULL ELSE (i * 37) % 100 END,
                 CASE WHEN i % 17 = 0 THEN NULL ELSE (i % 40)::FLOAT8 / 2.0 END,
                 CASE WHEN i % 19 = 0 THEN NULL ELSE (i % 50) * 1.25 END,
                 CASE i % 3 WHEN 0 THEN 'sad'::mood WHEN 1 THEN 'ok'::mood ELSE 'happy'::mood END,
                 CASE WHEN i % 7 = 0 THEN NULL ELSE 'v-' || (i % 25) END
             FROM generate_series(1, 2000) i;
             CREATE INDEX idx_b ON t (b);
             CREATE INDEX idx_ab ON t (a, b);
             CREATE INDEX idx_f ON t (f);
             CREATE INDEX idx_n ON t (n);
             CREATE INDEX idx_m ON t (m);
             CREATE INDEX idx_txt ON t (txt);",
        )
        .unwrap();

        let mut seed: u64 = 0x10_0000_0000_cafe_u64;
        let mut next = || -> usize {
            seed = seed.wrapping_mul(6364136223846793005).wrapping_add(1);
            (seed >> 33) as usize
        };

        let mut hits = 0usize;
        const QUERIES: usize = 150;
        for q in 0..QUERIES {
            let (part, ord_win, ord_win2, ord_q) = match next() % 16 {
                0 => ("", "ORDER BY id", "ORDER BY id", "ORDER BY id"),
                1 => (
                    "",
                    "ORDER BY id DESC",
                    "ORDER BY id DESC",
                    "ORDER BY id DESC",
                ),
                2 => ("", "ORDER BY b", "ORDER BY b", "ORDER BY b"),
                3 => ("", "ORDER BY b DESC", "ORDER BY b DESC", "ORDER BY b DESC"),
                4 => (
                    "PARTITION BY a ",
                    "ORDER BY b",
                    "ORDER BY b",
                    "ORDER BY a, b",
                ),
                5 => (
                    "PARTITION BY a ",
                    "ORDER BY b DESC",
                    "ORDER BY b DESC",
                    "ORDER BY a DESC, b DESC",
                ),
                6 => (
                    "",
                    "ORDER BY b NULLS FIRST",
                    "ORDER BY b NULLS FIRST",
                    "ORDER BY b NULLS FIRST",
                ),
                7 => ("", "ORDER BY txt", "ORDER BY txt", "ORDER BY txt"),
                8 => ("", "ORDER BY f", "ORDER BY f", "ORDER BY f"),
                9 => ("", "ORDER BY n", "ORDER BY n", "ORDER BY n"),
                10 => ("", "ORDER BY m", "ORDER BY m", "ORDER BY m"),
                // Outer ORDER BY longer than window ORDER BY: PK ascending tail (fast path safe)
                11 => ("", "ORDER BY b", "ORDER BY b, id", "ORDER BY b, id"),
                12 => (
                    "",
                    "ORDER BY b DESC",
                    "ORDER BY b DESC, id",
                    "ORDER BY b DESC, id",
                ),
                13 => (
                    "PARTITION BY a ",
                    "ORDER BY b",
                    "ORDER BY b, id",
                    "ORDER BY a, b, id",
                ),
                // Outer ORDER BY longer than window ORDER BY: non-PK tail (lookahead must fall back)
                14 => ("", "ORDER BY b", "ORDER BY b, x", "ORDER BY b, x"),
                _ => (
                    "",
                    "ORDER BY b DESC",
                    "ORDER BY b DESC, x",
                    "ORDER BY b DESC, x",
                ),
            };
            let win = match next() % 11 {
                0 => format!("row_number() OVER ({part}{ord_win})"),
                1 => format!("rank() OVER ({part}{ord_win})"),
                2 => format!("dense_rank() OVER ({part}{ord_win})"),
                3 => format!("sum(x) OVER ({part}{ord_win})"),
                4 => format!("count(x) OVER ({part}{ord_win})"),
                5 => format!("min(x) OVER ({part}{ord_win}), max(x) OVER ({part}{ord_win})"),
                6 => format!("lag(x, 2, -1) OVER ({part}{ord_win})"),
                7 => format!("lead(x, 3, 0) OVER ({part}{ord_win})"),
                8 => format!(
                    "first_value(x) OVER ({part}{ord_win}), sum(x) OVER ({part}{ord_win} ROWS BETWEEN 2 PRECEDING AND 2 FOLLOWING)"
                ),
                // Multi-window with different depths + lead / FOLLOWING
                9 => format!(
                    "lead(id, 2) OVER ({part}{ord_win}), row_number() OVER ({part}{ord_win2})"
                ),
                _ => format!(
                    "sum(x) OVER ({part}{ord_win}), sum(x) OVER ({part}{ord_win2} ROWS BETWEEN 1 PRECEDING AND 2 FOLLOWING)"
                ),
            };
            let wh = match next() % 5 {
                0 => String::new(),
                1 => format!("WHERE a = {}", next() % 12),
                2 => "WHERE x IS NOT NULL".into(),
                3 => format!("WHERE id > {}", next() % 500),
                _ => "WHERE m > 'sad'::mood".into(),
            };
            let lim = match next() % 5 {
                0 => 0,
                1 => 1,
                2 => 5,
                3 => 15,
                _ => 25,
            };
            let off = match next() % 4 {
                0 => 0,
                1 => 3,
                2 => 20,
                _ => 80,
            };
            let sql =
                format!("SELECT id, a, b, {win} FROM t {wh} {ord_q} LIMIT {lim} OFFSET {off}");
            WINDOW_ORDER_LIMIT_HITS.set(0);
            let got = exec(&mut s, &sql);
            hits += WINDOW_ORDER_LIMIT_HITS.get();
            DISABLE_WINDOW_ORDER_LIMIT.set(true);
            let want = exec(&mut s, &sql);
            DISABLE_WINDOW_ORDER_LIMIT.set(false);
            assert_eq!(got.columns, want.columns, "columns mismatch on #{q}: {sql}");
            assert_eq!(got.rows, want.rows, "rows mismatch on #{q}: {sql}");
        }
        assert!(
            hits >= QUERIES / 2,
            "expected fast path on at least half of random queries, got {hits}/{QUERIES}"
        );
    }

    #[test]
    fn lookahead_with_longer_outer_order_and_null_page_types() {
        let store = new_store();
        let mut s = Session::new(store, "main");
        // 100 rows with b = 1 (x descending against id), followed by rows with b = 2.
        // The first row by (b, x) is id = 100 (the last peer of b = 1 by row key), whose
        // lookahead reaches into b = 2 (id = 101).
        s.execute_sql(
            "CREATE TABLE t (id INT8 PRIMARY KEY, b INT8, x INT8, n INT8);
             INSERT INTO t SELECT
                 i,
                 CASE WHEN i <= 100 THEN 1 ELSE 2 + (i - 101) / 5 END,
                 CASE WHEN i <= 100 THEN 101 - i ELSE i END,
                 CASE WHEN i <= 50 THEN NULL ELSE i END
             FROM generate_series(1, 1500) i;
             CREATE INDEX idx_b ON t (b);",
        )
        .unwrap();

        // Lookahead with non-PK outer tie-breaker must fall back and return id = 101 (not NULL).
        for sql in [
            "SELECT id, lead(id) OVER (ORDER BY b) FROM t ORDER BY b, x LIMIT 1",
            "SELECT id, lag(id, -1) OVER (ORDER BY b) FROM t ORDER BY b, x LIMIT 1",
            "SELECT id, sum(id) OVER (ORDER BY b ROWS BETWEEN CURRENT ROW AND 1 FOLLOWING) FROM t ORDER BY b, x LIMIT 1",
            "SELECT id, lead(id) OVER (ORDER BY b DESC) FROM t ORDER BY b DESC, id DESC LIMIT 1",
        ] {
            assert_matches_old(&mut s, sql, false);
        }

        // Lookahead with ascending full PK tail matches row-key order, so fast path is exact.
        for sql in [
            "SELECT id, lead(id) OVER (ORDER BY b) FROM t ORDER BY b, id LIMIT 1",
            "SELECT id, lead(id) OVER (ORDER BY b) FROM t ORDER BY b, id LIMIT 1 OFFSET 99",
            "SELECT id, lead(id, 3) OVER (ORDER BY b) FROM t ORDER BY b, id LIMIT 5 OFFSET 98",
            "SELECT id, lag(id, -1) OVER (ORDER BY b) FROM t ORDER BY b, id LIMIT 2 OFFSET 99",
            "SELECT id, sum(id) OVER (ORDER BY b ROWS BETWEEN CURRENT ROW AND 2 FOLLOWING) FROM t ORDER BY b, id LIMIT 3 OFFSET 98",
            "SELECT id, lead(id) OVER (ORDER BY b DESC) FROM t ORDER BY b DESC, id LIMIT 1",
        ] {
            assert_matches_old(&mut s, sql, true);
        }

        // All-NULL page keeps the exact static column type (Int8 / Numeric, not Text).
        for sql in [
            "SELECT id, lag(n) OVER (ORDER BY id), max(n) OVER (ORDER BY id), sum(n) OVER (ORDER BY id) FROM t ORDER BY id LIMIT 10",
            "SELECT id, lag(n) OVER (ORDER BY id), first_value(n) OVER (ORDER BY id) FROM t ORDER BY id LIMIT 10 OFFSET 5",
        ] {
            assert_matches_old(&mut s, sql, true);
        }

        // Composite PK: full PK ascending tail allows lookahead; partial/reversed PK tail falls back.
        s.execute_sql(
            "CREATE TABLE cp (k1 INT8, k2 INT8, b INT8, x INT8, PRIMARY KEY (k1, k2));
             INSERT INTO cp SELECT
                 (i - 1) / 10,
                 (i - 1) % 10,
                 CASE WHEN i <= 100 THEN 1 ELSE 2 + (i - 101) / 5 END,
                 1000 - i
             FROM generate_series(1, 1500) i;
             CREATE INDEX idx_cp_b ON cp (b);",
        )
        .unwrap();
        assert_matches_old(
            &mut s,
            "SELECT k1, k2, lead(k2) OVER (ORDER BY b) FROM cp ORDER BY b, k1, k2 LIMIT 2 OFFSET 99",
            true,
        );
        assert_matches_old(
            &mut s,
            "SELECT k1, k2, lead(k2) OVER (ORDER BY b) FROM cp ORDER BY b, k2, k1 LIMIT 1",
            false,
        );
        assert_matches_old(
            &mut s,
            "SELECT k1, k2, lead(k2) OVER (ORDER BY b) FROM cp ORDER BY b, k1, k2 DESC LIMIT 1",
            false,
        );
    }
}
