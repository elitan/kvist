//! Direct evaluation of simple PL/pgSQL scalar expressions.
//!
//! A simple expression uses only variables, constants, non-trgm operators, built-in casts, and
//! immutable or stable built-in functions that read no tables or session state (other than the
//! synced time zone and active branch). Classification and type resolution are cached lazily per
//! `Bound` so unexecuted branches pay zero bind-time cost and loops/triggers skip snapshot refresh
//! and per-iteration AST walks.

use std::cell::RefCell;
use std::sync::{Arc, Mutex, OnceLock};

#[cfg(test)]
thread_local! {
    /// Forces the simple-expression fast path off so differential tests can compare against
    /// `Host::eval` with zero release-build overhead.
    pub(super) static DISABLE_SIMPLE_EXPR: std::cell::Cell<bool> =
        const { std::cell::Cell::new(false) };
}

use super::ast::{ScalarType, TypeSpec, Variable};
use super::bind::Reference;
use super::value::Columns;
use crate::ast::{BinaryOp, Expr, Query};
use crate::builtins::{is_builtin, is_volatile_builtin};
use crate::composite::RowType;
use crate::executor::{is_agg_name, is_builtin_srf, is_session_function};
use crate::parser::VARIADIC_ARG;
use crate::types::{DataType, Value};
use crate::typing::{TypeEnv, UserFunctions, needs_resolve, resolve};

/// Prepared form of a simple scalar expression, ready to evaluate directly without `Host::eval`.
#[derive(Debug)]
pub(super) enum PreparedExpr {
    /// `now()`, `transaction_timestamp()`, `statement_timestamp()`.
    Now,
    /// Flat `left op right` with optional narrowing cast (`int2`, `int4`, `float4`).
    Binary {
        left: FastAtom,
        op: BinaryOp,
        right: FastAtom,
        narrow: Option<DataType>,
    },
    /// Nested pure scalar/subscript tree evaluated without `RowEnv` or `eval_values` swaps.
    Fast(FastExpr),
    /// General resolved simple expression evaluated via `eval_expr`.
    Expr(Expr),
}

/// Operand of [`PreparedExpr::Binary`] and [`FastExpr`].
#[derive(Debug)]
pub(super) enum FastAtom {
    /// Direct variable slot index for `Reference::Whole(v)` (avoids `params` indirection).
    WholeVar(usize),
    /// 0-based index into `Bound::params` (for `Reference::Field` / `Reference::IsNull`).
    Param(usize),
    Literal(Value),
}

/// Compact tree for nested simple expressions (e.g. `i % 2 = 0`, `x * 2 + 1`, `s + a[i % 10 + 1]`).
#[derive(Debug)]
pub(super) enum FastExpr {
    Atom(FastAtom),
    Binary {
        left: Box<FastExpr>,
        op: BinaryOp,
        right: Box<FastExpr>,
        narrow: Option<DataType>,
    },
    Subscript {
        array: FastAtom,
        index: Box<FastExpr>,
    },
    Narrow {
        expr: Box<FastExpr>,
        ty: DataType,
    },
}

/// Prepared expression for a specific dynamic parameter-type signature (e.g. trigger `NEW`/`OLD`
/// fields, `RECORD` fields, `%TYPE`/`%ROWTYPE` variables, or `CASE` operands).
#[derive(Debug)]
pub(super) struct DynamicPrepared {
    pub param_types: Vec<Option<DataType>>,
    /// Strong `Columns` `Arc` + col index for `Reference::Field` params (`Arc::ptr_eq` cannot ABA).
    pub field_layout: Vec<Option<(Columns, usize)>>,
    pub prepared: Option<PreparedExpr>,
}

/// Dynamic cache allocated only when a dynamic-typed simple expression actually executes.
#[derive(Debug, Default)]
pub(super) struct DynamicCache {
    /// First dynamic resolution (lock-free hit for single-table triggers and loops).
    pub first: OnceLock<Arc<DynamicPrepared>>,
    /// Latest dynamic resolution after schema/type changes or multi-table triggers.
    pub latest: Mutex<Option<Arc<DynamicPrepared>>>,
}

/// Lazily-initialized simple-expression state stored inline in [`super::bind::Bound`].
#[derive(Debug)]
pub(super) enum SimpleSlot {
    /// Not simple (volatile, session, user function, subquery, trgm, domain/enum cast, etc.).
    NotSimple,
    /// All parameters have fixed built-in scalar types; resolved once. `None` falls back to `Host::eval`.
    Fixed(Option<Box<PreparedExpr>>),
    /// Parameter types depend on runtime values/catalog (triggers, records, `%TYPE`, `CASE`).
    Dynamic(Box<DynamicCache>),
}

/// Inline zero-allocation wrapper so `Bound` can derive `Clone` without heap-allocating at bind time.
#[derive(Debug, Default)]
pub(super) struct SimpleCell(OnceLock<SimpleSlot>);

impl Clone for SimpleCell {
    fn clone(&self) -> Self {
        Self(OnceLock::new())
    }
}

impl SimpleCell {
    #[inline]
    pub(super) fn get_or_init(
        &self,
        expr: &Expr,
        params: &[Reference],
        variables: &[Variable],
    ) -> &SimpleSlot {
        self.0
            .get_or_init(|| SimpleSlot::build(expr, params, variables))
    }
}

impl SimpleSlot {
    #[inline(never)]
    fn build(expr: &Expr, params: &[Reference], variables: &[Variable]) -> Self {
        if !is_simple_expr(expr) {
            return Self::NotSimple;
        }
        match fixed_param_types(params, variables) {
            Some(types) => Self::Fixed(resolve_simple(expr, params, &types).map(Box::new)),
            None => Self::Dynamic(Box::default()),
        }
    }
}

/// Explicit allow-list of binary operators that never read session/trgm thread-locals.
/// Exhaustive match with no default arm so new operators must be classified explicitly.
fn is_simple_binary_op(op: BinaryOp, in_any_all: bool) -> bool {
    match op {
        BinaryOp::Add
        | BinaryOp::Sub
        | BinaryOp::Mul
        | BinaryOp::Div
        | BinaryOp::BitAnd
        | BinaryOp::BitOr
        | BinaryOp::BitXor
        | BinaryOp::ShiftLeft
        | BinaryOp::ShiftRight
        | BinaryOp::Eq
        | BinaryOp::Neq
        | BinaryOp::Lt
        | BinaryOp::Lte
        | BinaryOp::Gt
        | BinaryOp::Gte
        | BinaryOp::And
        | BinaryOp::Or
        | BinaryOp::Concat
        | BinaryOp::Like
        | BinaryOp::ILike
        | BinaryOp::NotLike
        | BinaryOp::NotILike
        | BinaryOp::StartsWith
        | BinaryOp::RegexMatch
        | BinaryOp::RegexIMatch
        | BinaryOp::RegexNotMatch
        | BinaryOp::RegexNotIMatch
        | BinaryOp::JsonGet
        | BinaryOp::JsonGetText
        | BinaryOp::JsonPath
        | BinaryOp::JsonPathText
        | BinaryOp::JsonContains
        | BinaryOp::ContainedBy
        | BinaryOp::ArrayOverlap
        | BinaryOp::JsonKeyExists
        | BinaryOp::JsonKeyAny
        | BinaryOp::JsonKeyAll
        | BinaryOp::VecL2
        | BinaryOp::VecCosine
        | BinaryOp::VecIp
        | BinaryOp::TsMatch
        | BinaryOp::JsonPathExists
        | BinaryOp::NetWithinEq
        | BinaryOp::NetContainsEq => true,
        // `%` between texts rewrites to `Similar` during `typing::resolve`, which does not rewrite
        // `AnyAll { op: Mod, .. }`. Exclude `Mod` inside `AnyAll` so `text % ANY(text[])` stays on
        // `Host::eval`.
        BinaryOp::Mod => !in_any_all,
        // `pg_trgm` similarity operators read session threshold thread-locals.
        BinaryOp::Similar
        | BinaryOp::WordSimilar
        | BinaryOp::HasSimilarWord
        | BinaryOp::StrictWordSimilar
        | BinaryOp::HasStrictSimilarWord => false,
    }
}

/// Whether `expr` contains only constants, parameters, non-trgm operators, built-in casts, and
/// immutable/stable built-in scalar functions that read no tables or session settings.
pub(super) fn is_simple_expr(expr: &Expr) -> bool {
    match expr {
        Expr::Literal(_) | Expr::Param(_) => true,
        Expr::Unary { expr, .. } | Expr::IsNull { expr, .. } | Expr::Field { expr, .. } => {
            is_simple_expr(expr)
        }
        Expr::Binary { left, op, right } => {
            is_simple_binary_op(*op, false) && is_simple_expr(left) && is_simple_expr(right)
        }
        Expr::Between {
            expr, low, high, ..
        } => is_simple_expr(expr) && is_simple_expr(low) && is_simple_expr(high),
        Expr::InList { expr, list, .. } => is_simple_expr(expr) && list.iter().all(is_simple_expr),
        Expr::Cast {
            expr,
            data_type,
            type_name,
            ..
        } => {
            type_name.is_none()
                && !matches!(data_type, DataType::Composite(_))
                && is_simple_expr(expr)
        }
        Expr::Subscript { expr, index } => is_simple_expr(expr) && is_simple_expr(index),
        Expr::AnyAll {
            expr, op, right, ..
        } => is_simple_binary_op(*op, true) && is_simple_expr(expr) && is_simple_expr(right),
        Expr::Case {
            operand,
            when_then,
            else_expr,
        } => {
            operand.as_deref().is_none_or(is_simple_expr)
                && when_then
                    .iter()
                    .all(|(w, t)| is_simple_expr(w) && is_simple_expr(t))
                && else_expr.as_deref().is_none_or(is_simple_expr)
        }
        Expr::ArrayLiteral(items) => items.iter().all(is_simple_expr),
        Expr::Function {
            name,
            args,
            distinct: false,
            over: None,
            filter: None,
            order_by,
            ..
        } if order_by.is_empty() && is_simple_builtin(name) => args.iter().all(is_simple_expr),
        _ => false,
    }
}

fn is_simple_builtin(name: &str) -> bool {
    if name.starts_with("__kvist_") {
        return name == VARIADIC_ARG
            || matches!(
                name,
                "__kvist_row"
                    | "__kvist_compare_rows"
                    | "__kvist_slice"
                    | "__kvist_distinct_from"
                    | "__kvist_not_distinct_from"
                    | "__kvist_like_escape"
                    | "__kvist_similar_to"
                    | "__kvist_jsonpath"
                    | "__kvist_jsonpath_array"
            );
    }
    if !is_builtin(name)
        || is_volatile_builtin(name)
        || is_session_function(name)
        || is_agg_name(name)
        || is_builtin_srf(name)
    {
        return false;
    }
    !matches!(
        name.to_ascii_lowercase().as_str(),
        "unnest"
            | "generate_series"
            | "generate_subscripts"
            | "aclexplode"
            | "pg_partition_tree"
            | "show_limit"
            | "merge_action"
            | "pg_postmaster_start_time"
    )
}

/// Returns parameter types when every parameter has a fixed built-in type that cannot change
/// across calls.
fn fixed_param_types(
    params: &[Reference],
    variables: &[Variable],
) -> Option<Vec<Option<DataType>>> {
    let mut types = Vec::with_capacity(params.len());
    for reference in params {
        match reference {
            Reference::IsNull(_, _) => types.push(Some(DataType::Bool)),
            Reference::Whole(v) => {
                let var = variables.get(*v)?;
                if var.dynamic_type {
                    return None;
                }
                match &var.ty {
                    TypeSpec::Scalar(ScalarType {
                        data_type,
                        name: None,
                        ..
                    }) if !matches!(data_type, DataType::Composite(_)) => {
                        types.push(Some(data_type.clone()));
                    }
                    _ => return None,
                }
            }
            Reference::Field(_, _) => return None,
        }
    }
    Some(types)
}

struct NoUserFunctions;

impl UserFunctions for NoUserFunctions {
    fn result_type(
        &self,
        _: &str,
        _: Option<u32>,
        _: &[Expr],
        _: &[Option<DataType>],
    ) -> Option<DataType> {
        None
    }

    fn argument_types(
        &self,
        _: &str,
        _: Option<u32>,
        _: &[Expr],
        _: &[Option<DataType>],
    ) -> Vec<Option<DataType>> {
        Vec::new()
    }

    fn named_type(&self, _: &str) -> Option<RowType> {
        None
    }
}

/// Type-resolve a simple expression for `param_types` without touching the catalog.
/// Returns `None` if resolution fails or produces a non-simple node (e.g. `text % text` ->
/// `BinaryOp::Similar`), so execution falls back to `Host::eval`.
pub(super) fn resolve_simple(
    expr: &Expr,
    params: &[Reference],
    param_types: &[Option<DataType>],
) -> Option<PreparedExpr> {
    if !is_simple_expr(expr) {
        return None;
    }
    if !needs_resolve(expr) {
        return Some(prepare_borrowed(expr, params, param_types));
    }
    let mut resolved = expr.clone();
    let param_cell = RefCell::new(param_types.to_vec());
    let subquery = |_: &Query, _: &TypeEnv<'_>| Vec::new();
    let env = TypeEnv {
        names: &[],
        types: &[],
        outer: &[],
        parent: None,
        params: &param_cell,
        subquery: &subquery,
        functions: &NoUserFunctions,
        shown: None,
    };
    if resolve(&mut resolved, &env).is_err() {
        return None;
    }
    if !is_simple_expr(&resolved) {
        return None;
    }
    Some(prepare(resolved, params, param_types))
}

fn as_atom(expr: &Expr, params: &[Reference]) -> Option<FastAtom> {
    match expr {
        Expr::Param(n) => {
            let idx = n.checked_sub(1)?;
            match params.get(idx)? {
                Reference::Whole(v) => Some(FastAtom::WholeVar(*v)),
                _ => Some(FastAtom::Param(idx)),
            }
        }
        Expr::Literal(v) => Some(FastAtom::Literal(v.clone())),
        _ => None,
    }
}

fn is_fast_binary_op(op: BinaryOp) -> bool {
    !matches!(
        op,
        BinaryOp::And
            | BinaryOp::Or
            | BinaryOp::JsonGet
            | BinaryOp::JsonGetText
            | BinaryOp::JsonPath
            | BinaryOp::JsonPathText
    ) && !op.is_shift()
}

fn as_narrow(expr: &Expr) -> Option<(&Expr, DataType)> {
    match expr {
        Expr::Cast {
            expr: inner,
            data_type,
            numeric_precision: None,
            numeric_scale: None,
            type_name: None,
            ..
        } if matches!(
            data_type,
            DataType::Int2 | DataType::Int4 | DataType::Float4
        ) =>
        {
            Some((inner, data_type.clone()))
        }
        _ => None,
    }
}

fn build_fast_expr(
    expr: &Expr,
    params: &[Reference],
    param_types: &[Option<DataType>],
) -> Option<FastExpr> {
    if let Some(atom) = as_atom(expr, params) {
        return Some(FastExpr::Atom(atom));
    }
    if let Some((inner, ty)) = as_narrow(expr) {
        if let Expr::Binary { left, op, right } = inner
            && is_fast_binary_op(*op)
        {
            return Some(FastExpr::Binary {
                left: Box::new(build_fast_expr(left, params, param_types)?),
                op: *op,
                right: Box::new(build_fast_expr(right, params, param_types)?),
                narrow: Some(ty),
            });
        }
        return Some(FastExpr::Narrow {
            expr: Box::new(build_fast_expr(inner, params, param_types)?),
            ty,
        });
    }
    match expr {
        Expr::Binary { left, op, right } if is_fast_binary_op(*op) => Some(FastExpr::Binary {
            left: Box::new(build_fast_expr(left, params, param_types)?),
            op: *op,
            right: Box::new(build_fast_expr(right, params, param_types)?),
            narrow: None,
        }),
        Expr::Subscript { expr: arr, index } => {
            if let Expr::Param(n) = &**arr
                && let Some(idx) = n.checked_sub(1)
                && matches!(param_types.get(idx), Some(Some(DataType::Array(_))))
            {
                let array = as_atom(arr, params)?;
                return Some(FastExpr::Subscript {
                    array,
                    index: Box::new(build_fast_expr(index, params, param_types)?),
                });
            }
            None
        }
        _ => None,
    }
}

fn prepare_fast(
    expr: &Expr,
    params: &[Reference],
    param_types: &[Option<DataType>],
) -> Option<PreparedExpr> {
    if let Expr::Function { name, args, .. } = expr
        && args.is_empty()
        && matches!(
            name.to_ascii_lowercase().as_str(),
            "now" | "transaction_timestamp" | "statement_timestamp"
        )
    {
        return Some(PreparedExpr::Now);
    }
    let (inner, narrow) = match as_narrow(expr) {
        Some((inner, ty)) => (inner, Some(ty)),
        None => (expr, None),
    };
    if let Expr::Binary { left, op, right } = inner
        && is_fast_binary_op(*op)
        && let (Some(l), Some(r)) = (as_atom(left, params), as_atom(right, params))
    {
        return Some(PreparedExpr::Binary {
            left: l,
            op: *op,
            right: r,
            narrow,
        });
    }
    build_fast_expr(expr, params, param_types).map(PreparedExpr::Fast)
}

fn prepare_borrowed(
    expr: &Expr,
    params: &[Reference],
    param_types: &[Option<DataType>],
) -> PreparedExpr {
    prepare_fast(expr, params, param_types).unwrap_or_else(|| PreparedExpr::Expr(expr.clone()))
}

fn prepare(expr: Expr, params: &[Reference], param_types: &[Option<DataType>]) -> PreparedExpr {
    prepare_fast(&expr, params, param_types).unwrap_or(PreparedExpr::Expr(expr))
}

#[cfg(test)]
mod tests {
    use std::sync::Arc;

    use kvist_store::{KvistStore, SimClock, SimIo, StoreConfig};

    use super::DISABLE_SIMPLE_EXPR;
    use crate::Session;

    struct Rng(u64);

    impl Rng {
        fn new(seed: u64) -> Self {
            Self(seed)
        }
        fn next_u64(&mut self) -> u64 {
            let mut x = self.0;
            x ^= x >> 12;
            x ^= x << 25;
            x ^= x >> 27;
            self.0 = x;
            x.wrapping_mul(0x2545_f491_4f6c_dd1d)
        }
        fn usize(&mut self, n: usize) -> usize {
            (self.next_u64() as usize) % n
        }
        fn pick<'a, T>(&mut self, items: &'a [T]) -> &'a T {
            &items[self.usize(items.len())]
        }
    }

    fn new_session() -> Session {
        let store = KvistStore::open_with_io(
            Arc::new(SimIo::new()),
            Arc::new(SimIo::new()),
            Arc::new(SimClock::new(1_700_000_000_000)),
            StoreConfig::default(),
        )
        .unwrap();
        Session::new(store, "main")
    }

    fn run_outcome(
        s: &mut Session,
        stmts: &[String],
        query: &str,
    ) -> Result<Vec<Vec<String>>, String> {
        let _ = s.execute_sql("ROLLBACK");
        s.execute_sql("BEGIN").unwrap();
        let mut res = None;
        for stmt in stmts {
            if let Err(e) = s.execute_sql(stmt) {
                res = Some(Err(e.sqlstate().to_string()));
                break;
            }
        }
        let out = res.unwrap_or_else(|| match s.execute_sql(query) {
            Ok(mut qrs) => {
                let rows = qrs
                    .pop()
                    .map(|qr| {
                        qr.rows
                            .into_iter()
                            .map(|r| r.into_iter().map(|v| v.to_pg_text()).collect())
                            .collect()
                    })
                    .unwrap_or_default();
                Ok(rows)
            }
            Err(e) => Err(e.sqlstate().to_string()),
        });
        let _ = s.execute_sql("ROLLBACK");
        out
    }

    /// Seeded differential test comparing the simple-expression fast path (ON) against `Host::eval`
    /// (OFF) across scalar arithmetic/overflow/3VL/CASE/EXCEPTION, loops/strings/arrays/jsonb,
    /// records/timezone switches across callees, and multi-table row triggers.
    #[test]
    fn seeded_differential_simple_expr_matches_host_eval() {
        let mut s_fast = new_session();
        let mut s_slow = new_session();
        let mut rng = Rng::new(0x0480_C0DE_2026_1229);

        let i2_vals = ["-32768", "-1", "0", "1", "7", "32767", "NULL"];
        let i4_vals = ["-2147483648", "-1", "0", "1", "42", "2147483647", "NULL"];
        let i8_vals = [
            "-9223372036854775808",
            "-1",
            "0",
            "1",
            "9223372036854775807",
            "NULL",
        ];
        let num_vals = ["-12.50", "0.00", "1.25", "99.99", "NULL"];
        let txt_vals = ["''", "'a'", "'héllo'", "'123'", "NULL"];
        let bool_vals = ["true", "false", "NULL"];
        let arith_ops = ["+", "-", "*", "/", "%"];
        let cmp_ops = ["=", "<>", "<", "<=", ">", ">="];

        let mut check = |label: &str, stmts: &[String], query: &str| {
            DISABLE_SIMPLE_EXPR.set(false);
            let fast = run_outcome(&mut s_fast, stmts, query);
            DISABLE_SIMPLE_EXPR.set(true);
            let slow = run_outcome(&mut s_slow, stmts, query);
            DISABLE_SIMPLE_EXPR.set(false);
            assert_eq!(
                fast,
                slow,
                "mismatch on {label}:\nSQL:\n{}\n-- {query}",
                stmts.join(";\n")
            );
        };

        for i in 0..60 {
            let (a2, b2) = (*rng.pick(&i2_vals), *rng.pick(&i2_vals));
            let (a4, b4) = (*rng.pick(&i4_vals), *rng.pick(&i4_vals));
            let (a8, b8) = (*rng.pick(&i8_vals), *rng.pick(&i8_vals));
            let (n1, n2) = (*rng.pick(&num_vals), *rng.pick(&num_vals));
            let (t1, t2) = (*rng.pick(&txt_vals), *rng.pick(&txt_vals));
            let (bl1, bl2) = (*rng.pick(&bool_vals), *rng.pick(&bool_vals));
            let op = *rng.pick(&arith_ops);
            let cop = *rng.pick(&cmp_ops);
            let body = match i % 6 {
                0 => format!(
                    "r := coalesce((a2 {op} b2)::text, 'N') || '|' || coalesce((a2 {cop} b2)::text, 'N');"
                ),
                1 => format!(
                    "r := coalesce((a4 {op} b4)::text, 'N') || '|' || coalesce((a4 {cop} b4)::text, 'N');"
                ),
                2 => format!(
                    "r := coalesce((a8 {op} b8)::text, 'N') || '|' || coalesce((a8 {cop} a4)::text, 'N');"
                ),
                3 => format!(
                    "r := coalesce((n1 {op} n2)::text, 'N') || '|' || coalesce((n1 {cop} n2)::text, 'N');"
                ),
                4 => "r := coalesce((bl1 AND bl2)::text, 'N') || '|' || coalesce((bl1 OR bl2)::text, 'N') || '|' || coalesce((a4 IS DISTINCT FROM b4)::text, 'N');".into(),
                _ => "r := CASE a4 WHEN -1 THEN 'neg' WHEN 0 THEN 'zero' WHEN 42 THEN 'ans' ELSE coalesce(t1 || t2, 'N') END;".into(),
            };
            let stmts = vec![format!(
                "CREATE FUNCTION sf1_{i}() RETURNS text LANGUAGE plpgsql AS $$
                 DECLARE
                     a2 smallint := {a2}; b2 smallint := {b2};
                     a4 int := {a4}; b4 int := {b4};
                     a8 bigint := {a8}; b8 bigint := {b8};
                     n1 numeric(10,2) := {n1}; n2 numeric(10,2) := {n2};
                     t1 text := {t1}; t2 text := {t2};
                     bl1 bool := {bl1}; bl2 bool := {bl2};
                     r text := 'unset';
                 BEGIN
                     {body}
                     RETURN r;
                 EXCEPTION WHEN OTHERS THEN
                     RETURN 'ERR:' || SQLSTATE || ':' || coalesce(a4::text, 'N') || ':' || coalesce(t1, 'N');
                 END; $$"
            )];
            check(&format!("F1_{i}"), &stmts, &format!("SELECT sf1_{i}()"));
        }

        for i in 0..40 {
            let n = 4 + rng.usize(10);
            let sep = *rng.pick(&["'a'", "'é'", "''"]);
            let idx = *rng.pick(&["1", "2", "5", "0"]);
            let stmts = vec![format!(
                "CREATE FUNCTION sf2_{i}() RETURNS text LANGUAGE plpgsql AS $$
                 DECLARE
                     s text := ''; acc bigint := 0;
                     a int[] := ARRAY[10, 20, 30, 40];
                     j jsonb := '{{\"a\":{{\"b\":7}},\"arr\":[1,2,3]}}'::jsonb;
                 BEGIN
                     FOR k IN 1..{n} LOOP
                         acc := acc + k + coalesce(a[(k % 4) + 1], 0);
                         IF k % 2 = 0 THEN s := s || {sep}; END IF;
                     END LOOP;
                     RETURN acc::text || '|' || s || '|' || coalesce(a[{idx}]::text, 'N') || '|' ||
                            coalesce(j->'a'->>'b', 'N') || '|' || coalesce(j->'arr'->>-1, 'N');
                 END; $$"
            )];
            check(&format!("F2_{i}"), &stmts, &format!("SELECT sf2_{i}()"));
        }

        let tzs = [
            "'UTC'",
            "'America/New_York'",
            "'Asia/Tokyo'",
            "'Europe/Stockholm'",
        ];
        for i in 0..30 {
            match i % 3 {
                0 => {
                    let v1 = rng.usize(50);
                    let stmts = vec![format!(
                        "CREATE FUNCTION sf3_{i}() RETURNS text LANGUAGE plpgsql AS $$
                         DECLARE r record; res text := '';
                         BEGIN
                             FOR k IN 1..3 LOOP
                                 IF k = 1 THEN SELECT {v1}::int AS v INTO r;
                                 ELSIF k = 2 THEN SELECT ({v1} + 0.5)::numeric AS v, true AS f INTO r;
                                 ELSE SELECT 3000000000::bigint AS v INTO r;
                                 END IF;
                                 res := res || (r.v + k)::text || ';';
                             END LOOP;
                             RETURN res;
                         END; $$"
                    )];
                    check(&format!("F3_rec_{i}"), &stmts, &format!("SELECT sf3_{i}()"));
                }
                1 => {
                    let tz = *rng.pick(&tzs);
                    let stmts = vec![
                        format!(
                            "CREATE FUNCTION sf3_in_{i}() RETURNS void LANGUAGE plpgsql AS $$
                             BEGIN SET LOCAL timezone = {tz}; END; $$"
                        ),
                        format!(
                            "CREATE FUNCTION sf3_{i}() RETURNS text LANGUAGE plpgsql AS $$
                             DECLARE ts timestamptz := '2025-07-01 15:30:00+00'::timestamptz; h1 int; h2 int;
                             BEGIN
                                 h1 := extract(hour FROM ts)::int;
                                 PERFORM sf3_in_{i}();
                                 h2 := extract(hour FROM ts)::int;
                                 RETURN h1::text || '|' || h2::text || '|' || to_char(ts, 'HH24');
                             END; $$"
                        ),
                    ];
                    check(&format!("F3_tz_{i}"), &stmts, &format!("SELECT sf3_{i}()"));
                }
                _ => {
                    let v1 = rng.usize(40) as i32;
                    let op = *rng.pick(&["+", "-", "*"]);
                    let stmts = vec![
                        format!("CREATE TABLE st3a_{i} (id int primary key, x int, y int)"),
                        format!(
                            "CREATE TABLE st3b_{i} (id int primary key, pad text, x numeric(10,2), y numeric(10,2))"
                        ),
                        format!(
                            "CREATE FUNCTION stg3_{i}() RETURNS trigger LANGUAGE plpgsql AS $$
                             BEGIN NEW.y := NEW.x {op} 3; RETURN NEW; END; $$"
                        ),
                        format!(
                            "CREATE TRIGGER tga_{i} BEFORE INSERT ON st3a_{i} FOR EACH ROW EXECUTE FUNCTION stg3_{i}()"
                        ),
                        format!(
                            "CREATE TRIGGER tgb_{i} BEFORE INSERT ON st3b_{i} FOR EACH ROW EXECUTE FUNCTION stg3_{i}()"
                        ),
                        format!("INSERT INTO st3a_{i} VALUES (1, {v1}, 0)"),
                        format!("INSERT INTO st3b_{i} VALUES (1, 'p', {v1}.5, 0)"),
                    ];
                    check(
                        &format!("F3_trg_{i}"),
                        &stmts,
                        &format!("SELECT a.y::text, b.y::text FROM st3a_{i} a, st3b_{i} b"),
                    );
                }
            }
        }
    }
}
