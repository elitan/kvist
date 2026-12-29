//! Direct evaluation of simple PL/pgSQL scalar expressions.
//!
//! A simple expression uses only variables, constants, operators, and immutable or stable built-in
//! functions that read no tables or session state (other than the already-synced time zone and
//! branch). It is classified once when bound and type-resolved once per parameter-type signature so
//! loops and row triggers skip snapshot refresh, fork nesting, and per-iteration AST walks.

use std::cell::RefCell;
use std::sync::{Arc, Mutex, OnceLock};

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
    /// `left op right` with optional narrowing cast (`int2`, `int4`, `float4`).
    Binary {
        left: Atom,
        op: BinaryOp,
        right: Atom,
        narrow: Option<DataType>,
    },
    /// General resolved simple expression evaluated via `eval_expr`.
    Expr(Expr),
}

/// Operand of [`PreparedExpr::Binary`].
#[derive(Debug)]
pub(super) enum Atom {
    /// 0-based index into `Bound::params`.
    Param(usize),
    Literal(Value),
}

/// Prepared expression for a specific dynamic parameter-type signature (e.g. trigger `NEW`/`OLD`
/// fields, `RECORD` fields, `%TYPE`/`%ROWTYPE` variables, or `CASE` operands).
#[derive(Debug)]
pub(super) struct DynamicPrepared {
    pub param_types: Vec<Option<DataType>>,
    /// For `Reference::Field` params: cached `(Columns Arc, col_index)` for fast `Arc::ptr_eq` hits.
    pub field_layout: Vec<Option<(Columns, usize)>>,
    pub prepared: Option<PreparedExpr>,
}

/// Per-`Bound` cache for a simple `Plan::Expr`.
#[derive(Debug)]
pub(super) struct SimpleCache {
    /// Present when all parameters have fixed built-in types that never change across calls.
    pub fixed_types: Option<Vec<Option<DataType>>>,
    /// Lazily resolved expression for `fixed_types`. `None` means fall back to `Host::eval`.
    pub fixed: OnceLock<Option<PreparedExpr>>,
    /// First dynamic resolution (lock-free hit for single-table triggers and loops).
    pub first_dynamic: OnceLock<Arc<DynamicPrepared>>,
    /// Latest dynamic resolution after schema/type changes or multi-table triggers.
    pub latest_dynamic: Mutex<Option<Arc<DynamicPrepared>>>,
}

impl SimpleCache {
    pub(super) fn new(params: &[Reference], variables: &[Variable]) -> Self {
        Self {
            fixed_types: fixed_param_types(params, variables),
            fixed: OnceLock::new(),
            first_dynamic: OnceLock::new(),
            latest_dynamic: Mutex::new(None),
        }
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
            !matches!(
                op,
                BinaryOp::Similar
                    | BinaryOp::WordSimilar
                    | BinaryOp::HasSimilarWord
                    | BinaryOp::StrictWordSimilar
                    | BinaryOp::HasStrictSimilarWord
            ) && is_simple_expr(left)
                && is_simple_expr(right)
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
        Expr::AnyAll { expr, right, .. } => is_simple_expr(expr) && is_simple_expr(right),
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
    param_types: &[Option<DataType>],
) -> Option<PreparedExpr> {
    if !is_simple_expr(expr) {
        return None;
    }
    let mut resolved = expr.clone();
    if needs_resolve(&resolved) {
        let params = RefCell::new(param_types.to_vec());
        let subquery = |_: &Query, _: &TypeEnv<'_>| Vec::new();
        let env = TypeEnv {
            names: &[],
            types: &[],
            outer: &[],
            parent: None,
            params: &params,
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
    }
    Some(prepare(resolved, param_types.len()))
}

fn as_atom(expr: &Expr, param_count: usize) -> Option<Atom> {
    match expr {
        Expr::Param(n) if *n >= 1 && *n <= param_count => Some(Atom::Param(*n - 1)),
        Expr::Literal(v) => Some(Atom::Literal(v.clone())),
        _ => None,
    }
}

fn prepare(expr: Expr, param_count: usize) -> PreparedExpr {
    if let Expr::Function { name, args, .. } = &expr
        && args.is_empty()
        && matches!(
            name.to_ascii_lowercase().as_str(),
            "now" | "transaction_timestamp" | "statement_timestamp"
        )
    {
        return PreparedExpr::Now;
    }
    let (inner, narrow) = match &expr {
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
            (&**inner, Some(data_type.clone()))
        }
        _ => (&expr, None),
    };
    if let Expr::Binary { left, op, right } = inner
        && !matches!(
            op,
            BinaryOp::And
                | BinaryOp::Or
                | BinaryOp::JsonGet
                | BinaryOp::JsonGetText
                | BinaryOp::JsonPath
                | BinaryOp::JsonPathText
        )
        && !op.is_shift()
        && let (Some(l), Some(r)) = (as_atom(left, param_count), as_atom(right, param_count))
    {
        return PreparedExpr::Binary {
            left: l,
            op: *op,
            right: r,
            narrow,
        };
    }
    PreparedExpr::Expr(expr)
}
