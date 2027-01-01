//! Does a partial index list all rows that a `WHERE` clause allows?

use std::collections::HashMap;

use crate::ast::{BinaryOp, ColumnDef, Expr, IndexMethod, UnaryOp};
use crate::catalog::{IndexSchema, TableSchema};
use crate::compiled::split_and_conjuncts;
use crate::eval::{RowEnv, eval_expr};
use crate::executor::{alternatives, find_mutable_call, for_each_child, has_user_call, key_bound};
use crate::key_lookup::is_rounded;
use crate::planner::{extract_col_for_scan, same_partial_index_expr};
use crate::types::{DataType, Value};

/// Upper bound on recursive proof steps in [`Table::implies`], preventing worst-case blowup on
/// adversarial alternating `AND`/`OR` trees.
const MAX_IMPLIES_STEPS: usize = 16_384;

/// Canonical comparison of user-defined type names (`"public.state"` == `"state"`).
pub(crate) fn same_type_name(a: &str, b: &str) -> bool {
    fn strip(s: &str) -> &str {
        s.split_once('.')
            .filter(|(schema, _)| schema.eq_ignore_ascii_case("public"))
            .map_or(s, |(_, name)| name)
    }
    strip(a).eq_ignore_ascii_case(strip(b))
}

/// Does a cast's `type_name` refer to the same enum as a column's `type_display` (`col_enum`)?
///
/// When `require_qualified` is true (for query and `ON CONFLICT` filters processed by
/// `qualify_query_types`), resolved casts always carry an explicit `"schema.name"` (including
/// `"public."`), so an unqualified `type_name` means the type was unresolved in `search_path`
/// and must not match a `public` enum.
pub(crate) fn matches_enum_cast(cast_type: &str, col_enum: &str, require_qualified: bool) -> bool {
    if require_qualified && !cast_type.contains('.') {
        return false;
    }
    same_type_name(cast_type, col_enum)
}

/// If `col` is a scalar enum column, return its canonical display name.
pub(crate) fn enum_column_type(col: &ColumnDef) -> Option<&str> {
    (col.data_type == DataType::Text && !col.is_domain)
        .then_some(col.type_display.as_deref())
        .flatten()
}

/// Can `index` find all rows that `filter` allows by its columns?
pub(crate) fn lists_all(
    index: &IndexSchema,
    schema: &TableSchema,
    alias: Option<&str>,
    filter: Option<&Expr>,
    env: &RowEnv<'_>,
) -> bool {
    !index.is_expression_index() && has_entries_for_all(index, schema, alias, filter, env)
}

/// The same for an index on columns or expressions.
pub(crate) fn has_entries_for_all(
    index: &IndexSchema,
    schema: &TableSchema,
    alias: Option<&str>,
    filter: Option<&Expr>,
    env: &RowEnv<'_>,
) -> bool {
    if index.method != IndexMethod::BTree {
        return false;
    }
    let (condition, filter) = match (&index.where_clause, filter) {
        (None, _) => return true,
        (Some(condition), Some(filter)) => (condition, filter),
        _ => return false,
    };
    // Entries may be out of date if the condition gives another result than when they were made.
    if !index.finds_rows || has_user_call(condition) || find_mutable_call(condition).is_some() {
        return false;
    }
    implies(filter, condition, schema, alias, env)
}

/// Both a scan and ON CONFLICT need the index to cover every row allowed by the filter.
/// Only scans depend on the additional checks above for trusting stored index entries.
pub(crate) fn implies(
    filter: &Expr,
    condition: &Expr,
    schema: &TableSchema,
    alias: Option<&str>,
    env: &RowEnv<'_>,
) -> bool {
    let table = Table { schema, alias, env };
    let given = table.predicate(filter, true);
    let wanted = table.predicate(condition, false);
    let mut budget = MAX_IMPLIES_STEPS;
    let mut memo = HashMap::new();
    table.implies(&given, &wanted, &mut budget, &mut memo)
}

struct Table<'a> {
    schema: &'a TableSchema,
    alias: Option<&'a str>,
    env: &'a RowEnv<'a>,
}

/// A comparison of a column with a constant.
type Comparison = (usize, BinaryOp, Value);

enum Predicate<'a> {
    And(Vec<Self>),
    Or(Vec<Self>),
    Compare(Comparison),
    Columns(usize, BinaryOp, usize),
    IsNull(usize, bool),
    Other(&'a Expr),
}

impl Table<'_> {
    /// Prove implication without distributing AND over OR. Every alternative of the filter
    /// must work, and each required conjunct may be proved by a different part of the filter.
    fn implies(
        &self,
        given: &Predicate<'_>,
        wanted: &Predicate<'_>,
        budget: &mut usize,
        memo: &mut HashMap<(usize, usize), bool>,
    ) -> bool {
        if *budget == 0 {
            return false;
        }
        *budget -= 1;
        let key = (
            given as *const Predicate<'_> as usize,
            wanted as *const Predicate<'_> as usize,
        );
        if let Some(&cached) = memo.get(&key) {
            return cached;
        }
        use Predicate::*;
        let result = match (given, wanted) {
            (Or(parts), _) => parts.iter().all(|p| self.implies(p, wanted, budget, memo)),
            (_, And(parts)) => parts.iter().all(|p| self.implies(given, p, budget, memo)),
            (And(parts), _) => {
                // A whole conjunction can also establish one branch of a disjunction,
                // e.g. (a AND b) implies ((a AND b) OR c).
                parts.iter().any(|p| self.implies(p, wanted, budget, memo))
                    || matches!(wanted, Or(branches) if branches.iter().any(|branch|
                        matches!(branch, And(_)) && self.implies(given, branch, budget, memo)))
            }
            (_, Or(parts)) => parts.iter().any(|p| self.implies(given, p, budget, memo)),
            (Compare(a), Compare(b)) => follows(a, b),
            (Columns(a, op, b), Columns(x, other, y)) => a == x && b == y && op == other,
            (IsNull(a, negated), IsNull(b, other)) => a == b && negated == other,
            (Compare((c, ..)), IsNull(col, true)) => c == col,
            (Columns(a, _, b), IsNull(col, true)) => a == col || b == col,
            (Other(e), IsNull(col, true)) => self.needs_value(e, *col, true),
            (Other(a), Other(b)) => {
                std::mem::discriminant(*a) == std::mem::discriminant(*b)
                    && same_partial_index_expr(a, b, self.schema, self.alias)
            }
            _ => false,
        };
        if *budget > 0 {
            memo.insert(key, result);
        }
        result
    }

    fn predicate<'a>(&self, e: &'a Expr, require_qualified: bool) -> Predicate<'a> {
        use BinaryOp::*;
        use Predicate::{Compare, Other};
        let parts = |items: Vec<&'a Expr>| {
            items
                .into_iter()
                .map(|p| self.predicate(p, require_qualified))
                .collect()
        };
        match e {
            Expr::Binary { op: And, .. } => {
                let mut items = Vec::new();
                split_and_conjuncts(e, &mut items);
                Predicate::And(parts(items))
            }
            Expr::Binary { op: Or, .. } => Predicate::Or(parts(alternatives(e))),
            Expr::IsNull { expr, negated }
                if let Some(col) = self.column(expr)
                    && self.schema.columns[col].data_type.composite().is_none() =>
            {
                Predicate::IsNull(col, *negated)
            }
            Expr::Between {
                expr,
                low,
                high,
                negated: false,
            } if let Some(lo) = self.comparison(expr, Gte, low, require_qualified)
                && let Some(hi) = self.comparison(expr, Lte, high, require_qualified) =>
            {
                Predicate::And(vec![Compare(lo), Compare(hi)])
            }
            Expr::InList {
                expr,
                list,
                negated,
            } => {
                let op = if *negated { Neq } else { Eq };
                let items = list
                    .iter()
                    .map(|item| self.comparison(expr, op, item, require_qualified));
                Self::list(op, items).unwrap_or(Other(e))
            }
            Expr::AnyAll {
                expr,
                op,
                all,
                right,
            } if matches!((op, all), (Eq, false) | (Neq, true)) => self
                .array(expr, *op, right, require_qualified)
                .unwrap_or(Other(e)),
            Expr::Binary {
                left,
                op: op @ (Eq | Neq | Lt | Lte | Gt | Gte),
                right,
            } => {
                let reversed = match op {
                    Lt => Gt,
                    Lte => Gte,
                    Gt => Lt,
                    Gte => Lte,
                    op => *op,
                };
                if let (Some(a), Some(b)) = (self.column(left), self.column(right)) {
                    let (da, db) = (&self.schema.columns[a], &self.schema.columns[b]);
                    // Stored enum comparisons can use rank functions. Keep the expressions
                    // for same_partial_index_expr, which recognizes those wrappers.
                    if da.type_display.is_some()
                        || db.type_display.is_some()
                        || !crate::typing::comparable(&da.data_type, &db.data_type)
                    {
                        return Other(e);
                    }
                    return if a <= b {
                        Predicate::Columns(a, *op, b)
                    } else {
                        Predicate::Columns(b, reversed, a)
                    };
                }
                self.comparison(left, *op, right, require_qualified)
                    .or_else(|| self.comparison(right, reversed, left, require_qualified))
                    .map_or(Other(e), Compare)
            }
            _ => {
                let (expr, value) = match e {
                    Expr::Unary {
                        op: UnaryOp::Not,
                        expr,
                    } => (&**expr, false),
                    _ => (e, true),
                };
                match self.column(expr) {
                    Some(c) if self.schema.columns[c].data_type == DataType::Bool => {
                        Compare((c, Eq, Value::Bool(value)))
                    }
                    _ => Other(e),
                }
            }
        }
    }

    /// The planner can already have folded the array into a single literal.
    fn array<'a>(
        &self,
        expr: &Expr,
        op: BinaryOp,
        right: &Expr,
        require_qualified: bool,
    ) -> Option<Predicate<'a>> {
        let column = self.column(expr)?;
        let def = &self.schema.columns[column];
        match right {
            Expr::ArrayLiteral(items) => Self::list(
                op,
                items
                    .iter()
                    .map(|item| self.comparison(expr, op, item, require_qualified)),
            ),
            Expr::Literal(Value::Array(items)) => {
                Self::list(op, items.iter().map(|v| self.bound(column, op, v.clone())))
            }
            // pg_dump also emits casts of the whole array (`ARRAY[...]::text[]`, `'{a,b}'::text[]`,
            // `ARRAY[...]::state[]`, `'{a,b}'::state[]`). Apply the cast to the values.
            Expr::Cast {
                expr: inner,
                data_type: DataType::Array(item),
                numeric_precision: None,
                numeric_scale: None,
                is_domain: false,
                type_name,
                ..
            } => {
                let cast_ok = match (enum_column_type(def), type_name.as_deref()) {
                    (Some(col_enum), Some(tn)) => {
                        matches!(op, BinaryOp::Eq | BinaryOp::Neq)
                            && **item == DataType::Text
                            && matches_enum_cast(tn, col_enum, require_qualified)
                    }
                    (None, None) => crate::typing::comparable(&def.data_type, item),
                    _ => false,
                };
                if !cast_ok {
                    return None;
                }
                let inner_ok = match &**inner {
                    Expr::ArrayLiteral(items) => items
                        .iter()
                        .all(|it| self.is_safe_constant(def, op, it, false, require_qualified)),
                    Expr::Literal(Value::Text(_)) => true,
                    Expr::Param(_) => type_name.is_none(),
                    _ => false,
                };
                if !inner_ok {
                    return None;
                }
                let Value::Array(items) = eval_expr(right, self.env).ok()? else {
                    return None;
                };
                Self::list(op, items.into_iter().map(|v| self.bound(column, op, v)))
            }
            _ => None,
        }
    }

    /// IN and = ANY are disjunctions of equalities. NOT IN and <> ALL are conjunctions
    /// of inequalities. Never discard an unknown item, or infer non-nullness from an empty ALL.
    fn list<'a>(
        op: BinaryOp,
        items: impl Iterator<Item = Option<Comparison>>,
    ) -> Option<Predicate<'a>> {
        let mut values: Vec<_> = items.collect::<Option<_>>()?;
        if values.is_empty() {
            return None;
        }
        values.sort_unstable_by(|a, b| a.2.cmp(&b.2));
        values.dedup();
        let parts = values.into_iter().map(Predicate::Compare).collect();
        Some(if op == BinaryOp::Eq {
            Predicate::Or(parts)
        } else {
            Predicate::And(parts)
        })
    }

    fn column(&self, e: &Expr) -> Option<usize> {
        // Only unbounded casts of text to text preserve every value. In particular,
        // varchar(n) can truncate a value, and a domain can impose additional checks.
        if let Expr::Cast {
            expr,
            data_type: DataType::Text,
            numeric_precision: None,
            type_name: None,
            is_domain: false,
            ..
        } = e
        {
            let column = self.column(expr)?;
            let def = &self.schema.columns[column];
            return (def.data_type == DataType::Text && def.type_display.is_none())
                .then_some(column);
        }
        extract_col_for_scan(e, self.schema, self.alias)
            .and_then(|name| self.schema.col_index(name))
    }

    /// Is `given` only true for rows with a value in `column`?
    fn needs_value(&self, given: &Expr, column: usize, require_qualified: bool) -> bool {
        use BinaryOp::*;
        let def = &self.schema.columns[column];
        let is_it = |e: &Expr| self.column(e) == Some(column);
        match given {
            Expr::Binary {
                left,
                op: op @ (Eq | Neq | Lt | Lte | Gt | Gte),
                right,
            } => {
                (is_it(left) && self.is_comparable_operand(def, *op, right, require_qualified))
                    || (is_it(right)
                        && self.is_comparable_operand(def, *op, left, require_qualified))
            }
            Expr::Binary {
                left,
                op: Like | ILike,
                right,
            } => {
                def.data_type == DataType::Text
                    && enum_column_type(def).is_none()
                    && ((is_it(left)
                        && self.is_comparable_operand(def, Like, right, require_qualified))
                        || (is_it(right)
                            && self.is_comparable_operand(def, Like, left, require_qualified)))
            }
            Expr::Between {
                expr, low, high, ..
            } => {
                is_it(expr)
                    && self.is_comparable_operand(def, Gte, low, require_qualified)
                    && self.is_comparable_operand(def, Lte, high, require_qualified)
            }
            Expr::InList { expr, list, .. } => {
                is_it(expr)
                    && !list.is_empty()
                    && list
                        .iter()
                        .all(|item| self.is_comparable_operand(def, Eq, item, require_qualified))
            }
            Expr::AnyAll {
                expr,
                op: op @ (Eq | Neq | Lt | Lte | Gt | Gte | Like | ILike),
                all: false,
                right,
            } => {
                is_it(expr) && self.is_comparable_array_operand(def, *op, right, require_qualified)
            }
            // A column of truth values.
            Expr::Unary {
                op: UnaryOp::Not,
                expr,
            } => def.data_type == DataType::Bool && is_it(expr),
            e => def.data_type == DataType::Bool && is_it(e),
        }
    }

    fn is_comparable_operand(
        &self,
        def: &ColumnDef,
        op: BinaryOp,
        other: &Expr,
        require_qualified: bool,
    ) -> bool {
        if let Some(other_col) = self.column(other) {
            let other_def = &self.schema.columns[other_col];
            return match (enum_column_type(def), enum_column_type(other_def)) {
                (Some(a), Some(b)) => same_type_name(a, b),
                (None, None) => crate::typing::comparable(&def.data_type, &other_def.data_type),
                _ => false,
            };
        }
        if matches!(
            other,
            Expr::Literal(_) | Expr::Param(_) | Expr::Cast { .. } | Expr::Unary { .. }
        ) {
            if matches!(other, Expr::Literal(Value::Null)) {
                return true;
            }
            if !self.is_safe_constant(def, op, other, true, require_qualified) {
                return false;
            }
            return match other {
                Expr::Literal(v) if !matches!(v, Value::Text(_)) => {
                    enum_column_type(def).is_none()
                        && crate::typing::comparable(&def.data_type, &v.data_type())
                }
                _ => true,
            };
        }
        !has_disallowed_cast(other, enum_column_type(def), require_qualified)
    }

    fn is_comparable_array_operand(
        &self,
        def: &ColumnDef,
        op: BinaryOp,
        right: &Expr,
        require_qualified: bool,
    ) -> bool {
        if matches!(op, BinaryOp::Like | BinaryOp::ILike)
            && !(def.data_type == DataType::Text && enum_column_type(def).is_none())
        {
            return false;
        }
        match right {
            Expr::ArrayLiteral(items) => {
                !items.is_empty()
                    && items
                        .iter()
                        .all(|it| self.is_comparable_operand(def, op, it, require_qualified))
            }
            Expr::Literal(Value::Array(items)) => items.iter().all(|v| {
                v.is_null()
                    || matches!(v, Value::Text(_))
                    || (enum_column_type(def).is_none()
                        && crate::typing::comparable(&def.data_type, &v.data_type()))
            }),
            Expr::Cast {
                expr: inner,
                data_type: DataType::Array(item),
                numeric_precision: None,
                numeric_scale: None,
                is_domain: false,
                type_name,
                ..
            } => {
                let cast_ok = match (enum_column_type(def), type_name.as_deref()) {
                    (Some(col_enum), Some(tn)) => {
                        matches!(op, BinaryOp::Eq | BinaryOp::Neq)
                            && **item == DataType::Text
                            && matches_enum_cast(tn, col_enum, require_qualified)
                    }
                    (None, None) => crate::typing::comparable(&def.data_type, item),
                    _ => false,
                };
                cast_ok && !has_disallowed_cast(inner, enum_column_type(def), require_qualified)
            }
            _ => !has_disallowed_cast(right, enum_column_type(def), require_qualified),
        }
    }

    /// Whether `expr` is a constant (or parameter) whose value is safe to evaluate and compare
    /// against `def` under `op`, without bypassing domain checks, unknown type casts, or
    /// type-comparability rules.
    fn is_safe_constant(
        &self,
        def: &ColumnDef,
        op: BinaryOp,
        expr: &Expr,
        outer: bool,
        require_qualified: bool,
    ) -> bool {
        if let Some(col_enum) = enum_column_type(def) {
            if !matches!(op, BinaryOp::Eq | BinaryOp::Neq) {
                return false;
            }
            return match expr {
                Expr::Literal(Value::Text(_)) => true,
                Expr::Param(_) => outer,
                Expr::Cast {
                    expr: inner,
                    data_type: DataType::Text,
                    numeric_precision: None,
                    numeric_scale: None,
                    type_name: Some(tn),
                    is_domain: false,
                    ..
                } if matches_enum_cast(tn, col_enum, require_qualified) => {
                    self.is_safe_constant(def, op, inner, false, require_qualified)
                }
                _ => false,
            };
        }
        match expr {
            Expr::Literal(_) | Expr::Param(_) => true,
            Expr::Unary {
                op: UnaryOp::Plus | UnaryOp::Neg,
                expr: inner,
            } => {
                (!outer || is_numeric_or_interval(&def.data_type))
                    && is_numeric_unary_operand(inner)
                    && self.is_safe_constant(def, op, inner, false, require_qualified)
            }
            Expr::Unary {
                op: UnaryOp::Not,
                expr: inner,
            } => {
                (!outer || def.data_type == DataType::Bool)
                    && is_bool_unary_operand(inner)
                    && self.is_safe_constant(def, op, inner, false, require_qualified)
            }
            Expr::Cast {
                expr: inner,
                data_type,
                type_name,
                is_domain,
                ..
            } => {
                if *is_domain || type_name.is_some() {
                    return false;
                }
                if outer && !crate::typing::comparable(&def.data_type, data_type) {
                    return false;
                }
                self.is_safe_constant(def, op, inner, false, require_qualified)
            }
            _ => false,
        }
    }

    /// `None` if values of the column could compare with `constant` in another way than with what it
    /// is as a value of the column's type.
    fn comparison(
        &self,
        column: &Expr,
        op: BinaryOp,
        constant: &Expr,
        require_qualified: bool,
    ) -> Option<Comparison> {
        let column = self.column(column)?;
        let def = &self.schema.columns[column];
        if !self.is_safe_constant(def, op, constant, true, require_qualified) {
            return None;
        }
        self.bound(column, op, eval_expr(constant, self.env).ok()?)
    }

    fn bound(&self, column: usize, op: BinaryOp, value: Value) -> Option<Comparison> {
        use DataType as T;
        let ColumnDef {
            data_type,
            type_display,
            ..
        } = &self.schema.columns[column];
        // The labels of an enum are stored as text, but have another order.
        let is_known = type_display.is_none() || matches!(op, BinaryOp::Eq | BinaryOp::Neq);
        if !is_known {
            return None;
        }
        let fits = matches!(
            (&value, data_type),
            (
                Value::Text(_),
                T::Text
                    | T::Uuid
                    | T::Bool
                    | T::Int2
                    | T::Int4
                    | T::Int8
                    | T::Numeric
                    | T::Float8
                    | T::Date
                    | T::Timestamp
                    | T::Timestamptz,
            ) | (
                Value::Int64(_) | Value::Numeric(_),
                T::Int2 | T::Int4 | T::Int8 | T::Numeric | T::Float8,
            ) | (
                Value::Float64(_),
                T::Int2 | T::Int4 | T::Int8 | T::Float4 | T::Float8
            ) | (Value::Bool(_), T::Bool)
                | (Value::Uuid(_), T::Uuid)
                | (
                    Value::Date(_) | Value::Timestamp(_) | Value::LocalTimestamp(_),
                    T::Date | T::Timestamp | T::Timestamptz,
                )
        );
        if !fits || is_rounded(&value, data_type) {
            return None;
        }
        let (value, is_exact) = key_bound(value, data_type).ok()?;
        (is_exact && !value.is_null()).then_some((column, op, value))
    }
}

/// Is `wanted` true whenever `given` is?
fn follows((column, op, given): &Comparison, (other, wanted_op, wanted): &Comparison) -> bool {
    use BinaryOp::*;
    if column != other {
        return false;
    }
    let Some(order) = given.cmp_sql(wanted) else {
        return false;
    };
    match (op, wanted_op) {
        (Eq, Eq) => order.is_eq(),
        (Eq, Neq) => order.is_ne(),
        (Eq, Lt) | (Lte, Lt | Neq) => order.is_lt(),
        (Eq | Lt | Lte, Lte) | (Lt, Lt | Neq) => order.is_le(),
        (Eq, Gt) | (Gte, Gt | Neq) => order.is_gt(),
        (Eq | Gt | Gte, Gte) | (Gt, Gt | Neq) => order.is_ge(),
        (Neq, Neq) => order.is_eq(),
        _ => false,
    }
}

fn is_numeric_type(dt: &DataType) -> bool {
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

fn is_numeric_or_interval(dt: &DataType) -> bool {
    is_numeric_type(dt) || matches!(dt, DataType::Interval | DataType::Time)
}

fn is_numeric_unary_operand(expr: &Expr) -> bool {
    match expr {
        Expr::Literal(v) => !matches!(v, Value::Text(_)) && is_numeric_or_interval(&v.data_type()),
        Expr::Cast { data_type, .. } => is_numeric_or_interval(data_type),
        Expr::Unary {
            op: UnaryOp::Plus | UnaryOp::Neg,
            expr,
        } => is_numeric_unary_operand(expr),
        _ => false,
    }
}

fn is_bool_unary_operand(expr: &Expr) -> bool {
    match expr {
        Expr::Literal(Value::Bool(_)) => true,
        Expr::Cast {
            data_type: DataType::Bool,
            ..
        } => true,
        Expr::Unary {
            op: UnaryOp::Not,
            expr,
        } => is_bool_unary_operand(expr),
        _ => false,
    }
}

fn has_disallowed_cast(expr: &Expr, allowed_enum: Option<&str>, require_qualified: bool) -> bool {
    let mut bad = match expr {
        Expr::Cast {
            is_domain: true, ..
        } => true,
        Expr::Cast {
            type_name: Some(tn),
            data_type,
            numeric_precision,
            numeric_scale,
            ..
        } => !allowed_enum.is_some_and(|col_enum| {
            matches!(data_type, DataType::Text)
                && numeric_precision.is_none()
                && numeric_scale.is_none()
                && matches_enum_cast(tn, col_enum, require_qualified)
        }),
        _ => false,
    };
    if !bad {
        for_each_child(expr, &mut |child| {
            bad = bad || has_disallowed_cast(child, allowed_enum, require_qualified);
        });
    }
    bad
}

#[cfg(test)]
mod tests {
    use std::time::{Duration, Instant};

    use super::*;
    use crate::ast::Statement;
    use crate::parser::parse_one;

    fn test_schema() -> TableSchema {
        let Statement::CreateTable(ct) =
            parse_one("CREATE TABLE jobs (k INT PRIMARY KEY, status TEXT, a INT, b INT, x state)")
                .unwrap()
        else {
            panic!("expected create table");
        };
        TableSchema::from_create(1, ct.name, ct.columns, ct.table_constraints).unwrap()
    }

    fn parse_where(cond: &str) -> Expr {
        let stmt = parse_one(&format!("SELECT 1 FROM jobs WHERE {cond}")).unwrap();
        let Statement::Query(q) = stmt else {
            panic!("expected query");
        };
        let crate::ast::SetExpr::Select(sel) = q.body else {
            panic!("expected select");
        };
        sel.where_clause.unwrap()
    }

    fn alternating_and_or_expr(depth: usize, offset: i64) -> Expr {
        let cmp = |col: &str, v: i64| Expr::Binary {
            left: Box::new(Expr::Identifier(col.into())),
            op: BinaryOp::Eq,
            right: Box::new(Expr::Literal(Value::Int64(v))),
        };
        let mut expr = cmp("a", offset + depth as i64);
        for d in (0..depth).rev() {
            let leaf = cmp("b", offset + d as i64);
            let op = if d % 2 == 0 {
                BinaryOp::And
            } else {
                BinaryOp::Or
            };
            expr = Expr::Binary {
                left: Box::new(leaf),
                op,
                right: Box::new(expr),
            };
        }
        expr
    }

    #[test]
    fn implies_bounds_alternating_and_or_without_hang() {
        let schema = test_schema();
        let env = RowEnv::empty(&[], "main");
        let identical = alternating_and_or_expr(25, 0);
        let disjoint = alternating_and_or_expr(25, 100);
        // Also test a worst-case shape with AND on top of OR on top of AND... on both sides.
        let wide_given = Expr::Binary {
            left: Box::new(alternating_and_or_expr(25, 0)),
            op: BinaryOp::And,
            right: Box::new(alternating_and_or_expr(25, 50)),
        };
        let wide_wanted = Expr::Binary {
            left: Box::new(alternating_and_or_expr(25, 200)),
            op: BinaryOp::Or,
            right: Box::new(alternating_and_or_expr(25, 300)),
        };

        let start = Instant::now();
        assert!(implies(&identical, &identical, &schema, None, &env));
        assert!(!implies(&identical, &disjoint, &schema, None, &env));
        assert!(!implies(&wide_given, &wide_wanted, &schema, None, &env));
        assert!(
            start.elapsed() < Duration::from_secs(1),
            "alternating AND/OR implication took {:?}",
            start.elapsed()
        );
    }

    #[test]
    fn implies_rejects_unvalidated_casts_and_incomparable_operands() {
        let schema = test_schema();
        let env = RowEnv::empty(&[], "main");

        let cases = [
            ("a = +('1'::text)", "a = 1"),
            ("a = '1'::text", "a = 1"),
            ("a = '1'::text", "a IS NOT NULL"),
            ("a = status", "a IS NOT NULL"),
            (
                "status = 'pending'::no_such_type::text",
                "status = 'pending'",
            ),
            ("status = 'pending'::state", "status = 'pending'"),
            ("status = 'pending'::state", "status IS NOT NULL"),
            ("x = 'pending'::other_state", "x = 'pending'"),
            ("x = 'pending'::other_state", "x IS NOT NULL"),
            // Unqualified `::state` in a filter means unresolved when `public` is absent from search_path.
            ("x = 'pending'::state", "x = 'pending'"),
            ("x < 'pending'::state", "x < 'pending'"),
            ("a", "a IS NOT NULL"),
        ];
        for (filter, condition) in cases {
            let f = parse_where(filter);
            let c = parse_where(condition);
            assert!(
                !implies(&f, &c, &schema, None, &env),
                "expected {filter} NOT to imply {condition}"
            );
        }
        // Explicitly qualified `::public.state` in filter matches catalog `::state` or bare literal.
        assert!(implies(
            &parse_where("x = 'pending'::public.state"),
            &parse_where("x = 'pending'"),
            &schema,
            None,
            &env
        ));
        assert!(implies(
            &parse_where("x = 'pending'"),
            &parse_where("x = 'pending'::state"),
            &schema,
            None,
            &env
        ));
    }
}
