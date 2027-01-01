//! Does a partial index list all rows that a `WHERE` clause allows?

use crate::ast::{BinaryOp, ColumnDef, Expr, IndexMethod, UnaryOp};
use crate::catalog::{IndexSchema, TableSchema};
use crate::compiled::split_and_conjuncts;
use crate::eval::{RowEnv, eval_expr};
use crate::executor::{alternatives, find_mutable_call, has_user_call, key_bound};
use crate::key_lookup::is_rounded;
use crate::planner::{extract_col_for_scan, is_const_or_param, same_index_expr};
use crate::types::{DataType, Value};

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
    table.implies(&table.predicate(filter), &table.predicate(condition))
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
    fn implies(&self, given: &Predicate<'_>, wanted: &Predicate<'_>) -> bool {
        use Predicate::*;
        match (given, wanted) {
            (Or(parts), _) => parts.iter().all(|p| self.implies(p, wanted)),
            (_, And(parts)) => parts.iter().all(|p| self.implies(given, p)),
            (And(parts), _) => {
                // A whole conjunction can also establish one branch of a disjunction,
                // e.g. (a AND b) implies ((a AND b) OR c).
                parts.iter().any(|p| self.implies(p, wanted))
                    || matches!(wanted, Or(branches) if branches.iter().any(|branch|
                        matches!(branch, And(_)) && self.implies(given, branch)))
            }
            (_, Or(parts)) => parts.iter().any(|p| self.implies(given, p)),
            (Compare(a), Compare(b)) => follows(a, b),
            (Columns(a, op, b), Columns(x, other, y)) => a == x && b == y && op == other,
            (IsNull(a, negated), IsNull(b, other)) => a == b && negated == other,
            (Compare((c, ..)), IsNull(col, true)) => c == col,
            (Columns(a, _, b), IsNull(col, true)) => a == col || b == col,
            (Other(e), IsNull(col, true)) => self.needs_value(e, *col),
            (Other(a), Other(b)) => {
                std::mem::discriminant(*a) == std::mem::discriminant(*b)
                    && same_index_expr(a, b, self.schema, self.alias)
            }
            _ => false,
        }
    }

    fn predicate<'a>(&self, e: &'a Expr) -> Predicate<'a> {
        use BinaryOp::*;
        use Predicate::{Compare, Other};
        let parts = |items: Vec<&'a Expr>| items.into_iter().map(|p| self.predicate(p)).collect();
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
            } if let Some(lo) = self.comparison(expr, Gte, low)
                && let Some(hi) = self.comparison(expr, Lte, high) =>
            {
                Predicate::And(vec![Compare(lo), Compare(hi)])
            }
            Expr::InList {
                expr,
                list,
                negated,
            } => {
                let op = if *negated { Neq } else { Eq };
                let items = list.iter().map(|item| self.comparison(expr, op, item));
                Self::list(op, items).unwrap_or(Other(e))
            }
            Expr::AnyAll {
                expr,
                op,
                all,
                right,
            } if matches!((op, all), (Eq, false) | (Neq, true)) => {
                self.array(expr, *op, right).unwrap_or(Other(e))
            }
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
                    // Stored enum comparisons can use rank functions. Keep the expressions
                    // for same_index_expr, which recognizes those wrappers.
                    if [a, b]
                        .iter()
                        .any(|&i| self.schema.columns[i].type_display.is_some())
                    {
                        return Other(e);
                    }
                    return if a <= b {
                        Predicate::Columns(a, *op, b)
                    } else {
                        Predicate::Columns(b, reversed, a)
                    };
                }
                self.comparison(left, *op, right)
                    .or_else(|| self.comparison(right, reversed, left))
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
    fn array<'a>(&self, expr: &Expr, op: BinaryOp, right: &Expr) -> Option<Predicate<'a>> {
        let column = self.column(expr)?;
        match right {
            Expr::ArrayLiteral(items) => {
                Self::list(op, items.iter().map(|item| self.comparison(expr, op, item)))
            }
            Expr::Literal(Value::Array(items)) => {
                Self::list(op, items.iter().map(|v| self.bound(column, op, v.clone())))
            }
            // pg_dump also emits casts of the whole array. Apply the cast to the values.
            Expr::Cast {
                expr: inner,
                data_type: DataType::Array(item),
                is_domain: false,
                type_name: None,
                ..
            } if crate::typing::comparable(&self.schema.columns[column].data_type, item)
                && matches!(&**inner, Expr::ArrayLiteral(items) if items.iter().all(is_const_or_param)) =>
            {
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
    fn needs_value(&self, given: &Expr, column: usize) -> bool {
        use BinaryOp::*;
        let is_it = |e: &Expr| self.column(e) == Some(column);
        match given {
            Expr::Binary {
                left,
                op: Eq | Neq | Lt | Lte | Gt | Gte | Like | ILike,
                right,
            } => is_it(left) || is_it(right),
            Expr::Between { expr, .. } | Expr::InList { expr, .. } => is_it(expr),
            Expr::AnyAll {
                expr, all: false, ..
            } => is_it(expr),
            // A column of truth values.
            Expr::Unary {
                op: UnaryOp::Not,
                expr,
            } => is_it(expr),
            e => is_it(e),
        }
    }

    /// `None` if values of the column could compare with `constant` in another way than with what it
    /// is as a value of the column's type.
    fn comparison(&self, column: &Expr, op: BinaryOp, constant: &Expr) -> Option<Comparison> {
        let column = self.column(column)?;
        if !is_const_or_param(constant) {
            return None;
        }
        // The parser also uses Text for named types until they are resolved.
        if let Expr::Cast {
            data_type,
            type_name,
            ..
        } = constant
            && (type_name.is_some()
                || !crate::typing::comparable(&self.schema.columns[column].data_type, data_type))
        {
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
