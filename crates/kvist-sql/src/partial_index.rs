//! Does a partial index list all rows that a `WHERE` clause allows?

use crate::ast::{BinaryOp, ColumnDef, Expr, IndexMethod, UnaryOp};
use crate::catalog::{IndexSchema, TableSchema};
use crate::compiled::split_and_conjuncts;
use crate::eval::{RowEnv, eval_expr};
use crate::executor::{
    alternatives, find_mutable_call, for_each_child, has_user_call, is_or, key_bound,
};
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
    // Most indexes that do not help are left out here, which takes far less than all the rest.
    if !index.finds_rows || !may_imply(filter, condition) {
        return false;
    }
    let table = Table { schema, alias, env };
    // Entries may be out of date if the condition gives another result than when they were made.
    table.implies(filter, condition)
        && !has_user_call(condition)
        && find_mutable_call(condition).is_none()
}

/// `false` if a part of `condition` is about columns that `filter` does not name, so that nothing in
/// `filter` can tell if it is true.
fn may_imply(filter: &Expr, condition: &Expr) -> bool {
    if let Expr::Binary {
        left,
        op: BinaryOp::And,
        right,
    } = condition
    {
        return may_imply(filter, left) && may_imply(filter, right);
    }
    // One is enough: `a = 1` implies `a = 1 OR b = 2`.
    let (mut has_columns, mut is_named) = (false, false);
    for_each_name(condition, &mut |wanted| {
        has_columns = true;
        is_named = is_named || {
            let mut found = false;
            for_each_name(filter, &mut |name| {
                found = found || name.eq_ignore_ascii_case(wanted);
            });
            found
        };
    });
    is_named || !has_columns
}

/// The names of all columns in `e`, without those of tables.
fn for_each_name(e: &Expr, f: &mut dyn FnMut(&str)) {
    match e {
        Expr::Identifier(name) => f(name),
        Expr::CompoundIdent(parts) => parts.last().into_iter().for_each(|name| f(name)),
        e => for_each_child(e, &mut |e| for_each_name(e, f)),
    }
}

struct Table<'a> {
    schema: &'a TableSchema,
    alias: Option<&'a str>,
    env: &'a RowEnv<'a>,
}

/// A comparison of a column with a constant.
type Comparison = (usize, BinaryOp, Value);

impl Table<'_> {
    /// Is `condition` true for all rows that `filter` is true for? If unsure, no.
    fn implies(&self, filter: &Expr, condition: &Expr) -> bool {
        let (mut given, mut wanted) = (Vec::new(), Vec::new());
        split_and_conjuncts(filter, &mut given);
        split_and_conjuncts(condition, &mut wanted);
        let is_met = |wanted: &Expr| given.iter().any(|given| self.part_implies(given, wanted));
        wanted.into_iter().all(|wanted| match wanted {
            // Each bound can come from another part.
            Expr::Between {
                expr,
                low,
                high,
                negated: false,
            } => {
                let bound = |op, bound: &Expr| Expr::Binary {
                    left: expr.clone(),
                    op,
                    right: Box::new(bound.clone()),
                };
                is_met(wanted)
                    || is_met(&bound(BinaryOp::Gte, low)) && is_met(&bound(BinaryOp::Lte, high))
            }
            wanted => is_met(wanted),
        })
    }

    /// The same for parts without `AND` at the top.
    fn part_implies(&self, given: &Expr, wanted: &Expr) -> bool {
        if is_or(given) {
            return alternatives(given)
                .into_iter()
                .all(|given| self.implies(given, wanted));
        }
        if is_or(wanted) {
            return alternatives(wanted)
                .into_iter()
                .any(|wanted| self.implies(given, wanted));
        }
        if let Expr::IsNull {
            expr,
            negated: true,
        } = wanted
            && let Some(column) = self.column(expr)
            && self.needs_value(given, column)
        {
            return true;
        }
        if let Expr::InList {
            expr,
            list,
            negated: false,
        } = wanted
        {
            // All values of `given` are in the list.
            let list: Vec<_> = (list.iter())
                .filter_map(|item| self.comparison(expr, BinaryOp::Eq, item))
                .collect();
            let values = self.values(given);
            return values.is_some_and(|values| {
                (values.iter()).all(|v| list.iter().any(|wanted| follows(v, wanted)))
            });
        }
        if let Some(wanted) = self.as_comparison(wanted) {
            return self.meets(given, &wanted);
        }
        std::mem::discriminant(given) == std::mem::discriminant(wanted)
            && same_index_expr(given, wanted, self.schema, self.alias)
    }

    fn column(&self, e: &Expr) -> Option<usize> {
        extract_col_for_scan(e, self.schema, self.alias)
            .and_then(|name| self.schema.col_index(name))
    }

    /// Is `given` only true for rows with a value in `column`?
    fn needs_value(&self, given: &Expr, column: usize) -> bool {
        use BinaryOp::*;
        let is_it = |e: &Expr| self.column(e) == Some(column);
        match given {
            Expr::IsNull { expr, negated } => *negated && is_it(expr),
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

    /// Is `wanted` true for all rows that `given` is true for?
    fn meets(&self, given: &Expr, wanted: &Comparison) -> bool {
        if let Expr::Between {
            expr,
            low,
            high,
            negated: false,
        } = given
        {
            let is_enough = |op, bound| {
                self.comparison(expr, op, bound)
                    .is_some_and(|given| follows(&given, wanted))
            };
            return is_enough(BinaryOp::Gte, low) || is_enough(BinaryOp::Lte, high);
        }
        if let Some(values) = self.values(given) {
            return values.iter().all(|given| follows(given, wanted));
        }
        self.as_comparison(given)
            .is_some_and(|given| follows(&given, wanted))
    }

    /// The only values that `given` allows for a column.
    fn values(&self, given: &Expr) -> Option<Vec<Comparison>> {
        match given {
            Expr::InList {
                expr,
                list,
                negated: false,
            } => (list.iter())
                .map(|item| self.comparison(expr, BinaryOp::Eq, item))
                .collect(),
            _ => (self.as_comparison(given))
                .filter(|(_, op, _)| *op == BinaryOp::Eq)
                .map(|given| vec![given]),
        }
    }

    fn as_comparison(&self, e: &Expr) -> Option<Comparison> {
        use BinaryOp::*;
        let truth = |e: &Expr, value| {
            let column = self.column(e)?;
            let is_bool = self.schema.columns[column].data_type == DataType::Bool;
            is_bool.then_some((column, Eq, Value::Bool(value)))
        };
        match e {
            Expr::Binary {
                left,
                op: op @ (Eq | Neq | Lt | Lte | Gt | Gte),
                right,
            } => (self.comparison(left, *op, right)).or_else(|| {
                let op = match op {
                    Lt => Gt,
                    Lte => Gte,
                    Gt => Lt,
                    Gte => Lte,
                    op => *op,
                };
                self.comparison(right, op, left)
            }),
            Expr::Unary {
                op: UnaryOp::Not,
                expr,
            } => truth(expr, false),
            e => truth(e, true),
        }
    }

    /// `None` if values of the column could compare with `constant` in another way than with what it
    /// is as a value of the column's type.
    fn comparison(&self, column: &Expr, op: BinaryOp, constant: &Expr) -> Option<Comparison> {
        use DataType as T;
        let column = self.column(column)?;
        let ColumnDef {
            data_type,
            type_display,
            ..
        } = &self.schema.columns[column];
        // The labels of an enum are stored as text, but have another order.
        let is_known = type_display.is_none() || matches!(op, BinaryOp::Eq | BinaryOp::Neq);
        if !is_known || !is_const_or_param(constant) {
            return None;
        }
        let value = eval_expr(constant, self.env).ok()?;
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
