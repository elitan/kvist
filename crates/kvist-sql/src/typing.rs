//! Types that expressions have before they run, by PostgreSQL's rules.
//!
//! Values do not say if an integer is an `int4` or an `int8`, and NULL has no type at all. What
//! depends on that is decided here: column types, where `int4` arithmetic overflows, and the type
//! that the branches of a `CASE` share.

use std::cell::RefCell;

use crate::ast::{BinaryOp, Expr, Query, UnaryOp};
use crate::builtins::is_builtin;
use crate::catalog::TableSchema;
use crate::composite::{RowField, RowType, composite_type, not_composite, whole_row};
use crate::error::{SqlError, SqlResult};
use crate::eval::{OuterRow, RowEnv};
use crate::executor::{for_each_child, for_each_child_mut};
use crate::geo::{self, SpatialKind};
use crate::parser::argument_value;
use crate::parser::optional_rows::marked;
use crate::stored_times::note_literal;
use crate::tsearch::functions::{operator_type, result_type};
use crate::types::{DataType, ShownType, Value};

/// The columns that an expression can refer to.
pub(crate) struct TypeEnv<'a> {
    pub names: &'a [(Option<String>, String)],
    pub types: &'a [DataType],
    /// Rows of the surrounding queries.
    pub outer: &'a [OuterRow],
    /// The surrounding query, if it does not run yet.
    pub parent: Option<&'a TypeEnv<'a>>,
    /// Types of `$1`, `$2` and so on, as far as they are known.
    pub params: &'a RefCell<Vec<Option<DataType>>>,
    /// Types of the columns of a query.
    pub subquery: &'a dyn Fn(&Query, &TypeEnv<'_>) -> Vec<Option<DataType>>,
    pub functions: &'a dyn UserFunctions,
    /// Only for the description of a result.
    pub shown: Option<&'a dyn NamedTypes>,
}

/// The functions that are not built in.
pub(crate) trait UserFunctions {
    /// The type of a call whose arguments have these types, or `None` if there is no such function.
    fn result_type(
        &self,
        name: &str,
        function_id: Option<u32>,
        args: &[Expr],
        types: &[Option<DataType>],
    ) -> Option<DataType>;

    /// The types that a call wants for its arguments. Empty if there is no such function.
    fn argument_types(
        &self,
        name: &str,
        function_id: Option<u32>,
        args: &[Expr],
        types: &[Option<DataType>],
    ) -> Vec<Option<DataType>>;

    /// The composite type with this name, if there is one.
    fn named_type(&self, name: &str) -> Option<RowType>;

    /// The row type of a composite, table, or view with this name (for `json[b]_populate_record`).
    fn row_type_of_name(&self, _name: &str) -> Option<RowType> {
        None
    }

    /// The name of the enum that a call returns.
    fn result_name(
        &self,
        _name: &str,
        _function_id: Option<u32>,
        _args: &[Expr],
        _types: &[Option<DataType>],
    ) -> Option<String> {
        None
    }

    /// Whether an enum type with this name exists.
    fn is_enum(&self, _name: &str) -> bool {
        false
    }

    /// Underlying base type of a domain with this name, if one exists.
    fn domain_base_type(&self, _name: &str) -> Option<DataType> {
        None
    }
}

/// Finds the types that only the description of a result has.
pub(crate) trait NamedTypes {
    /// The enum with this name.
    fn named(&self, name: &str) -> Option<ShownType>;
}

/// `t` without types that only the description of a result has.
pub(crate) fn plain(t: &T) -> T {
    match t {
        T::Shown(ShownType::INT2VECTOR) => T::Array(Box::new(T::Int2)),
        T::Shown(ShownType::OIDVECTOR) => T::Array(Box::new(T::Int4)),
        T::Shown(_) => T::Text,
        T::Array(item) => T::Array(Box::new(plain(item))),
        t => t.clone(),
    }
}

/// `type_of` for the description of a result. `None` if there is nothing special to it.
fn shown_type_of(expr: &Expr, kids: &[Option<T>], env: &TypeEnv<'_>) -> Option<Option<T>> {
    let types = env.shown?;
    let is_vector = |t: &Option<T>| matches!(t, Some(T::Shown(s)) if s.is_vector());
    let keeps_type = match expr {
        Expr::Function { name, .. } => name.eq_ignore_ascii_case("coalesce"),
        Expr::Cast { .. } | Expr::Case { .. } => true,
        _ => false,
    };
    if !keeps_type && kids.iter().any(is_vector) {
        return Some(None);
    }
    match expr {
        Expr::Cast {
            data_type,
            type_name,
            numeric_precision,
            ..
        } if plain(data_type) == *data_type => {
            let is_text = match data_type {
                T::Array(item) => **item == T::Text,
                t => *t == T::Text,
            };
            let shown = match type_name {
                _ if !is_text => return None,
                Some(name) => types.named(name)?,
                // Only `VARCHAR(n)` has a length.
                None if numeric_precision.is_some() => ShownType::VARCHAR,
                None => return None,
            };
            Some(Some(shown.of(data_type)))
        }
        Expr::Case { else_expr, .. } => {
            let mut results = case_results(expr, kids);
            if else_expr.is_some() {
                results.rotate_right(1);
            }
            Some(unify(results.into_iter()).ok().flatten())
        }
        Expr::Function {
            name,
            function_id,
            args,
            ..
        } => {
            let first = kids.first().cloned().flatten();
            match name.to_ascii_lowercase().as_str() {
                "pg_sleep"
                | "pg_notify"
                | "pg_advisory_lock"
                | "pg_advisory_xact_lock"
                | "pg_advisory_unlock_all" => Some(Some(T::Shown(ShownType::VOID))),
                // There is only one for `text`.
                "min" | "max" if first == Some(T::Shown(ShownType::VARCHAR)) => Some(Some(T::Text)),
                "nullif" if kids.contains(&Some(T::Shown(ShownType::VARCHAR))) => {
                    Some(Some(T::Text))
                }
                lower if !is_builtin(lower) => {
                    let kids: Vec<_> = (kids[..args.len()].iter())
                        .map(|t| t.as_ref().map(plain))
                        .collect();
                    let functions = env.functions;
                    let ty = functions.result_type(name, *function_id, args, &kids)?;
                    let named = functions.result_name(name, *function_id, args, &kids);
                    let shown = named.and_then(|name| types.named(&name));
                    Some(Some(shown.map_or_else(|| ty.clone(), |s| s.of(&ty))))
                }
                _ => None,
            }
        }
        _ => None,
    }
}

/// For places that can only use built-in functions.
struct NoFunctions;

impl UserFunctions for NoFunctions {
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

impl TypeEnv<'_> {
    fn column(&self, qualifier: Option<&str>, name: &str) -> Option<DataType> {
        let position = |names: &[(Option<String>, String)]| {
            names.iter().position(|(q, n)| {
                n.eq_ignore_ascii_case(name)
                    && qualifier.is_none_or(|want| {
                        q.as_deref().is_some_and(|q| q.eq_ignore_ascii_case(want))
                    })
            })
        };
        if let Some(i) = position(self.names) {
            return self.types.get(i).cloned();
        }
        if let Some(parent) = self.parent {
            return parent.column(qualifier, name);
        }
        let (row, i) = (self.outer.iter().rev()).find_map(|r| Some((r, position(&r.names)?)))?;
        if let Some(t) = row.types.get(i) {
            return Some(t.clone());
        }
        row.was_read.set();
        match &row.values[i] {
            // Either could be a smaller type.
            Value::Null | Value::Int64(_) | Value::Float64(_) => None,
            v => Some(v.data_type()),
        }
    }
}

impl TypeEnv<'_> {
    /// Does `found` hold for the qualifier and name of any column, here or further out?
    fn any_column(&self, found: &dyn Fn(Option<&str>, &str) -> bool) -> bool {
        let any =
            |names: &[(Option<String>, String)]| names.iter().any(|(q, n)| found(q.as_deref(), n));
        any(self.names)
            || self.outer.iter().any(|row| any(&row.names))
            || self.parent.is_some_and(|p| p.any_column(found))
    }

    /// Whether the innermost table with this name has the column. `None` if there is no such table.
    fn has_column_in(&self, table: &str, column: &str) -> Option<bool> {
        let find = |names: &[(Option<String>, String)]| {
            let is_it =
                |q: &Option<String>| q.as_deref().is_some_and(|q| q.eq_ignore_ascii_case(table));
            let mut own = names.iter().filter(|(q, _)| is_it(q)).peekable();
            own.peek()?;
            Some(column == "*" || own.any(|(_, n)| n.eq_ignore_ascii_case(column)))
        };
        find(self.names)
            .or_else(|| self.parent?.has_column_in(table, column))
            .or_else(|| self.outer.iter().rev().find_map(|row| find(&row.names)))
    }

    /// Fails if `expr` is the name of a column that does not exist.
    pub(crate) fn check_name(&self, expr: &Expr) -> SqlResult<()> {
        let is = |q: Option<&str>, name: &str| q.is_some_and(|q| q.eq_ignore_ascii_case(name));
        match expr {
            // The name of a table stands for its whole row.
            Expr::Identifier(name)
                if !self.any_column(&|q, n| n.eq_ignore_ascii_case(name) || is(q, name)) =>
            {
                Err(SqlError::undefined_column(name))
            }
            Expr::CompoundIdent(parts) => {
                let [table, name] = &parts[..] else {
                    // `same_names` has settled those with a schema.
                    return match &parts[..] {
                        [.., table, _] => Err(SqlError::missing_from_clause(table)),
                        _ => Ok(()),
                    };
                };
                // The innermost table with this name hides those further out.
                match self.has_column_in(table, name) {
                    Some(true) => Ok(()),
                    Some(false) => Err(SqlError::undefined_column_in(table, name)),
                    None => Err(SqlError::missing_from_clause(table)),
                }
            }
            _ => Ok(()),
        }
    }
}

impl TypeEnv<'_> {
    /// The table whose whole row `expr` is.
    fn table_of_row<'e>(&self, expr: &'e Expr) -> Option<&'e String> {
        match expr {
            Expr::Identifier(name) if self.is_table(name) => Some(name),
            Expr::CompoundIdent(parts) => match &parts[..] {
                [table, star] if star == "*" => Some(table),
                _ => None,
            },
            _ => None,
        }
    }

    /// Whether `name` is that of a table here, and so of its whole row.
    pub(crate) fn is_table(&self, name: &str) -> bool {
        let is_it = |q: Option<&str>, _: &str| q.is_some_and(|q| q.eq_ignore_ascii_case(name));
        self.any_column(&is_it) && !self.any_column(&|_, n| n.eq_ignore_ascii_case(name))
    }

    /// The type of the rows of a table, here or further out.
    fn row_type(&self, table: &str) -> Option<RowType> {
        let row = |names: &[(Option<String>, String)], ty: &dyn Fn(usize) -> DataType| {
            let field = |i: usize| RowField::of_type(&names[i].1, ty(i));
            let fields: Vec<_> = whole_row(names, table).map(field).collect();
            (!fields.is_empty()).then(|| RowType::of_fields(fields))
        };
        let own = row(self.names, &|i| {
            self.types.get(i).cloned().unwrap_or(DataType::Text)
        });
        if own.is_some() {
            return own;
        }
        if let Some(parent) = self.parent {
            return parent.row_type(table);
        }
        self.outer.iter().rev().find_map(|r| {
            let ty =
                |i: usize| (r.types.get(i).cloned()).unwrap_or_else(|| r.values[i].data_type());
            row(&r.names, &ty)
        })
    }

    /// The type that a cast converts to.
    fn cast_type(&self, data_type: &DataType, type_name: Option<&String>) -> DataType {
        let item = match data_type {
            DataType::Array(item) => item,
            scalar => scalar,
        };
        let is_array = matches!(data_type, DataType::Array(_));
        // Those of enums stay texts.
        let named = type_name.filter(|_| *item == DataType::Text);
        if let Some(name) = named {
            if let Some(ty) = self.functions.named_type(name) {
                return composite_type(ty, is_array);
            }
            if let Some(base) = self.functions.domain_base_type(name) {
                return match (is_array, &base) {
                    (true, DataType::Array(_)) | (false, _) => base,
                    (true, _) => DataType::Array(Box::new(base)),
                };
            }
        }
        data_type.clone()
    }
}

use DataType as T;

fn is_int(t: &T) -> bool {
    matches!(t, T::Int2 | T::Int4 | T::Oid | T::Xid | T::Int8)
}

fn is_number(t: &T) -> bool {
    is_int(t) || matches!(t, T::Numeric | T::Float4 | T::Float8)
}

fn is_time(t: &T) -> bool {
    matches!(t, T::Date | T::Timestamp | T::Timestamptz)
}

/// A time of day, without a date.
fn is_clock(t: &T) -> bool {
    matches!(t, T::Time | T::Timetz)
}

fn is_network(t: &T) -> bool {
    matches!(t, T::Inet | T::Cidr)
}

/// The type that values of both types can be converted to without an explicit cast.
pub(crate) fn common_type(a: &T, b: &T) -> Option<T> {
    if a == b {
        return Some(a.clone());
    }
    if let (T::Shown(_), _) | (_, T::Shown(_)) = (a, b) {
        // The first one of `text` and `varchar` counts.
        return Some(a.clone());
    }
    if let (T::Composite(a), T::Composite(b)) = (a, b) {
        // `ROW(...)` takes the type of the row next to it.
        return match (a.is_record(), b.is_record()) {
            (true, _) => Some(T::Composite(b.clone())),
            (_, true) => Some(T::Composite(a.clone())),
            _ => None,
        };
    }
    if let (T::Array(a), T::Array(b)) = (a, b) {
        return Some(T::Array(Box::new(common_type(a, b)?)));
    }
    if let (T::Spatial(a), T::Spatial(b)) = (a, b) {
        // A geometry becomes a geography without a cast, but not the other way around.
        return Some(match (a.kind, b.kind) {
            (SpatialKind::Geometry, SpatialKind::Geometry) => T::GEOMETRY,
            _ => T::GEOGRAPHY,
        });
    }
    let rank = |t: &T| match t {
        T::Int2 => 1,
        T::Int4 => 2,
        T::Oid | T::Xid => 3,
        T::Int8 => 4,
        T::Numeric => 5,
        T::Float4 => 6,
        T::Float8 => 7,
        T::Date => 11,
        T::Timestamp => 12,
        T::Timestamptz => 13,
        T::Time => 21,
        T::Timetz => 22,
        T::Cidr => 31,
        T::Inet => 32,
        _ => 0,
    };
    let both = |test: fn(&T) -> bool| test(a) && test(b);
    if both(is_number) || both(is_time) || both(is_clock) || both(is_network) {
        return Some(if rank(a) > rank(b) {
            a.clone()
        } else {
            b.clone()
        });
    }
    None
}

/// Can a foreign key of type `from` reference a column of type `to`?
pub(crate) fn can_reference(from: &T, to: &T) -> bool {
    let both = |test: fn(&T) -> bool| test(from) && test(to);
    let is_float = |t: &T| matches!(t, T::Float4 | T::Float8);
    match (from, to) {
        (T::Array(_), _) | (_, T::Array(_)) => from == to,
        (T::Time, T::Interval) | (T::Vector(_), T::Vector(_)) => true,
        // Those have an operator for both types.
        _ if both(is_int) || both(is_float) || both(is_time) || both(is_network) => true,
        _ => common_type(from, to).is_some_and(|t| t == to.without_spatial_modifiers()),
    }
}

/// Is there a comparison of these types?
pub(crate) fn comparable(a: &T, b: &T) -> bool {
    match (a, b) {
        (T::Spatial(a), T::Spatial(b)) => a.kind == b.kind,
        (T::Array(a), T::Array(b)) => comparable(a, b),
        (T::Composite(_), T::Composite(_)) => true,
        (T::Vector(_) | T::Array(_) | T::Text, T::Vector(_))
        | (T::Vector(_), T::Array(_) | T::Text) => true,
        _ => common_type(a, b).is_some(),
    }
}

pub(crate) fn undefined_operator(l: &T, op: BinaryOp, r: &T) -> SqlError {
    let (l, r) = (l.pg_display_name(), r.pg_display_name());
    SqlError::undefined_operator(format!("{l} {} {r}", op.symbol()))
}

/// Can a value of type `from` be stored in a column of type `to`?
pub(crate) fn is_assignable(from: &T, to: &T) -> bool {
    match (from, to) {
        (_, T::Text) | (T::Text | T::Array(_), T::Vector(_)) => true,
        (T::Vector(_), T::Vector(_) | T::Array(_)) => true,
        (T::Spatial(from), T::Spatial(to)) => {
            from.kind == to.kind || to.kind == SpatialKind::Geography
        }
        (T::Spatial(_), T::Bytea) | (T::Bytea, T::Spatial(_)) => true,
        (T::Composite(from), T::Composite(to)) => from.is_record() || from == to,
        (T::Array(from), T::Array(to)) => is_assignable(from, to),
        (T::Time, T::Interval) | (T::Timestamp | T::Timestamptz | T::Interval, T::Time) => true,
        (T::Timestamptz, T::Timetz) => true,
        (T::Inet, T::Cidr) => true,
        _ => common_type(from, to).is_some(),
    }
}

/// Can `CAST` convert `from` to `to`?
fn is_castable(from: &T, to: &T) -> bool {
    match (from, to) {
        (T::Text, _) | (T::Int4, T::Bool) | (T::Bool, T::Int4) => true,
        (T::Spatial(_), T::Spatial(_)) => true,
        (T::Spatial(from), T::Jsonb) => from.kind == SpatialKind::Geometry,
        (T::Jsonb, to) => is_number(to) || matches!(to, T::Bool | T::Jsonb | T::Text),
        (T::Array(from), T::Array(to)) => is_castable(from, to),
        _ => is_assignable(from, to),
    }
}

/// The common type of all that is known, and whether two of the types do not fit together.
fn unify<'a>(types: impl Iterator<Item = &'a Option<T>>) -> Result<Option<T>, (T, T)> {
    let mut acc: Option<T> = None;
    let mut has_unknown = false;
    for t in types {
        let Some(t) = t else {
            has_unknown = true;
            continue;
        };
        acc = Some(match acc {
            None => t.clone(),
            Some(prev) => common_type(&prev, t).ok_or_else(|| (prev, t.clone()))?,
        });
    }
    // The modifiers of a column say nothing about a literal next to it.
    Ok(match has_unknown {
        true => acc.map(|t| t.without_spatial_modifiers()),
        false => acc,
    })
}

/// Like `unify`, but an error for the user.
pub(crate) fn unify_or_fail<'a>(
    what: &str,
    types: impl Iterator<Item = &'a Option<T>>,
) -> SqlResult<Option<T>> {
    unify(types).map_err(|(a, b)| {
        let (a, b) = (a.pg_display_name(), b.pg_display_name());
        SqlError::Pg {
            code: "42804",
            message: format!("{what} types {a} and {b} cannot be matched"),
        }
    })
}

fn arithmetic(op: BinaryOp, l: Option<&T>, r: Option<&T>) -> Option<T> {
    use BinaryOp::{Add, Div, Mul, Sub};
    let (l, r) = match (l, r) {
        (Some(l), Some(r)) => (l, r),
        (Some(t), None) | (None, Some(t)) => {
            return match (t, op) {
                (T::Jsonb, Sub) => Some(T::Jsonb),
                (T::Timestamp | T::Timestamptz, Sub) => Some(T::Interval),
                (T::Date, Sub) => Some(T::Int4),
                (T::Interval, Mul | Div) | (T::Time, Sub | Mul | Div) => Some(T::Interval),
                (T::Time | T::Timetz, Add) | (T::Timetz, Sub) => Some(t.clone()),
                (t, _) if is_number(t) || is_time(t) || *t == T::Interval => Some(t.clone()),
                _ => None,
            };
        }
        (None, None) => return None,
    };
    match (l, r) {
        (T::Float4, T::Float4) => Some(T::Float4),
        (T::Float4 | T::Float8, r) if is_number(r) => Some(T::Float8),
        (l, T::Float4 | T::Float8) if is_number(l) => Some(T::Float8),
        // Nobody calculates with those of the catalog, but the result may not fit.
        (T::Oid | T::Xid, r) if is_int(r) => Some(T::Int8),
        (l, T::Oid | T::Xid) if is_int(l) => Some(T::Int8),
        (l, r) if is_number(l) && is_number(r) => common_type(l, r),
        (T::Date, T::Date) if op == Sub => Some(T::Int4),
        (T::Date, r) if is_int(r) && matches!(op, Add | Sub) => Some(T::Date),
        (l, T::Date) if is_int(l) && op == Add => Some(T::Date),
        (l, r) if is_time(l) && is_time(r) && op == Sub => Some(T::Interval),
        (T::Date, T::Interval) | (T::Interval, T::Date) => Some(T::Timestamp),
        (T::Timestamp | T::Timestamptz, T::Interval) => Some(l.clone()),
        (T::Interval, T::Timestamp | T::Timestamptz) if op == Add => Some(r.clone()),
        (T::Interval, T::Interval) if matches!(op, Add | Sub) => Some(T::Interval),
        (T::Interval, r) if is_number(r) && matches!(op, Mul | Div) => Some(T::Interval),
        (l, T::Interval) if is_number(l) && op == Mul => Some(T::Interval),
        (T::Jsonb, r) if op == Sub && (is_int(r) || matches!(r, T::Text | T::Array(_))) => {
            Some(T::Jsonb)
        }
        (l, r) if is_clock(l) || is_clock(r) => clock_arithmetic(op, l, r),
        _ => None,
    }
}

/// `arithmetic` where at least one side is a time of day.
fn clock_arithmetic(op: BinaryOp, l: &T, r: &T) -> Option<T> {
    use BinaryOp::{Add, Sub};
    match (op, l, r) {
        (Add, T::Date, T::Time) | (Add, T::Time, T::Date) => Some(T::Timestamp),
        (Add, T::Date, T::Timetz) | (Add, T::Timetz, T::Date) => Some(T::Timestamptz),
        (Add | Sub, T::Time | T::Timetz, T::Interval) => Some(l.clone()),
        (Add, T::Interval, T::Time | T::Timetz) => Some(r.clone()),
        (Sub, T::Time, T::Time) => Some(T::Interval),
        (_, T::Time, T::Time) => None,
        // Everywhere else, a `time` becomes an interval.
        (_, T::Time, r) => arithmetic(op, Some(&T::Interval), Some(r)),
        (_, l, T::Time) => arithmetic(op, Some(l), Some(&T::Interval)),
        _ => None,
    }
}

/// The type of `<<` or `>>`, which is that of the number whose bits move. `None` if there is no such
/// operator.
fn shift_type(l: Option<&T>, r: Option<&T>) -> Option<T> {
    match (l, r) {
        (_, Some(r)) if !matches!(r, T::Int2 | T::Int4) => None,
        (Some(l), _) => is_int(l).then(|| l.clone()),
        (None, _) => Some(T::Int4),
    }
}

/// The function behind `<<` or `>>` for integers of type `ty`. The name says how large these are,
/// which values do not.
pub(crate) fn shift_function(op: BinaryOp, ty: &T) -> &'static str {
    match (op, ty) {
        (BinaryOp::ShiftLeft, T::Int2) => "int2shl",
        (BinaryOp::ShiftLeft, T::Int8) => "int8shl",
        (BinaryOp::ShiftLeft, _) => "int4shl",
        (_, T::Int2) => "int2shr",
        (_, T::Int8) => "int8shr",
        _ => "int4shr",
    }
}

/// The type of an array after an element or array of type `other` is added to it.
fn extended_array(array: &T, other: Option<&T>) -> T {
    let common = match (array, other) {
        (_, Some(b @ T::Array(_))) => common_type(array, b),
        (T::Array(item), Some(t)) => common_type(item, t).map(|t| T::Array(Box::new(t))),
        _ => None,
    };
    common.unwrap_or_else(|| array.clone())
}

/// Is an operator between these the one of `pg_trgm`, where numbers or vectors have one as well?
fn is_text_operator(l: Option<&T>, r: Option<&T>) -> bool {
    let is_text = |t: Option<&T>| t == Some(&T::Text);
    (is_text(l) && (r.is_none() || is_text(r))) || (l.is_none() && is_text(r))
}

fn binary(op: BinaryOp, l: Option<&T>, r: Option<&T>) -> Option<T> {
    use BinaryOp::*;
    let or_text = |t: Option<&T>| t.cloned().unwrap_or(T::Text);
    if let Some(t) = operator_type(op, &or_text(l), &or_text(r)) {
        return Some(t);
    }
    match op {
        Mod if is_text_operator(l, r) => Some(T::Bool),
        Add | Sub | Mul | Div | Mod | BitAnd | BitOr | BitXor => arithmetic(op, l, r),
        ShiftLeft | ShiftRight if [l, r].into_iter().flatten().any(is_network) => Some(T::Bool),
        ShiftLeft | ShiftRight => shift_type(l, r),
        Concat => Some(match (l, r) {
            (Some(a @ T::Array(_)), t) | (t, Some(a @ T::Array(_))) => extended_array(a, t),
            (Some(T::Jsonb), Some(T::Jsonb) | None) | (None, Some(T::Jsonb)) => T::Jsonb,
            // With a text, it is the bytes as they are written that are joined.
            (Some(T::Bytea), Some(T::Bytea) | None) | (None, Some(T::Bytea)) => T::Bytea,
            _ => T::Text,
        }),
        JsonGet | JsonPath => Some(T::Jsonb),
        JsonGetText | JsonPathText => Some(T::Text),
        VecL2 if is_text_operator(l, r) => Some(T::Float4),
        VecL2 | VecCosine | VecIp => Some(T::Float8),
        _ => Some(T::Bool),
    }
}

/// Element type of `generate_series` with arguments of these types.
pub(crate) fn series_type(args: &[Option<DataType>]) -> DataType {
    let has = |t: T| args.contains(&Some(t));
    if has(T::Timestamptz) || has(T::Date) || args.len() > 3 {
        // With a time zone, it is always this one.
        T::Timestamptz
    } else if has(T::Timestamp) {
        T::Timestamp
    } else if has(T::Numeric) || has(T::Float8) || has(T::Float4) {
        T::Numeric
    } else if has(T::Int8) {
        T::Int8
    } else {
        T::Int4
    }
}

/// Result type of the function `name`, or `None` for one that is not known here.
fn function(name: &str, args: &[Option<T>]) -> Option<T> {
    let first = args.first().cloned().flatten();
    Some(match name {
        "count"
        | "row_number"
        | "rank"
        | "dense_rank"
        | "pg_database_size"
        | "pg_total_relation_size"
        | "pg_relation_size"
        | "pg_table_size"
        | "txid_current"
        | "kvist_current_commit"
        | "kvist_last_commit"
        | "kvist_unregister_read_sets_by_prefix"
        | "hashtextextended" => T::Int8,
        "length"
        | "char_length"
        | "character_length"
        | "octet_length"
        | "position"
        | "strpos"
        | "ntile"
        | "array_length"
        | "array_upper"
        | "array_lower"
        | "cardinality"
        | "array_position"
        | "generate_subscripts"
        | "jsonb_array_length"
        | "json_array_length"
        | "num_nulls"
        | "num_nonnulls"
        | "int4shl"
        | "int4shr"
        | "get_byte"
        | "hashtext"
        | "pg_backend_pid" => T::Int4,
        "int2shl" | "int2shr" => T::Int2,
        "int8shl" | "int8shr" => T::Int8,
        "set_byte" => T::Bytea,
        "overlay" | "substring" | "substr" => {
            match args.iter().take(2).any(|t| *t == Some(T::Bytea)) {
                true => T::Bytea,
                false => T::Text,
            }
        }
        "sum" => match first? {
            T::Int2 | T::Int4 | T::Oid | T::Xid => T::Int8,
            T::Int8 => T::Numeric,
            t => t,
        },
        "avg" => match first? {
            T::Float4 | T::Float8 => T::Float8,
            T::Interval => T::Interval,
            t if is_number(&t) => T::Numeric,
            _ => return None,
        },
        // Unlike PostgreSQL, also for `numeric`.
        "sqrt" | "power" | "pow" => T::Float8,
        "log" => match args {
            [Some(T::Numeric)] | [_, _] => T::Numeric,
            _ => T::Float8,
        },
        "round" | "trunc" | "ceil" | "ceiling" | "floor" => {
            let is_float = |t: &T| matches!(t, T::Float4 | T::Float8);
            let all_exact = !args.iter().flatten().any(is_float);
            let has_digits = name == "round" && args.len() > 1;
            match has_digits || (all_exact && args.contains(&Some(T::Numeric))) {
                true => T::Numeric,
                false => T::Float8,
            }
        }
        "min" | "max" | "first_value" | "last_value" | "nth_value" | "abs" | "__kvist_slice" => {
            first?
        }
        "nullif" => nullif_type(&first, args.get(1)?)?,
        "lag" | "lead" => {
            let default = args.get(2).cloned().flatten();
            unify([first, default].iter()).ok()??
        }
        "greatest" | "least" | "coalesce" => unify(args.iter()).ok()??,
        "percent_rank" | "cume_dist" | "random" | "date_part" | "bm25_score" | "rrf_score" => {
            T::Float8
        }
        "extract" => T::Numeric,
        "json_agg"
        | "jsonb_agg"
        | "json_object_agg"
        | "jsonb_object_agg"
        | "json_build_object"
        | "jsonb_build_object"
        | "json_build_array"
        | "jsonb_build_array"
        | "to_json"
        | "to_jsonb"
        | "row_to_json"
        | "jsonb_strip_nulls"
        | "json_strip_nulls"
        | "jsonb_extract_path"
        | "json_extract_path"
        | "jsonb_path_query"
        | "jsonb_path_query_array"
        | "jsonb_path_query_first" => T::Jsonb,
        "bool_and"
        | "bool_or"
        | "jsonb_path_exists"
        | "jsonb_path_match"
        | "every"
        | "fts_match"
        | "pg_is_in_recovery"
        | "pg_table_is_visible"
        | "pg_type_is_visible"
        | "pg_function_is_visible"
        | "pg_collation_is_visible"
        | "pg_try_advisory_lock"
        | "pg_try_advisory_xact_lock"
        | "pg_advisory_unlock"
        | "has_parameter_privilege"
        | "has_schema_privilege"
        | "has_table_privilege"
        | "has_database_privilege"
        | "has_sequence_privilege"
        | "has_function_privilege"
        | "has_any_column_privilege"
        | "pg_has_role"
        | "pg_relation_is_publishable"
        | "kvist_unregister_read_set"
        | "starts_with"
        | "__kvist_distinct_from"
        | "__kvist_not_distinct_from"
        | "__kvist_compare_rows"
        | "__kvist_similar_to" => T::Bool,
        "now"
        | "clock_timestamp"
        | "statement_timestamp"
        | "transaction_timestamp"
        | "pg_postmaster_start_time"
        | "make_timestamptz" => T::Timestamptz,
        "current_date" | "make_date" => T::Date,
        "current_time" => T::Timetz,
        "localtime" | "make_time" => T::Time,
        "localtimestamp" | "make_timestamp" => T::Timestamp,
        "make_interval" => T::Interval,
        "pg_blocking_pids" => T::Array(Box::new(T::Int4)),
        "to_regclass"
        | "__kvist_to_regclass_oid"
        | "to_regproc"
        | "to_regprocedure"
        | "to_regtype"
        | "to_regnamespace"
        | "to_regrole" => T::Oid,
        "__kvist_to_regclass_text" => T::Text,
        "__kvist_regclass"
        | "__kvist_regclass_oid"
        | "__kvist_regproc"
        | "__kvist_regproc_oid"
        | "__kvist_regprocedure"
        | "__kvist_regprocedure_oid"
        | "__kvist_regnamespace"
        | "__kvist_regrole"
        | "__kvist_regconfig"
        | "__kvist_regdictionary"
        | "__kvist_regoper"
        | "__kvist_regoperator"
        | "__kvist_regcollation"
        | "pg_current_xact_id"
        | "nextval"
        | "currval"
        | "lastval"
        | "setval"
        | "pg_sequence_last_value" => T::Int8,
        "__kvist_regclass_array"
        | "__kvist_regproc_array"
        | "__kvist_regprocedure_array"
        | "__kvist_regtype_array"
        | "__kvist_regnamespace_array"
        | "__kvist_regrole_array"
        | "__kvist_regconfig_array"
        | "__kvist_regdictionary_array"
        | "__kvist_regoper_array"
        | "__kvist_regoperator_array"
        | "__kvist_regcollation_array" => T::Array(Box::new(T::Int4)),
        "__kvist_enum_rank" => match first {
            Some(t) if t.composite().is_some() => t,
            Some(T::Array(_)) => T::Array(Box::new(T::Int4)),
            _ => T::Int4,
        },
        "__kvist_enum_label" => match first {
            Some(t) if t.composite().is_some() => t,
            Some(T::Array(_)) => T::Array(Box::new(T::Text)),
            _ => T::Text,
        },
        "__kvist_regclass_text"
        | "__kvist_regproc_text"
        | "__kvist_regprocedure_text"
        | "__kvist_jsonpath"
        | "pg_get_serial_sequence"
        | "pg_tablespace_location" => T::Text,
        "__kvist_jsonpath_array" => T::Array(Box::new(T::Text)),
        "pg_partition_ancestors" => first?,
        // With a time zone.
        "date_trunc" if args.len() == 3 => T::Timestamptz,
        "date_trunc" => match args.get(1).cloned().flatten()? {
            T::Date => T::Timestamptz,
            T::Time => T::Interval,
            t => t,
        },
        "gen_random_uuid" | "uuid_generate_v4" | "uuidv7" | "gen_uuid_v7" => T::Uuid,
        "generate_series" => series_type(args),
        crate::parser::NAMED_ARG => args.get(1).cloned().flatten()?,
        crate::parser::VARIADIC_ARG => first?,
        "jsonb_set" | "jsonb_array_elements" | "json_array_elements" => T::Jsonb,
        "timezone" => match args.get(1).cloned().flatten() {
            Some(T::Timestamptz | T::Date) => T::Timestamp,
            Some(T::Timestamp) => T::Timestamptz,
            Some(T::Time | T::Timetz) => T::Timetz,
            // A string literal is a point in time, too.
            None => T::Timestamp,
            _ => return None,
        },
        "unnest" => match first? {
            T::Array(inner) => *inner,
            T::TsVector => T::Composite(crate::executor::tsvector_unnest_row_type()),
            t => t,
        },
        "array_agg" => match first? {
            t @ T::Array(_) => t,
            t => T::Array(Box::new(t)),
        },
        "array_fill" => T::Array(Box::new(first.unwrap_or(T::Text))),
        "array_append" | "array_cat" | "array_prepend" => {
            let second = args.get(1).cloned().flatten();
            let (array, other) = match name {
                "array_prepend" => (second, first),
                _ => (first, second),
            };
            match (array, other) {
                (Some(array), other) => extended_array(&array, other.as_ref()),
                (None, Some(item)) if name != "array_cat" => T::Array(Box::new(item)),
                (None, array) => array?,
            }
        }
        "string_to_array"
        | "current_schemas"
        | "regexp_match"
        | "regexp_matches"
        | "regexp_split_to_array" => T::Array(Box::new(T::Text)),
        "concat"
        | "acldefault"
        | "pg_get_ruledef"
        | "pg_get_partkeydef"
        | "concat_ws"
        | "lower"
        | "upper"
        | "trim"
        | "btrim"
        | "ltrim"
        | "rtrim"
        | "replace"
        | "repeat"
        | "lpad"
        | "rpad"
        | "regexp_replace"
        | "md5"
        | "normalize"
        | "left"
        | "right"
        | "split_part"
        | "array_to_string"
        | "jsonb_typeof"
        | "json_typeof"
        | "jsonb_array_elements_text"
        | "json_array_elements_text"
        | "jsonb_object_keys"
        | "json_object_keys"
        | "regexp_split_to_table"
        | "string_to_table"
        | "jsonb_extract_path_text"
        | "json_extract_path_text"
        | "version"
        | "merge_action"
        | "current_database"
        | "current_role"
        | "current_schema"
        | "current_user"
        | "session_user"
        | "pg_typeof"
        | "current_setting"
        | "set_config"
        | "format_type"
        | "pg_get_indexdef"
        | "pg_get_constraintdef"
        | "pg_get_viewdef"
        | "pg_get_expr"
        | "obj_description"
        | "col_description"
        | "quote_ident"
        | "quote_literal"
        | "quote_nullable"
        | "format"
        | "pg_get_functiondef"
        | "pg_get_function_arguments"
        | "pg_get_function_identity_arguments"
        | "pg_get_function_result"
        | "pg_get_triggerdef" => T::Text,
        "pg_trigger_depth"
        | "pg_basetype"
        | "pg_relation_is_updatable"
        | "_pg_truetypid"
        | "_pg_truetypmod"
        | "_pg_char_max_length" => T::Int4,
        "__kvist_row" | "jsonb_each" | "json_each" | "jsonb_each_text" | "json_each_text"
        | "json_to_record" | "jsonb_to_record" | "json_to_recordset" | "jsonb_to_recordset" => {
            T::Composite(RowType::RECORD)
        }
        "json_populate_record"
        | "jsonb_populate_record"
        | "json_populate_recordset"
        | "jsonb_populate_recordset" => first.unwrap_or(T::Composite(RowType::RECORD)),
        _ => {
            return result_type(name)
                .or_else(|| crate::extensions::result_type(name))
                .or_else(|| geo::functions::result_type(name, args))
                .or_else(|| crate::encoding::result_type(name))
                .or_else(|| crate::net::result_type(name, args))
                .or_else(|| crate::scalar::result_type(name, args));
        }
    })
}

/// Type of `expr` if its direct operands, in the order of `for_each_child`, have the types `kids`.
fn type_of(expr: &Expr, kids: &[Option<T>], env: &TypeEnv<'_>) -> Option<T> {
    if let Some(shown) = shown_type_of(expr, kids, env) {
        return shown;
    }
    match expr {
        Expr::Literal(Value::Int64(n)) => Some(if i32::try_from(*n).is_ok() {
            T::Int4
        } else {
            T::Int8
        }),
        // A string can still become anything.
        Expr::Literal(Value::Null | Value::Text(_)) => None,
        // So can an array without values: a cast of one that ran already leaves no type.
        Expr::Literal(Value::Array(items)) if items.iter().all(Value::is_null) => None,
        Expr::Literal(v) => Some(v.data_type()),
        Expr::Param(n) => env.params.borrow().get(n.checked_sub(1)?)?.clone(),
        Expr::Wildcard | Expr::Default => None,
        Expr::Identifier(name) => {
            (env.column(None, name)).or_else(|| env.row_type(name).map(T::Composite))
        }
        Expr::CompoundIdent(parts) => match &parts[..] {
            [q, star] if star == "*" => env.row_type(q).map(T::Composite),
            [q, name] => env.column(Some(q), name),
            [name] => env.column(None, name),
            _ => None,
        },
        Expr::Binary { left, op, right } => match op {
            BinaryOp::Mod if is_text_literal(left) && is_text_literal(right) => Some(T::Bool),
            BinaryOp::VecL2 if are_compared_texts(left, right) => Some(T::Float4),
            _ => binary(*op, kids[0].as_ref(), kids[1].as_ref()),
        },
        Expr::Unary {
            op: UnaryOp::Not, ..
        } => Some(T::Bool),
        Expr::Unary {
            op: UnaryOp::Neg, ..
        } if kids[0] == Some(T::Time) => Some(T::Interval),
        Expr::Unary { .. } => kids[0].clone(),
        Expr::IsNull { .. }
        | Expr::Between { .. }
        | Expr::InList { .. }
        | Expr::InSubquery { .. }
        | Expr::AnyAll { .. }
        | Expr::Exists { .. } => Some(T::Bool),
        Expr::Subscript { .. } => match kids[0].clone()? {
            T::Array(inner) => Some(*inner),
            T::Jsonb => Some(T::Jsonb),
            _ => None,
        },
        Expr::Subquery(q) => (env.subquery)(q, env).into_iter().next()?,
        Expr::Cast {
            data_type,
            type_name,
            ..
        } => Some(env.cast_type(data_type, type_name.as_ref())),
        Expr::Field { name, .. } => field_type(name, kids[0].as_ref()),
        Expr::Case { .. } => unify(case_results(expr, kids).into_iter()).ok()?,
        Expr::Function {
            name,
            function_id,
            args,
            ..
        } => {
            if name == "__kvist_array_subquery"
                && let Some(Expr::Subquery(_)) = args.first()
            {
                return Some(T::Array(Box::new(kids[0].clone().unwrap_or(T::Text))));
            }
            // The operands after the arguments belong to `FILTER`, `ORDER BY` and `OVER`.
            if !is_builtin(name) {
                return (env.functions).result_type(name, *function_id, args, &kids[..args.len()]);
            }
            let lower = name.to_ascii_lowercase();
            if matches!(
                lower.as_str(),
                "json_populate_record"
                    | "jsonb_populate_record"
                    | "json_populate_recordset"
                    | "jsonb_populate_recordset"
            ) && let Some(Expr::Cast {
                data_type,
                type_name: Some(tn),
                ..
            }) = args.first().map(crate::parser::argument_value)
                && !matches!(data_type, T::Array(_))
                && let Some(row_ty) = env.functions.row_type_of_name(tn)
            {
                return Some(T::Composite(row_ty));
            }
            function(&lower, &kids[..args.len()])
        }
        Expr::ArrayLiteral(items) if items.is_empty() => None,
        Expr::ArrayLiteral(_) => Some(match unify(kids.iter()).ok()? {
            Some(t @ T::Array(_)) => t,
            t => T::Array(Box::new(t.unwrap_or(T::Text))),
        }),
        Expr::Grouping(_) => Some(T::Int4),
    }
}

/// The type of `(expr).name`, where `expr` is of type `from`.
fn field_type(name: &str, from: Option<&T>) -> Option<T> {
    match from? {
        T::Composite(ty) => ty.field(name).ok().map(|f| f.data_type.clone()),
        _ => None,
    }
}

/// The names of all fields in `(expr).*`.
pub(crate) fn all_fields(expr: &Expr, env: &TypeEnv<'_>) -> SqlResult<Vec<String>> {
    let row = match static_type(expr, env) {
        Some(T::Composite(ty)) if !ty.is_record() => Some(ty),
        _ => None,
    };
    let row = row.ok_or_else(|| SqlError::Pg {
        code: "42809",
        message: "column notation .* applied to a type which is not a composite type".into(),
    })?;
    Ok(row.fields().iter().map(|f| f.name.clone()).collect())
}

/// Check `(expr).name`, where `expr` is of type `from`.
#[inline(never)]
fn resolve_field(expr: &mut Expr, from: Option<&T>, env: &TypeEnv<'_>) -> SqlResult<()> {
    let Expr::Field { expr: inner, name } = expr else {
        return Ok(());
    };
    match from {
        Some(T::Composite(ty)) => {
            if let Some(table) = env.table_of_row(inner) {
                *expr = Expr::CompoundIdent(vec![table.clone(), name.clone()]);
                return env.check_name(expr);
            }
            match ty.is_record() {
                true => Ok(()),
                false => ty.field(name).map(drop),
            }
        }
        Some(other) => Err(not_composite(name, other)),
        None => Err(SqlError::Pg {
            code: "42809",
            message: format!(
                "column notation .{name} applied to type unknown, which is not a composite type"
            ),
        }),
    }
}

/// The types of what a `CASE` can return, out of those of all operands.
fn case_results<'a>(expr: &Expr, kids: &'a [Option<T>]) -> Vec<&'a Option<T>> {
    let Expr::Case {
        operand,
        when_then,
        else_expr,
    } = expr
    else {
        return Vec::new();
    };
    let start = usize::from(operand.is_some());
    let mut out: Vec<_> = (0..when_then.len())
        .map(|i| &kids[start + 2 * i + 1])
        .collect();
    if else_expr.is_some() {
        out.extend(kids.last());
    }
    out
}

/// The type of `expr`. `None` if it is not known yet: for NULL, string literals and parameters.
pub(crate) fn static_type(expr: &Expr, env: &TypeEnv<'_>) -> Option<T> {
    let mut kids = Vec::new();
    for_each_child(expr, &mut |e| kids.push(static_type(e, env)));
    type_of(expr, &kids, env)
}

// ---- Parameters ----

/// `expr` stands where a value of type `t` belongs. If it is a parameter without a type, it gets
/// this one.
pub(crate) fn expect_type(expr: &Expr, t: Option<T>, env: &TypeEnv<'_>) {
    if let (Expr::Literal(Value::Text(text)), Some(t)) = (expr, &t) {
        note_literal(text, t);
    }
    if let Expr::Param(n) = expr
        && let Some(i) = n.checked_sub(1)
    {
        let mut params = env.params.borrow_mut();
        if params.len() <= i {
            params.resize(i + 1, None);
        }
        if params[i].is_none() {
            params[i] = t;
        }
    }
}

/// The name of the type `jsonpath`. Kvist has these as texts.
pub(crate) fn is_jsonpath_name(name: &str) -> bool {
    ["jsonpath", "pg_catalog.jsonpath"]
        .iter()
        .any(|n| name.eq_ignore_ascii_case(n))
}

/// Is this `...::jsonpath` (before or after `resolve`)?
pub(crate) fn is_jsonpath(expr: &Expr) -> bool {
    matches!(
        expr,
        Expr::Cast { data_type: T::Text, type_name: Some(name), .. } if is_jsonpath_name(name)
    ) || matches!(
        expr,
        Expr::Function { name, .. } if name == "__kvist_jsonpath"
    )
}

/// Is this `...::jsonpath[]` or `ARRAY[...::jsonpath]` (before or after `resolve`)?
pub(crate) fn is_jsonpath_array(expr: &Expr) -> bool {
    matches!(
        expr,
        Expr::Cast { data_type: T::Array(el), type_name: Some(name), .. }
            if **el == T::Text && is_jsonpath_name(name)
    ) || matches!(
        expr,
        Expr::Function { name, .. } if name == "__kvist_jsonpath_array"
    ) || matches!(
        expr,
        Expr::ArrayLiteral(items) if !items.is_empty() && items.iter().any(is_jsonpath)
    )
}

/// Fails for a literal that is not a valid `jsonpath`, also if no row needs it.
fn check_jsonpath(expr: &Expr) -> SqlResult<()> {
    match expr {
        Expr::Literal(Value::Text(path)) => crate::jsonpath::check(path),
        _ => Ok(()),
    }
}

/// Fails for a literal `jsonpath[]` (text array literal or `ARRAY[...]` with literal items)
/// containing any invalid `jsonpath`, also if no row needs it.
fn check_jsonpath_array_expr(expr: &Expr) -> SqlResult<()> {
    match expr {
        Expr::Literal(v @ (Value::Text(_) | Value::Array(_))) => {
            crate::eval::check_jsonpath_array_value(v.clone()).map(drop)
        }
        Expr::ArrayLiteral(items) => {
            for item in items {
                match item {
                    Expr::ArrayLiteral(_) => check_jsonpath_array_expr(item)?,
                    _ => check_jsonpath(item)?,
                }
            }
            Ok(())
        }
        _ => Ok(()),
    }
}

fn wrap_jsonpath(name: &str, arg: Expr) -> Expr {
    Expr::Function {
        name: name.into(),
        function_id: None,
        args: vec![arg],
        distinct: false,
        over: None,
        filter: None,
        order_by: Vec::new(),
    }
}

/// Is this operator, with these operands, one between a `jsonb` and a `jsonpath`? `@@` is also one
/// of text search.
fn takes_jsonpath(op: BinaryOp, left: Option<&T>, right: &Expr) -> bool {
    match op {
        BinaryOp::JsonPathExists => true,
        BinaryOp::TsMatch => left == Some(&T::Jsonb) || left.is_none() && is_jsonpath(right),
        _ => false,
    }
}

/// Same as [`takes_jsonpath`], for `op ANY/ALL (jsonpath[])`.
fn takes_jsonpath_array(op: BinaryOp, left: Option<&T>, right: &Expr) -> bool {
    match op {
        BinaryOp::JsonPathExists => true,
        BinaryOp::TsMatch => left == Some(&T::Jsonb) || left.is_none() && is_jsonpath_array(right),
        _ => false,
    }
}

/// Find the types of the parameters that are direct operands of `expr`.
pub(crate) fn infer_params(expr: &Expr, env: &TypeEnv<'_>) {
    use BinaryOp::*;
    // They exist, even if nothing tells their type.
    for_each_child(expr, &mut |e| expect_type(e, None, env));
    let type_of = |e: &Expr| static_type(e, env);
    let common = |items: &[&Expr]| {
        let types: Vec<_> = items.iter().map(|e| type_of(e)).collect();
        let t = unify(types.iter()).ok().flatten();
        items.iter().for_each(|e| expect_type(e, t.clone(), env));
    };
    match expr {
        Expr::Cast {
            expr,
            data_type,
            type_name,
            ..
        } => {
            let ty = env.cast_type(data_type, type_name.as_ref());
            expect_type(expr, Some(ty), env);
        }
        Expr::Unary {
            op: UnaryOp::Not,
            expr,
        } => expect_type(expr, Some(T::Bool), env),
        Expr::Binary { left, op, right } if takes_jsonpath(*op, type_of(left).as_ref(), right) => {
            expect_type(left, Some(T::Jsonb), env);
            expect_type(right, Some(T::Text), env);
        }
        Expr::Binary { left, op, right } => {
            let (l, r) = (type_of(left), type_of(right));
            let other = |t: Option<T>| match (op, t) {
                (And | Or, _) => Some(T::Bool),
                (Add | Sub, Some(T::Timestamp | T::Timestamptz)) if l.is_some() => {
                    Some(if *op == Add { T::Interval } else { l.clone()? })
                }
                (Add | Sub, Some(T::Date)) => Some(T::Int4),
                (Mul | Div, Some(T::Interval | T::Time)) => Some(T::Float8),
                (Add, Some(T::Time | T::Timetz)) | (Sub, Some(T::Timetz)) => Some(T::Interval),
                (ShiftLeft | ShiftRight | NetWithinEq | NetContainsEq | ArrayOverlap, Some(t))
                    if is_network(&t) =>
                {
                    Some(T::Inet)
                }
                (NetWithinEq | NetContainsEq, _) => Some(T::Inet),
                (ShiftLeft | ShiftRight, Some(_)) => Some(T::Int4),
                (Concat, Some(t @ (T::Array(_) | T::Jsonb | T::Bytea))) => Some(t),
                (Concat | Like | ILike | NotLike | NotILike | StartsWith, _) => Some(T::Text),
                (
                    Similar | WordSimilar | HasSimilarWord | StrictWordSimilar
                    | HasStrictSimilarWord,
                    _,
                ) => Some(T::Text),
                (RegexMatch | RegexIMatch | RegexNotMatch | RegexNotIMatch, _) => Some(T::Text),
                (TsMatch, Some(T::TsVector)) => Some(T::TsQuery),
                (TsMatch, Some(T::TsQuery)) => Some(T::TsVector),
                (JsonGet | JsonGetText | JsonKeyExists, _) => Some(T::Text),
                (JsonPath | JsonPathText | JsonKeyAny | JsonKeyAll, _) => {
                    Some(T::Array(Box::new(T::Text)))
                }
                (_, t) => t,
            };
            expect_type(left, other(r.clone()), env);
            expect_type(right, other(l.clone()), env);
        }
        Expr::Between {
            expr, low, high, ..
        } => common(&[expr, low, high]),
        Expr::InList { expr, list, .. } => {
            common(&std::iter::once(&**expr).chain(list).collect::<Vec<_>>());
        }
        Expr::InSubquery { expr, subquery, .. } => {
            for (e, t) in row_items(expr).iter().zip((env.subquery)(subquery, env)) {
                expect_type(e, t, env);
            }
        }
        Expr::AnyAll {
            expr, op, right, ..
        } if takes_jsonpath_array(*op, type_of(expr).as_ref(), right) => {
            expect_type(expr, Some(T::Jsonb), env);
            expect_type(right, Some(T::Array(Box::new(T::Text))), env);
        }
        Expr::AnyAll { expr, right, .. } => {
            let element = match type_of(right) {
                Some(T::Array(t)) => Some(*t),
                t => t,
            };
            expect_type(expr, element, env);
            let array = |t| T::Array(Box::new(t));
            expect_type(right, Some(array(type_of(expr).unwrap_or(T::Text))), env);
        }
        Expr::Case {
            operand,
            when_then,
            else_expr,
        } => {
            let whens = when_then.iter().map(|(when, _)| when);
            match operand {
                Some(e) => common(&std::iter::once(&**e).chain(whens).collect::<Vec<_>>()),
                None => whens.for_each(|e| expect_type(e, Some(T::Bool), env)),
            }
            let results = when_then.iter().map(|(_, then)| then);
            common(&results.chain(else_expr.as_deref()).collect::<Vec<_>>());
        }
        Expr::ArrayLiteral(items) => common(&items.iter().collect::<Vec<_>>()),
        Expr::Subscript { index, .. } => expect_type(index, Some(T::Int4), env),
        Expr::Function {
            name,
            function_id,
            args,
            ..
        } if !is_builtin(name) => {
            let types: Vec<_> = args.iter().map(type_of).collect();
            let wanted = env
                .functions
                .argument_types(name, *function_id, args, &types);
            for (arg, t) in args.iter().zip(wanted) {
                expect_type(argument_value(arg), t, env);
            }
        }
        Expr::Function { name, args, .. } => {
            let name = name.to_ascii_lowercase();
            match name.as_str() {
                "coalesce"
                | "greatest"
                | "least"
                | "nullif"
                | "generate_series"
                | "__kvist_distinct_from"
                | "__kvist_not_distinct_from" => {
                    common(&args.iter().collect::<Vec<_>>());
                }
                "__kvist_compare_rows" => infer_compare_rows_params(args, env),
                "left" | "right" | "substring" | "substr" | "split_part" | "round" => {
                    let numbers = args.iter().skip(if name == "split_part" { 2 } else { 1 });
                    numbers.for_each(|e| expect_type(e, Some(T::Int4), env));
                }
                "__kvist_similar_to" => {
                    args.iter().for_each(|e| expect_type(e, Some(T::Text), env));
                }
                "repeat" | "lpad" | "rpad" => {
                    for (i, e) in args.iter().enumerate() {
                        expect_type(e, Some(if i == 1 { T::Int4 } else { T::Text }), env);
                    }
                }
                "overlay" => {
                    let is_bytea = args.iter().take(2).any(|e| type_of(e) == Some(T::Bytea));
                    let string = if is_bytea { T::Bytea } else { T::Text };
                    for (i, e) in args.iter().enumerate() {
                        let t = if i < 2 { string.clone() } else { T::Int4 };
                        expect_type(e, Some(t), env);
                    }
                }
                "int2shl" | "int2shr" | "int4shl" | "int4shr" | "int8shl" | "int8shr" => {
                    if let Some(e) = args.first() {
                        expect_type(e, shift_value_type(&name), env);
                    }
                    if let Some(e) = args.get(1) {
                        expect_type(e, Some(T::Int4), env);
                    }
                }
                "gen_random_bytes" => {
                    args.iter().for_each(|e| expect_type(e, Some(T::Int4), env));
                }
                "get_byte" | "set_byte" => {
                    if let Some(e) = args.first() {
                        expect_type(e, Some(T::Bytea), env);
                    }
                    args.iter()
                        .skip(1)
                        .for_each(|e| expect_type(e, Some(T::Int4), env));
                }
                "regexp_match"
                | "regexp_matches"
                | "regexp_split_to_array"
                | "regexp_split_to_table" => {
                    args.iter().for_each(|e| expect_type(e, Some(T::Text), env));
                }
                "log" => {
                    let ty = if args.len() == 2 {
                        T::Numeric
                    } else {
                        T::Float8
                    };
                    args.iter()
                        .for_each(|e| expect_type(e, Some(ty.clone()), env));
                }
                "set_limit" => args
                    .iter()
                    .for_each(|e| expect_type(e, Some(T::Float4), env)),
                "encode" | "convert_from" => {
                    if let Some(e) = args.first() {
                        expect_type(e, Some(T::Bytea), env);
                    }
                    if let Some(e) = args.get(1) {
                        expect_type(e, Some(T::Text), env);
                    }
                }
                "convert_to" | "starts_with" | "normalize" | "hashtext" => {
                    args.iter().for_each(|e| expect_type(e, Some(T::Text), env));
                }
                "hashtextextended" => {
                    if let Some(e) = args.first() {
                        expect_type(e, Some(T::Text), env);
                    }
                    if let Some(e) = args.get(1) {
                        expect_type(e, Some(T::Int8), env);
                    }
                }
                "array_fill" => {
                    let int_arr = Some(T::Array(Box::new(T::Int4)));
                    for e in args.iter().skip(1) {
                        expect_type(e, int_arr.clone(), env);
                    }
                }
                "pg_blocking_pids" => {
                    if let Some(e) = args.first() {
                        expect_type(e, Some(T::Int4), env);
                    }
                }
                "tsvector_to_array" => {
                    if let Some(e) = args.first() {
                        expect_type(e, Some(T::TsVector), env);
                    }
                }
                "json_populate_record"
                | "jsonb_populate_record"
                | "json_populate_recordset"
                | "jsonb_populate_recordset" => {
                    if let Some(e) = args.get(1) {
                        expect_type(e, Some(T::Jsonb), env);
                    }
                }
                "jsonb_path_exists"
                | "jsonb_path_match"
                | "jsonb_path_query"
                | "jsonb_path_query_array"
                | "jsonb_path_query_first" => {
                    for (i, e) in args.iter().enumerate() {
                        let expected = match i {
                            0 | 2 => Some(T::Jsonb),
                            1 => Some(T::Text),
                            3 => Some(T::Bool),
                            _ => None,
                        };
                        expect_type(e, expected, env);
                    }
                }
                name if crate::datetime::named_params(name).is_some() => {
                    if let Some(params) = crate::datetime::named_params(name) {
                        for (i, arg) in args.iter().enumerate() {
                            let param = match crate::parser::named_arg_parts(arg) {
                                Some((pname, _)) => params.iter().find(|p| p.name == pname),
                                None => params.get(i),
                            };
                            if let Some(param) = param {
                                expect_type(argument_value(arg), Some(param.ty.data_type()), env);
                            }
                        }
                    }
                }
                name if crate::scalar::is_function(name) => {
                    let types: Vec<_> = args.iter().map(type_of).collect();
                    for (e, t) in (args.iter())
                        .zip(crate::scalar::argument_types(name, &types).unwrap_or_default())
                    {
                        expect_type(e, Some(t), env);
                    }
                }
                name => {
                    for (i, e) in args.iter().enumerate() {
                        let expected = geo::functions::parameter_type(name, i)
                            .or_else(|| crate::net::parameter_type(name, i));
                        expect_type(e, expected, env);
                    }
                }
            }
        }
        _ => {}
    }
}

// ---- Conversions that the query does not spell out ----

/// The columns that the left side of `IN (SELECT ...)` stands for.
pub(crate) fn row_items(expr: &Expr) -> &[Expr] {
    match expr {
        Expr::Function { name, args, .. } if name == "__kvist_row" => args,
        e => std::slice::from_ref(e),
    }
}

/// The static types of the elements of a `ROW(...)` expression, expanding any `t.*` entries.
/// Returns `None` if `expr` is not a `ROW(...)` or if a `t.*` entry has no known composite type.
pub(crate) fn row_element_types(expr: &Expr, env: &TypeEnv<'_>) -> Option<Vec<Option<T>>> {
    let Expr::Function { name, args, .. } = expr else {
        return None;
    };
    if name != crate::parser::ROW {
        return None;
    }
    let mut types = Vec::with_capacity(args.len());
    for arg in args {
        if crate::parser::is_row_star(arg) {
            match static_type(arg, env)? {
                T::Composite(row_ty) if !row_ty.is_record() => {
                    types.extend(row_ty.fields().iter().map(|f| Some(f.data_type.clone())));
                }
                _ => return None,
            }
        } else {
            types.push(static_type(arg, env));
        }
    }
    Some(types)
}

/// The column types of one side of `__kvist_compare_rows` (a `ROW(...)`, a subquery, or an
/// enum-ranked subquery wrapper).
fn compare_row_side_types(expr: &Expr, env: &TypeEnv<'_>) -> Option<Vec<Option<T>>> {
    match expr {
        Expr::Subquery(q) => Some((env.subquery)(q, env)),
        Expr::Function { name, args, .. } if name == "__kvist_enum_rank" => match &args[..] {
            [Expr::Subquery(q), Expr::Literal(Value::Row(labels)), _] => {
                let mut types = (env.subquery)(q, env);
                for (ty, label) in types.iter_mut().zip(labels.values()) {
                    if !label.is_null() {
                        *ty = Some(match ty {
                            Some(t) if t.composite().is_some() => t.clone(),
                            Some(T::Array(_)) => T::Array(Box::new(T::Int4)),
                            _ => T::Int4,
                        });
                    }
                }
                Some(types)
            }
            _ => None,
        },
        _ => row_element_types(expr, env),
    }
}

/// Propagate expected types from one side of `__kvist_compare_rows` to parameters in the other.
#[inline(never)]
fn infer_compare_rows_params(args: &[Expr], env: &TypeEnv<'_>) {
    let [_, left, right] = args else {
        return;
    };
    let (left_types, right_types) = (
        compare_row_side_types(left, env),
        compare_row_side_types(right, env),
    );
    let infer_row = |expr: &Expr, other: &[Option<T>]| {
        let Expr::Function { name, args, .. } = expr else {
            return;
        };
        if name != crate::parser::ROW {
            return;
        }
        let mut offset = 0;
        for arg in args {
            if crate::parser::is_row_star(arg) {
                let Some(T::Composite(row_ty)) = static_type(arg, env) else {
                    return;
                };
                offset += row_ty.fields().len();
            } else {
                if let Some(t) = other.get(offset) {
                    expect_type(arg, t.clone(), env);
                }
                offset += 1;
            }
        }
    };
    if let Some(rt) = &right_types {
        infer_row(left, rt);
    }
    if let Some(lt) = &left_types {
        infer_row(right, lt);
    }
}

/// Validate element types and coerce untyped string literals in `__kvist_compare_rows`.
#[inline(never)]
fn resolve_compare_rows(args: &mut [Expr], env: &TypeEnv<'_>) -> SqlResult<()> {
    let [Expr::Literal(Value::Text(op_str)), left, right] = args else {
        return Ok(());
    };
    let bin_op = match op_str.as_str() {
        "=" | "IS DISTINCT FROM" | "IS NOT DISTINCT FROM" => BinaryOp::Eq,
        "<>" => BinaryOp::Neq,
        "<" => BinaryOp::Lt,
        "<=" => BinaryOp::Lte,
        ">" => BinaryOp::Gt,
        ">=" => BinaryOp::Gte,
        _ => return Ok(()),
    };
    let (Some(left_types), Some(right_types)) = (
        compare_row_side_types(left, env),
        compare_row_side_types(right, env),
    ) else {
        return Ok(());
    };
    if left_types.len() != right_types.len() {
        return Ok(());
    }
    for (lt, rt) in left_types.iter().zip(&right_types) {
        check_comparable(lt, bin_op, rt)?;
    }
    let coerce_row = |expr: &mut Expr, other_types: &[Option<T>]| -> SqlResult<()> {
        let Expr::Function { name, args, .. } = expr else {
            return Ok(());
        };
        if name != crate::parser::ROW {
            return Ok(());
        }
        let mut offset = 0;
        for arg in args.iter_mut() {
            if crate::parser::is_row_star(arg) {
                let Some(T::Composite(row_ty)) = static_type(arg, env) else {
                    return Ok(());
                };
                offset += row_ty.fields().len();
            } else {
                if let Some(to) = other_types.get(offset) {
                    literal_to(arg, to)?;
                }
                offset += 1;
            }
        }
        Ok(())
    };
    coerce_row(left, &right_types)?;
    coerce_row(right, &left_types)?;
    Ok(())
}

/// Check that there is an operator `op` for `l` and `r`, as far as they are known.
fn check_comparable(l: &Option<T>, op: BinaryOp, r: &Option<T>) -> SqlResult<()> {
    match (l, r) {
        (Some(l), Some(r)) if !comparable(l, r) => Err(undefined_operator(l, op, r)),
        _ => Ok(()),
    }
}

/// Is there an operator `op` with `l` on its left?
fn takes_left(op: BinaryOp, l: &T) -> bool {
    use BinaryOp::*;
    match op {
        Like | ILike | NotLike | NotILike | RegexMatch | RegexIMatch | RegexNotMatch
        | RegexNotIMatch => {
            matches!(l, T::Text | T::Bytea)
        }
        StartsWith => *l == T::Text,
        ShiftLeft | ShiftRight | ArrayOverlap if is_network(l) => true,
        NetWithinEq | NetContainsEq => is_network(l),
        BitAnd | BitOr | BitXor => is_int(l),
        JsonGet | JsonGetText | JsonPath | JsonPathText | JsonKeyExists | JsonKeyAny
        | JsonKeyAll | JsonPathExists => *l == T::Jsonb,
        ArrayOverlap if *l == T::TsQuery => true,
        JsonContains | ContainedBy | ArrayOverlap => matches!(l, T::Jsonb | T::Array(_)),
        TsMatch => matches!(l, T::TsVector | T::TsQuery | T::Text | T::Jsonb),
        ShiftLeft | ShiftRight => is_int(l),
        Similar | WordSimilar | HasSimilarWord | StrictWordSimilar | HasStrictSimilarWord => {
            *l == T::Text
        }
        _ => true,
    }
}

/// Is there an operator `op` for these types? `AND` and `OR` have their own message.
fn is_operator(op: BinaryOp, l: &T, r: &T) -> bool {
    use BinaryOp::*;
    match op {
        // PostGIS has a `<->`, but there is none here.
        VecL2 | VecCosine | VecIp if l.spatial().or(r.spatial()).is_some() => false,
        // `text` has its own `<->`, but only with another text.
        VecL2 => match (l, r) {
            (T::Text, t) | (t, T::Text) => {
                matches!(t, T::Text | T::Vector(_) | T::Array(_) | T::TsQuery)
            }
            _ => true,
        },
        And | Or | VecCosine | VecIp => true,
        BitAnd | BitOr | BitXor => is_int(l) && is_int(r),
        ShiftLeft | ShiftRight | ArrayOverlap | NetWithinEq | NetContainsEq
            if is_network(l) && is_network(r) =>
        {
            true
        }
        NetWithinEq | NetContainsEq => false,
        ShiftLeft | ShiftRight => shift_type(Some(l), Some(r)).is_some(),
        Similar | WordSimilar | HasSimilarWord | StrictWordSimilar | HasStrictSimilarWord => {
            (l, r) == (&T::Text, &T::Text)
        }
        Mod if (l, r) == (&T::Text, &T::Text) => true,
        Add | Sub | Mul | Div | Mod => {
            matches!((l, r), (T::Vector(_), _) | (_, T::Vector(_)))
                || arithmetic(op, Some(l), Some(r)).is_some()
        }
        Eq | Neq | Lt | Lte | Gt | Gte => comparable(l, r),
        Concat => match (l, r) {
            (T::Array(_), T::Array(_)) => comparable(l, r),
            (T::Array(item), t) | (t, T::Array(item)) => comparable(item, t),
            (T::Jsonb, T::Jsonb) | (T::TsVector, T::TsVector) | (T::TsQuery, T::TsQuery) => true,
            _ => [l, r].iter().any(|t| matches!(t, T::Text | T::Bytea)),
        },
        Like | ILike | NotLike | NotILike | RegexMatch | RegexIMatch | RegexNotMatch
        | RegexNotIMatch => {
            matches!((l, r), (T::Text, T::Text) | (T::Bytea, T::Bytea))
        }
        StartsWith => matches!((l, r), (T::Text, T::Text)),
        JsonContains | ContainedBy | ArrayOverlap => match (l, r) {
            (T::Jsonb, T::Jsonb) => op != ArrayOverlap,
            (T::TsQuery, T::TsQuery) => op == ArrayOverlap,
            (T::Array(_), T::Array(_)) => comparable(l, r),
            _ => false,
        },
        TsMatch => matches!(
            (l, r),
            (T::TsVector | T::Text, T::TsQuery | T::Text)
                | (T::TsQuery, T::TsVector | T::Text)
                | (T::Jsonb, T::Text)
        ),
        JsonPathExists => (l, r) == (&T::Jsonb, &T::Text),
        _ => takes_left(op, l),
    }
}

fn is_text_literal(expr: &Expr) -> bool {
    matches!(expr, Expr::Literal(Value::Text(_)))
}

/// Is `<->` between these strings the one for texts, and not for vectors?
fn are_compared_texts(left: &Expr, right: &Expr) -> bool {
    match (left, right) {
        (Expr::Literal(Value::Text(l)), Expr::Literal(Value::Text(r))) => {
            crate::trgm::text_distance(l, r).is_some()
        }
        _ => false,
    }
}

fn is_comparison(op: BinaryOp) -> bool {
    use BinaryOp::*;
    matches!(op, Eq | Neq | Lt | Lte | Gt | Gte)
}

/// Can `op` stand in front of `ANY` or `ALL`? `%` can be the one for texts.
fn gives_bool(op: BinaryOp) -> bool {
    use BinaryOp::*;
    !matches!(
        op,
        Add | Sub | Mul | Div | BitAnd | BitOr | BitXor | ShiftLeft | ShiftRight
    )
}

fn is_arithmetic(op: BinaryOp) -> bool {
    use BinaryOp::*;
    matches!(op, Add | Sub | Mul | Div | Mod)
}

/// Is this a boolean for sure, judging by its form?
fn is_condition(expr: &Expr) -> bool {
    use BinaryOp::*;
    match expr {
        Expr::Binary { op, .. } => {
            is_comparison(*op) || matches!(op, And | Or | Like | ILike | RegexMatch)
        }
        Expr::Unary { op, .. } => *op == UnaryOp::Not,
        Expr::Literal(v) => matches!(v, Value::Bool(_)),
        Expr::IsNull { .. }
        | Expr::Between { .. }
        | Expr::InList { .. }
        | Expr::InSubquery { .. }
        | Expr::AnyAll { .. }
        | Expr::Exists { .. } => true,
        _ => false,
    }
}

/// A string literal next to something of type `to` stands for a value of that type.
fn literal_to(expr: &mut Expr, to: &Option<T>) -> SqlResult<()> {
    if let (Expr::Literal(v @ Value::Text(_)), Some(to)) = (&*expr, to)
        && *to != T::Text
    {
        if let Value::Text(text) = v {
            note_literal(text, to);
        }
        *expr = Expr::Literal(v.cast_to(&to.without_spatial_modifiers())?);
    }
    Ok(())
}

/// Check that `expr`, of type `from`, can be a condition.
fn condition(expr: &mut Expr, from: &Option<T>, what: &str) -> SqlResult<()> {
    match from {
        Some(T::Bool) => Ok(()),
        Some(t) => Err(SqlError::Pg {
            code: "42804",
            message: format!(
                "argument of {what} must be type boolean, not type {}",
                t.pg_display_name()
            ),
        }),
        None => literal_to(expr, &Some(T::Bool)),
    }
}

/// Could `resolve_condition` change or reject this?
pub(crate) fn needs_check(expr: &Expr) -> bool {
    !is_condition(expr) || needs_resolve(expr)
}

/// `resolve` for a `WHERE`, `HAVING` or `ON`.
pub(crate) fn resolve_condition(expr: &mut Expr, env: &TypeEnv<'_>, what: &str) -> SqlResult<()> {
    let from = resolve(expr, env)?;
    condition(expr, &from, what)
}

/// `resolve` for a value that goes into a column of type `to`.
pub(crate) fn resolve_assigned(
    expr: &mut Expr,
    env: &TypeEnv<'_>,
    to: &T,
    column: &str,
) -> SqlResult<()> {
    match resolve(expr, env)? {
        Some(from) => check_assignable(&from, to, column),
        None => literal_to(expr, &Some(to.clone())),
    }
}

pub(crate) fn check_assignable(from: &T, to: &T, column: &str) -> SqlResult<()> {
    if is_assignable(from, to) {
        return Ok(());
    }
    let (from, to) = (from.pg_display_name(), to.pg_display_name());
    Err(SqlError::Pg {
        code: "42804",
        message: format!("column \"{column}\" is of type {to} but expression is of type {from}"),
    })
}

fn wrap(expr: &mut Expr, data_type: &T) {
    let inner = std::mem::replace(expr, Expr::Default);
    *expr = Expr::Cast {
        expr: Box::new(inner),
        data_type: data_type.clone(),
        numeric_precision: None,
        numeric_scale: None,
        type_name: None,
        implicit: true,
        is_domain: false,
    };
}

fn shift_value_type(name: &str) -> Option<T> {
    match name {
        "int2shl" | "int2shr" => Some(T::Int2),
        "int4shl" | "int4shr" => Some(T::Int4),
        "int8shl" | "int8shr" => Some(T::Int8),
        _ => None,
    }
}

/// Check the arguments of `int2shl`, `int4shr` and the like: PostgreSQL only widens integers here.
#[inline(never)]
fn resolve_shift(name: &str, value_ty: &T, args: &mut [Expr], kids: &[Option<T>]) -> SqlResult<()> {
    let fits_first = |t: &Option<T>| {
        matches!(
            (value_ty, t),
            (_, None)
                | (T::Int2, Some(T::Int2))
                | (T::Int4, Some(T::Int2 | T::Int4))
                | (T::Int8, Some(T::Int2 | T::Int4 | T::Int8))
        )
    };
    let fits_by = |t: &Option<T>| matches!(t, None | Some(T::Int2 | T::Int4));
    let is_known = match &kids[..args.len()] {
        [value, by] => fits_first(value) && fits_by(by),
        _ => false,
    };
    if !is_known {
        let show = |t: &Option<T>| t.as_ref().map_or("unknown".into(), T::pg_display_name);
        let types: Vec<String> = kids[..args.len()].iter().map(show).collect();
        return Err(SqlError::Pg {
            code: "42883",
            message: format!("function {name}({}) does not exist", types.join(", ")),
        });
    }
    literal_to(&mut args[0], &Some(value_ty.clone()))?;
    literal_to(&mut args[1], &Some(T::Int4))
}

/// Check the arguments of `get_byte(bytea, int4)` and `set_byte(bytea, int4, int4)`.
#[inline(never)]
fn resolve_byte_fn(name: &str, args: &mut [Expr], kids: &[Option<T>]) -> SqlResult<()> {
    let expected_len = if name == "get_byte" { 2 } else { 3 };
    let is_known = args.len() == expected_len
        && matches!(kids.first(), Some(None | Some(T::Bytea)))
        && kids[1..args.len()]
            .iter()
            .all(|t| matches!(t, None | Some(T::Int2 | T::Int4)));
    if !is_known {
        let show = |t: &Option<T>| t.as_ref().map_or("unknown".into(), T::pg_display_name);
        let types: Vec<String> = kids[..args.len()].iter().map(show).collect();
        return Err(SqlError::Pg {
            code: "42883",
            message: format!("function {name}({}) does not exist", types.join(", ")),
        });
    }
    literal_to(&mut args[0], &Some(T::Bytea))?;
    for arg in &mut args[1..] {
        literal_to(arg, &Some(T::Int4))?;
    }
    Ok(())
}

/// Check the arguments of `log(x)` and `log(base, x)`.
#[inline(never)]
fn resolve_log(args: &mut [Expr], kids: &[Option<T>]) -> SqlResult<()> {
    let fits = |t: &Option<T>| match args.len() {
        1 => t.as_ref().is_none_or(is_number),
        // PostgreSQL only defines 2-arg `log(numeric, numeric)`; float4/float8 do not implicitly
        // cast to numeric.
        2 => matches!(t, None | Some(T::Int2 | T::Int4 | T::Int8 | T::Numeric)),
        _ => false,
    };
    let is_known = matches!(args.len(), 1 | 2) && kids[..args.len()].iter().all(fits);
    if !is_known {
        let show = |t: &Option<T>| t.as_ref().map_or("unknown".into(), T::pg_display_name);
        let types: Vec<String> = kids[..args.len()].iter().map(show).collect();
        return Err(SqlError::Pg {
            code: "42883",
            message: format!("function log({}) does not exist", types.join(", ")),
        });
    }
    let lit_ty = if args.len() == 2 {
        T::Numeric
    } else {
        T::Float8
    };
    for arg in args.iter_mut() {
        literal_to(arg, &Some(lit_ty.clone()))?;
    }
    Ok(())
}

/// Check arguments and coerce untyped literals for core built-in functions.
fn is_core_builtin_resolved(name: &str) -> bool {
    matches!(
        name,
        "normalize"
            | "starts_with"
            | "convert_from"
            | "convert_to"
            | "hashtext"
            | "hashtextextended"
            | "array_fill"
            | "unnest"
            | "tsvector_to_array"
            | "jsonb_path_exists"
            | "jsonb_path_match"
            | "jsonb_path_query"
            | "jsonb_path_query_array"
            | "jsonb_path_query_first"
            | "repeat"
            | "lpad"
            | "rpad"
    )
}

#[inline(never)]
fn resolve_core_builtin(name: &str, args: &mut [Expr], kids: &[Option<T>]) -> SqlResult<()> {
    let k = &kids[..args.len()];
    let bad = || {
        let show = |t: &Option<T>| t.as_ref().map_or("unknown".into(), T::pg_display_name);
        let types: Vec<String> = k.iter().map(show).collect();
        SqlError::Pg {
            code: "42883",
            message: format!("function {name}({}) does not exist", types.join(", ")),
        }
        .with_hint(
            "No function matches the given name and argument types. You might need to add explicit \
             type casts.",
        )
    };
    let is_text = |t: &Option<T>| matches!(t, None | Some(T::Text));
    let is_bytea = |t: &Option<T>| matches!(t, None | Some(T::Bytea));
    let is_jsonb = |t: &Option<T>| matches!(t, None | Some(T::Jsonb));
    let is_bool = |t: &Option<T>| matches!(t, None | Some(T::Bool));
    let is_int_arr =
        |t: &Option<T>| t.is_none() || matches!(t, Some(T::Array(inner)) if **inner == T::Int4);

    match name {
        "normalize" => {
            if !matches!(k.len(), 1 | 2) || !k.iter().all(is_text) {
                return Err(bad());
            }
        }
        "starts_with" | "convert_to" => {
            if k.len() != 2 || !k.iter().all(is_text) {
                return Err(bad());
            }
        }
        "convert_from" => {
            if k.len() != 2 || !is_bytea(&k[0]) || !is_text(&k[1]) {
                return Err(bad());
            }
            literal_to(&mut args[0], &Some(T::Bytea))?;
        }
        "hashtext" => {
            if k.len() != 1 || !is_text(&k[0]) {
                return Err(bad());
            }
        }
        "hashtextextended" => {
            if k.len() != 2
                || !is_text(&k[0])
                || !matches!(k[1], None | Some(T::Int2 | T::Int4 | T::Int8))
            {
                return Err(bad());
            }
            literal_to(&mut args[1], &Some(T::Int8))?;
        }
        "array_fill" => {
            if !matches!(k.len(), 2 | 3) || !k[1..].iter().all(is_int_arr) {
                return Err(bad());
            }
            if let Some(t @ T::Array(_)) = &k[0] {
                return Err(SqlError::Pg {
                    code: "42704",
                    message: format!(
                        "could not find array type for data type {}",
                        t.pg_display_name()
                    ),
                });
            }
            let int_arr = Some(T::Array(Box::new(T::Int4)));
            for arg in &mut args[1..] {
                literal_to(arg, &int_arr)?;
            }
        }
        "repeat" | "lpad" | "rpad" => {
            let has_fill = name != "repeat" && k.len() == 3;
            if k.len() != 2 && !has_fill
                || !is_text(&k[0])
                || !matches!(k[1], None | Some(T::Int2 | T::Int4))
                || !k[2..].iter().all(is_text)
            {
                return Err(bad());
            }
            literal_to(&mut args[1], &Some(T::Int4))?;
        }
        "unnest" => {
            if k.len() != 1 {
                return Err(bad());
            }
            match &k[0] {
                Some(t) if matches!(plain(t), T::Array(_) | T::TsVector) => {}
                Some(_) => return Err(bad()),
                None if defaults_unknown_to_text(&args[0]) => {
                    return Err(SqlError::Pg {
                        code: "42883",
                        message: "function unnest(text) does not exist".into(),
                    }
                    .with_hint(
                        "No function matches the given name and argument types. You might need to \
                         add explicit type casts.",
                    ));
                }
                None if matches!(
                    args[0],
                    Expr::Literal(Value::Text(_) | Value::Null) | Expr::Param(_)
                ) =>
                {
                    return Err(crate::executor::unnest_ambiguous_unknown());
                }
                None => {}
            }
        }
        "tsvector_to_array" => {
            if k.len() != 1 || !matches!(k[0], None | Some(T::TsVector)) {
                return Err(bad());
            }
            literal_to(&mut args[0], &Some(T::TsVector))?;
        }
        "jsonb_path_exists"
        | "jsonb_path_match"
        | "jsonb_path_query"
        | "jsonb_path_query_array"
        | "jsonb_path_query_first" => {
            if !(2..=4).contains(&k.len())
                || !is_jsonb(&k[0])
                || !is_text(&k[1])
                || !k.get(2).is_none_or(is_jsonb)
                || !k.get(3).is_none_or(is_bool)
            {
                return Err(bad());
            }
            literal_to(&mut args[0], &Some(T::Jsonb))?;
            check_jsonpath(&args[1])?;
            if let Some(vars) = args.get_mut(2) {
                literal_to(vars, &Some(T::Jsonb))?;
            }
            if let Some(silent) = args.get_mut(3) {
                literal_to(silent, &Some(T::Bool))?;
            }
        }
        _ => {}
    }
    Ok(())
}

/// Check and convert positional / named arguments for `make_interval`, `make_date`, `make_time`,
/// `make_timestamp`, and `make_timestamptz`.
#[inline(never)]
fn resolve_named_make(name: &str, args: &mut [Expr], kids: &[Option<T>]) -> SqlResult<()> {
    let slots = crate::datetime::bind_named_args(name, args, Some(&kids[..args.len()]))?;
    let Some(params) = crate::datetime::named_params(name) else {
        return Ok(());
    };
    for (slot_idx, param) in params.iter().enumerate() {
        if let Some(arg_idx) = slots[slot_idx] {
            let expected = param.ty.data_type();
            let target = crate::parser::argument_value_mut(&mut args[arg_idx]);
            literal_to(target, &Some(expected.clone()))?;
            if kids[arg_idx].is_some() {
                convert(target, &kids[arg_idx], &expected);
            }
        }
    }
    Ok(())
}

/// Whether `expr` is a unifying expression (`CASE`, `COALESCE`, `GREATEST`, `LEAST`, `NULLIF`)
/// whose all-unknown branches default to `text` in PostgreSQL rather than staying `unknown`.
pub(crate) fn defaults_unknown_to_text(expr: &Expr) -> bool {
    match expr {
        Expr::Case { .. } => true,
        Expr::Function { name, .. } => matches!(
            name.to_ascii_lowercase().as_str(),
            "coalesce" | "greatest" | "least" | "nullif"
        ),
        _ => false,
    }
}

/// Check and convert the arguments of a function in [`crate::scalar`].
#[inline(never)]
fn resolve_scalar(name: &mut String, args: &mut [Expr], kids: &[Option<T>]) -> SqlResult<()> {
    let lname = name.to_ascii_lowercase();
    let effective: Vec<Option<T>> = args
        .iter()
        .zip(kids)
        .map(|(arg, kid)| match kid {
            None if defaults_unknown_to_text(arg) => Some(T::Text),
            _ => kid.clone(),
        })
        .collect();
    let types = crate::scalar::argument_types(&lname, &effective)?;
    for ((arg, from), to) in args.iter_mut().zip(&effective).zip(&types) {
        literal_to(arg, &Some(to.clone()))?;
        if from.is_some() {
            convert(arg, from, to);
        }
    }
    // Values do not say which of these types they have.
    if let Some(typed) = crate::scalar::name_for(&lname, types.first()) {
        *name = typed.into();
    }
    Ok(())
}

/// Check the arguments of `overlay`. Both strings are texts, or both are `bytea`.
fn resolve_overlay(args: &mut [Expr], kids: &[Option<T>]) -> SqlResult<()> {
    let is_known = match &kids[..args.len()] {
        [text, new, numbers @ ..] => {
            let is_string = |t: &Option<T>| matches!(t, None | Some(T::Text | T::Bytea));
            matches!(numbers.len(), 1 | 2)
                && is_string(text)
                && is_string(new)
                && (text.is_none() || new.is_none() || text == new)
                && (numbers.iter()).all(|t| matches!(t, None | Some(T::Int2 | T::Int4)))
        }
        _ => false,
    };
    if !is_known {
        let name = |t: &Option<T>| t.as_ref().map_or("unknown".into(), T::pg_display_name);
        let types: Vec<String> = kids[..args.len()].iter().map(name).collect();
        return Err(SqlError::Pg {
            code: "42883",
            message: format!("function overlay({}) does not exist", types.join(", ")),
        });
    }
    literal_to(&mut args[0], &kids[1])?;
    literal_to(&mut args[1], &kids[0])
}

/// The type of `<<` or `>>` for an expression that was not resolved: `None` if it is not known.
pub(crate) fn unresolved_shift(
    op: BinaryOp,
    left: &Expr,
    env: &RowEnv<'_>,
) -> Option<&'static str> {
    let env = TypeEnv {
        names: env.col_names,
        types: env.types,
        outer: env.outer,
        parent: None,
        params: &RefCell::default(),
        subquery: &|_, _| Vec::new(),
        functions: &NoFunctions,
        shown: None,
    };
    static_type(left, &env).map(|t| shift_function(op, &t))
}

/// Call `f` with the columns of a table, where no functions but built-in ones are known.
pub(crate) fn in_table<R>(schema: &TableSchema, f: impl FnOnce(&TypeEnv<'_>) -> R) -> R {
    in_rows(schema, &[&schema.name], f)
}

/// The same for rows of the table that have these names.
pub(crate) fn in_rows<R>(
    schema: &TableSchema,
    rows: &[&str],
    f: impl FnOnce(&TypeEnv<'_>) -> R,
) -> R {
    let (names, types): (Vec<_>, Vec<_>) = (rows.iter())
        .flat_map(|row| {
            (schema.columns.iter())
                .map(|c| ((Some(row.to_string()), c.name.clone()), c.data_type.clone()))
        })
        .unzip();
    f(&TypeEnv {
        names: &names,
        types: &types,
        outer: &[],
        parent: None,
        params: &RefCell::default(),
        subquery: &|_, _| Vec::new(),
        functions: &NoFunctions,
        shown: None,
    })
}

/// The type of `NULLIF(a, b)`: that of `a`, after what `=` does to it.
fn nullif_type(a: &Option<T>, b: &Option<T>) -> Option<T> {
    match (a, b) {
        (Some(a), Some(T::Numeric)) if is_int(a) => Some(T::Numeric),
        (Some(a), Some(T::Float4 | T::Float8)) if is_int(a) || *a == T::Numeric => Some(T::Float8),
        (Some(a), _) => Some(a.clone()),
        (None, b) => b.clone(),
    }
}

/// Convert `expr`, of type `from`, to the type it shares with others.
fn convert(expr: &mut Expr, from: &Option<T>, to: &T) {
    let differs = match from {
        Some(from) => from != to,
        None => is_text_literal(expr) && *to != T::Text,
    };
    // The integer types only differ in what fits.
    let same_value = matches!((from, to), (Some(f), t) if is_int(f) && is_int(t));
    if differs && !same_value {
        if let Expr::Literal(Value::Text(text)) = expr {
            note_literal(text, to);
        }
        wrap(expr, to);
    }
}

/// Could `resolve` change this?
pub(crate) fn needs_resolve(expr: &Expr) -> bool {
    use BinaryOp::*;
    let mut found = match expr {
        Expr::Binary {
            left,
            op: And | Or,
            right,
        } => !is_condition(left) || !is_condition(right),
        Expr::Binary { .. } => true,
        Expr::Unary {
            op: UnaryOp::Not,
            expr,
        } => !is_condition(expr),
        Expr::InList { .. }
        | Expr::Between { .. }
        | Expr::AnyAll { .. }
        | Expr::Subscript { .. }
        | Expr::InSubquery { .. } => true,
        Expr::Unary {
            op: UnaryOp::Neg,
            expr,
        } => !matches!(**expr, Expr::Literal(_)),
        Expr::Case { .. } | Expr::ArrayLiteral(_) | Expr::Field { .. } => true,
        Expr::Cast {
            expr, type_name, ..
        } => type_name.is_some() || !is_text_literal(expr),
        Expr::Function {
            name,
            args,
            over,
            filter,
            order_by,
            ..
        } => {
            over.is_some()
                || filter.is_some()
                || !order_by.is_empty()
                || (args.len() > 1 && !matches!(args[0], Expr::Wildcard))
                || name.eq_ignore_ascii_case("abs")
                || name.eq_ignore_ascii_case("pg_typeof")
                || name.eq_ignore_ascii_case("get_byte")
                || name.eq_ignore_ascii_case("set_byte")
                || name.eq_ignore_ascii_case("log")
                || is_core_builtin_resolved(&name.to_ascii_lowercase())
                || crate::datetime::named_params(&name.to_ascii_lowercase()).is_some()
                || crate::scalar::is_function(&name.to_ascii_lowercase())
                || shift_value_type(&name.to_ascii_lowercase()).is_some()
                || args
                    .iter()
                    .any(|a| crate::parser::named_arg_parts(a).is_some())
        }
        _ => false,
    };
    for_each_child(expr, &mut |e| found = found || needs_resolve(e));
    found
}

/// Spell out the conversions that depend on static types. Returns the type of `expr`.
pub(crate) fn resolve(expr: &mut Expr, env: &TypeEnv<'_>) -> SqlResult<Option<T>> {
    if let Expr::Function { name, args, .. } = expr
        && matches!(
            name.to_ascii_lowercase().as_str(),
            "json_populate_record"
                | "jsonb_populate_record"
                | "json_populate_recordset"
                | "jsonb_populate_recordset"
        )
        && let Some(Expr::Cast {
            data_type: to,
            type_name: Some(tn),
            ..
        }) = args.first_mut().map(crate::parser::argument_value_mut)
        && !matches!(to, T::Array(_))
        && to.composite().is_none()
        && let Some(row_ty) = env.functions.row_type_of_name(tn)
    {
        *to = T::Composite(row_ty);
    }
    let mut kids = Ok(Vec::new());
    for_each_child_mut(expr, &mut |e| {
        if let Ok(types) = &mut kids {
            match resolve(e, env) {
                Ok(t) => types.push(t),
                Err(e) => kids = Err(e),
            }
        }
    });
    // Not inline: long chains of operators need small stack frames.
    resolve_node(expr, &kids?, env)
}

/// `resolve` for `expr` alone, whose operands have the types `kids`.
fn resolve_node(expr: &mut Expr, kids: &[Option<T>], env: &TypeEnv<'_>) -> SqlResult<Option<T>> {
    let is_literal = |e: &Expr| matches!(e, Expr::Literal(_));
    match (&*expr, kids) {
        (
            Expr::Binary {
                op: BinaryOp::TsMatch,
                right,
                ..
            },
            [Some(l), _],
        ) if is_jsonpath(right) && *l != T::Jsonb => {
            return Err(SqlError::undefined_operator(format!(
                "{} @@ jsonpath",
                l.pg_display_name()
            )));
        }
        (
            Expr::Binary {
                left,
                op: BinaryOp::TsMatch,
                ..
            },
            [_, r],
        ) if is_jsonpath(left) => {
            let r = r
                .as_ref()
                .map_or_else(|| "unknown".into(), T::pg_display_name);
            return Err(SqlError::undefined_operator(format!("jsonpath @@ {r}")));
        }
        (
            Expr::Binary {
                op: BinaryOp::JsonPathExists,
                ..
            },
            [None, Some(r)],
        ) if *r != T::Text => {
            return Err(undefined_operator(&T::Jsonb, BinaryOp::JsonPathExists, r));
        }
        (Expr::Binary { op, .. }, [Some(l), Some(r)]) if !is_operator(*op, l, r) => {
            return Err(undefined_operator(l, *op, r));
        }
        // A literal takes the type that the operator wants.
        (Expr::Binary { op, .. }, [Some(l), None]) if !takes_left(*op, l) => {
            return Err(undefined_operator(l, *op, &T::Text));
        }
        (Expr::Binary { op, .. }, [None, Some(r)])
            if op.is_shift() && !is_network(r) && shift_type(None, Some(r)).is_none() =>
        {
            return Err(undefined_operator(&T::Text, *op, r));
        }
        (
            Expr::AnyAll {
                op: BinaryOp::TsMatch,
                right,
                ..
            },
            [Some(l), _],
        ) if is_jsonpath_array(right) && *l != T::Jsonb => {
            return Err(SqlError::undefined_operator(format!(
                "{} @@ jsonpath",
                l.pg_display_name()
            )));
        }
        (
            Expr::AnyAll {
                expr: left,
                op: BinaryOp::TsMatch,
                ..
            },
            _,
        ) if is_jsonpath(left) => {
            return Err(SqlError::undefined_operator("jsonpath @@ unknown".into()));
        }
        (
            Expr::AnyAll {
                op: BinaryOp::JsonPathExists,
                ..
            },
            [Some(l), _],
        ) if *l != T::Jsonb => {
            return Err(SqlError::undefined_operator(format!(
                "{} @? jsonpath",
                l.pg_display_name()
            )));
        }
        (Expr::AnyAll { op, .. }, [left, ..])
            if !gives_bool(*op) && !(op.is_shift() && left.as_ref().is_some_and(is_network)) =>
        {
            return Err(SqlError::Pg {
                code: "42809",
                message: "op ANY/ALL (array) requires operator to yield boolean".into(),
            });
        }
        (
            Expr::Unary {
                op: UnaryOp::Neg | UnaryOp::Plus,
                ..
            },
            [Some(t)],
        ) if !(is_number(t) || matches!(t, T::Interval | T::Time)) => {
            return Err(SqlError::undefined_prefix_operator(format!(
                "- {}",
                t.pg_display_name()
            )));
        }
        (Expr::Subscript { .. }, [Some(t), ..])
            if !matches!(t, T::Array(_) | T::Jsonb | T::Vector(_)) =>
        {
            let t = t.pg_display_name();
            return Err(SqlError::Pg {
                code: "42804",
                message: format!(
                    "cannot subscript type {t} because it does not support subscripting"
                ),
            });
        }
        _ => {}
    }
    // It is a column rather than a table that an outer join may leave without a row.
    if let Some(Expr::Identifier(name)) = marked(expr)
        && !env.is_table(name)
    {
        *expr = Expr::Identifier(name.clone());
        return Ok(kids.last().cloned().flatten());
    }
    match expr {
        Expr::Case { .. } => {
            if let Expr::Case {
                operand, when_then, ..
            } = &mut *expr
            {
                let start = usize::from(operand.is_some());
                for (i, (when, _)) in when_then.iter_mut().enumerate() {
                    match operand {
                        Some(_) => {
                            check_comparable(&kids[0], BinaryOp::Eq, &kids[start + 2 * i])?;
                            literal_to(when, &kids[0])?;
                        }
                        None => condition(when, &kids[start + 2 * i], "CASE/WHEN")?,
                    }
                }
            }
            let common = unify_or_fail("CASE", case_results(expr, kids).into_iter())?;
            if let (
                Some(common),
                Expr::Case {
                    operand,
                    when_then,
                    else_expr,
                },
            ) = (common, &mut *expr)
            {
                let start = usize::from(operand.is_some());
                for (i, (_, then)) in when_then.iter_mut().enumerate() {
                    convert(then, &kids[start + 2 * i + 1], &common);
                }
                if let (Some(e), Some(from)) = (else_expr, kids.last()) {
                    convert(e, from, &common);
                }
            }
        }
        Expr::Function {
            name, args, filter, ..
        } => {
            let lname = name.to_ascii_lowercase();
            if is_builtin(&lname)
                && crate::datetime::named_params(&lname).is_none()
                && args
                    .iter()
                    .any(|a| crate::parser::named_arg_parts(a).is_some())
            {
                return Err(SqlError::feature_not_supported(
                    "names of arguments for built-in functions",
                ));
            }
            if lname == "pg_typeof" && args.len() == 1 {
                if is_jsonpath(&args[0]) || is_jsonpath_array(&args[0]) {
                    return Ok(Some(T::Text));
                }
                if let [Some(t)] = kids
                    && !crate::executor::contains_srf(&args[0])
                {
                    *expr = Expr::Literal(Value::Text(t.pg_display_name()));
                    return Ok(Some(T::Text));
                }
            }
            if lname == "encode" && kids.first() == Some(&Some(T::Text)) {
                return Err(SqlError::Pg {
                    code: "42883",
                    message: "function encode(text, text) does not exist".into(),
                });
            }
            if lname == "overlay" {
                resolve_overlay(args, kids)?;
            }
            if matches!(lname.as_str(), "get_byte" | "set_byte") {
                resolve_byte_fn(&lname, args, kids)?;
            }
            if lname == "log" {
                resolve_log(args, kids)?;
            }
            if is_core_builtin_resolved(&lname) {
                resolve_core_builtin(&lname, args, kids)?;
            }
            if crate::datetime::named_params(&lname).is_some() {
                resolve_named_make(&lname, args, kids)?;
            }
            if crate::scalar::is_function(&lname) {
                resolve_scalar(name, args, kids)?;
            }
            if let Some(value_ty) = shift_value_type(&lname) {
                resolve_shift(&lname, &value_ty, args, kids)?;
            }
            if matches!(lname.as_str(), "coalesce" | "greatest" | "least") {
                let what = lname.to_ascii_uppercase();
                if let Some(common) = unify_or_fail(&what, kids[..args.len()].iter())? {
                    for (arg, from) in args.iter_mut().zip(kids) {
                        convert(arg, from, &common);
                    }
                }
            }
            if lname == "array_cat"
                && let [a, b] = &mut args[..]
            {
                let array = |t: &Option<T>| t.clone().filter(|t| matches!(t, T::Array(_)));
                literal_to(b, &array(&kids[0]))?;
                literal_to(a, &array(&kids[1]))?;
            }
            if lname == crate::parser::COMPARE_ROWS {
                resolve_compare_rows(args, env)?;
            }
            if matches!(
                lname.as_str(),
                "nullif" | "__kvist_distinct_from" | "__kvist_not_distinct_from"
            ) && let [a, b] = &mut args[..]
            {
                check_comparable(&kids[0], BinaryOp::Eq, &kids[1])?;
                literal_to(b, &kids[0])?;
                literal_to(a, &kids[1])?;
                if lname == "nullif"
                    && let Some(t) = nullif_type(&kids[0], &kids[1])
                {
                    convert(a, &kids[0], &t);
                }
            }
            if lname == "__kvist_similar_to" {
                for (i, kid) in kids.iter().take(args.len()).enumerate() {
                    if let Some(t) = kid
                        && *t != T::Text
                    {
                        let other = kids
                            .get(if i == 0 { 1 } else { 0 })
                            .and_then(|o| o.as_ref())
                            .unwrap_or(&T::Text);
                        let (l, r) = if i == 0 { (t, other) } else { (other, t) };
                        return Err(SqlError::Pg {
                            code: "42883",
                            message: format!(
                                "operator does not exist: {} ~ {}",
                                l.pg_display_name(),
                                r.pg_display_name()
                            ),
                        });
                    }
                }
            }
            if let Some(f) = filter {
                condition(f, kids.get(args.len()).unwrap_or(&None), "FILTER")?;
            }
        }
        Expr::ArrayLiteral(items) => {
            if let Some(common) = unify_or_fail("ARRAY", kids.iter())? {
                for (item, from) in items.iter_mut().zip(kids) {
                    convert(item, from, &common);
                }
            }
            if items.iter().any(is_jsonpath) {
                for item in items.iter() {
                    if !is_jsonpath(item) {
                        check_jsonpath(item)?;
                    }
                }
            }
        }
        Expr::Field { .. } => resolve_field(expr, kids[0].as_ref(), env)?,
        Expr::Cast {
            expr: inner,
            data_type: to,
            type_name,
            ..
        } if type_name.as_deref().is_some_and(is_jsonpath_name) => {
            if *to == T::Text {
                match &kids[0] {
                    None | Some(T::Text) => check_jsonpath(inner)?,
                    Some(from) => {
                        return Err(SqlError::Pg {
                            code: "42846",
                            message: format!(
                                "cannot cast type {} to jsonpath",
                                from.pg_display_name()
                            ),
                        });
                    }
                }
                let inner = std::mem::replace(inner.as_mut(), Expr::Default);
                *expr = wrap_jsonpath("__kvist_jsonpath", inner);
                return Ok(Some(T::Text));
            }
            if matches!(to, T::Array(el) if **el == T::Text) {
                match &kids[0] {
                    None => check_jsonpath_array_expr(inner)?,
                    Some(T::Array(el)) if **el == T::Text => check_jsonpath_array_expr(inner)?,
                    Some(from) => {
                        return Err(SqlError::Pg {
                            code: "42846",
                            message: format!(
                                "cannot cast type {} to jsonpath[]",
                                from.pg_display_name()
                            ),
                        });
                    }
                }
                let inner = std::mem::replace(inner.as_mut(), Expr::Default);
                *expr = wrap_jsonpath("__kvist_jsonpath_array", inner);
                return Ok(Some(T::Array(Box::new(T::Text))));
            }
        }
        Expr::Cast {
            data_type: to,
            type_name,
            is_domain,
            ..
        } => {
            if let Some(name) = type_name.as_ref() {
                *to = env.cast_type(to, Some(name));
                if env.functions.domain_base_type(name).is_some() {
                    *is_domain = true;
                }
            }
            // Only a string can become an enum; a composite can cast to neither an enum nor an
            // unknown type.
            if let (Some(from @ T::Composite(_)), Some(name)) = (&kids[0], &type_name)
                && to.composite().is_none()
                && !*is_domain
                && matches!(to, T::Text | T::Array(_))
            {
                if env.functions.is_enum(name) {
                    return Err(SqlError::Pg {
                        code: "42846",
                        message: format!("cannot cast type {} to {name}", from.pg_display_name()),
                    });
                }
                return Err(SqlError::Pg {
                    code: "42704",
                    message: format!("type \"{name}\" does not exist"),
                });
            }
            if let Some(from) = &kids[0]
                && !is_castable(from, to)
            {
                let (from, to) = (from.pg_display_name(), to.pg_display_name());
                return Err(SqlError::Pg {
                    code: "42846",
                    message: format!("cannot cast type {from} to {to}"),
                });
            }
        }
        Expr::Unary {
            op: UnaryOp::Not,
            expr: operand,
        } => condition(operand, &kids[0], "NOT")?,
        Expr::InList { list, .. } => {
            for (item, t) in list.iter_mut().zip(&kids[1..]) {
                check_comparable(&kids[0], BinaryOp::Eq, t)?;
                literal_to(item, &kids[0])?;
            }
        }
        Expr::InSubquery { expr, subquery, .. } => {
            let types = (env.subquery)(subquery, env);
            if let Expr::Function { name, args, .. } = &mut **expr
                && name == "__kvist_row"
            {
                for (e, to) in args.iter_mut().zip(&types) {
                    check_comparable(&static_type(e, env), BinaryOp::Eq, to)?;
                    literal_to(e, to)?;
                }
            } else if let Some(to) = types.first() {
                check_comparable(&kids[0], BinaryOp::Eq, to)?;
                literal_to(expr, to)?;
            }
        }
        Expr::Between { low, high, .. } => {
            check_comparable(&kids[0], BinaryOp::Gte, &kids[1])?;
            check_comparable(&kids[0], BinaryOp::Lte, &kids[2])?;
            literal_to(low, &kids[0])?;
            literal_to(high, &kids[0])?;
        }
        Expr::AnyAll { op, right, .. } if is_comparison(*op) => {
            match &kids[1] {
                t if matches!(**right, Expr::Subquery(_)) => check_comparable(&kids[0], *op, t)?,
                Some(T::Array(element)) => {
                    check_comparable(&kids[0], *op, &Some((**element).clone()))?;
                }
                Some(t) if is_number(t) || is_time(t) || *t == T::Bool => {
                    return Err(SqlError::Pg {
                        code: "42809",
                        message: "op ANY/ALL (array) requires array on right side".into(),
                    });
                }
                _ => {}
            }
            if let Some(t) = &kids[0] {
                literal_to(right, &Some(T::Array(Box::new(t.clone()))))?;
            }
        }
        Expr::AnyAll {
            expr: left,
            op,
            right,
            ..
        } if takes_jsonpath_array(*op, kids[0].as_ref(), right) => {
            match &kids[1] {
                Some(t) if matches!(**right, Expr::Subquery(_)) && *t != T::Text => {
                    return Err(undefined_operator(&T::Jsonb, *op, t));
                }
                Some(T::Array(el)) if **el != T::Text => {
                    return Err(undefined_operator(&T::Jsonb, *op, el));
                }
                Some(t) if !matches!(**right, Expr::Subquery(_)) && !matches!(t, T::Array(_)) => {
                    return Err(SqlError::Pg {
                        code: "42809",
                        message: "op ANY/ALL (array) requires array on right side".into(),
                    });
                }
                _ => {}
            }
            literal_to(left, &Some(T::Jsonb))?;
            if is_text_literal(right) {
                literal_to(right, &Some(T::Array(Box::new(T::Text))))?;
            }
            check_jsonpath_array_expr(right)?;
        }
        Expr::Binary { left, op, right } if matches!(op, BinaryOp::And | BinaryOp::Or) => {
            let what = if *op == BinaryOp::And { "AND" } else { "OR" };
            condition(left, &kids[0], what)?;
            condition(right, &kids[1], what)?;
        }
        Expr::Binary { left, op, right } if takes_jsonpath(*op, kids[0].as_ref(), right) => {
            literal_to(left, &Some(T::Jsonb))?;
            check_jsonpath(right)?;
        }
        Expr::Binary { left, op, right } if is_comparison(*op) => {
            literal_to(left, &kids[1])?;
            literal_to(right, &kids[0])?;
        }
        Expr::Binary { left, op, right }
            if *op == BinaryOp::Mod
                && (is_text_operator(kids[0].as_ref(), kids[1].as_ref())
                    || is_text_literal(left) && is_text_literal(right)) =>
        {
            *op = BinaryOp::Similar;
        }
        Expr::Binary { left, op, right }
            if is_arithmetic(*op) && kids.iter().flatten().all(is_number) =>
        {
            literal_to(left, &kids[1])?;
            literal_to(right, &kids[0])?;
        }
        Expr::Binary { left, op, right }
            if *op == BinaryOp::Concat && kids.contains(&Some(T::Bytea)) =>
        {
            literal_to(left, &kids[1])?;
            literal_to(right, &kids[0])?;
        }
        Expr::Binary { left, op, right }
            if matches!(op, BinaryOp::NetWithinEq | BinaryOp::NetContainsEq)
                || kids.iter().flatten().any(is_network)
                    && (op.is_shift() || *op == BinaryOp::ArrayOverlap) =>
        {
            literal_to(left, &Some(T::Inet))?;
            literal_to(right, &Some(T::Inet))?;
        }
        Expr::Binary { left, op, right }
            if matches!(op, BinaryOp::BitAnd | BinaryOp::BitOr | BinaryOp::BitXor) =>
        {
            if let (Expr::Literal(Value::Text(_)), Expr::Literal(Value::Text(_))) =
                (&**left, &**right)
            {
                return Err(SqlError::Pg {
                    code: "42725",
                    message: format!("operator is not unique: unknown {} unknown", op.symbol()),
                }
                .with_hint(
                    "Could not choose a best candidate operator. You might need to add explicit \
                     type casts.",
                ));
            }
            literal_to(left, &kids[1])?;
            literal_to(right, &kids[0])?;
        }
        Expr::Binary { left, op, right } if op.is_shift() => {
            literal_to(left, &Some(T::Int4))?;
            literal_to(right, &Some(T::Int4))?;
            let ty = kids[0].clone().unwrap_or(T::Int4);
            let take = |e: &mut Box<Expr>| std::mem::replace(&mut **e, Expr::Default);
            let args = vec![take(left), take(right)];
            *expr = crate::parser::call(shift_function(*op, &ty), args);
        }
        Expr::Binary { left, op, right }
            if *op == BinaryOp::VecL2
                && (is_text_operator(kids[0].as_ref(), kids[1].as_ref())
                    || are_compared_texts(left, right)) =>
        {
            let take = |e: &mut Box<Expr>| std::mem::replace(&mut **e, Expr::Default);
            let args = vec![take(left), take(right)];
            *expr = Expr::Function {
                name: "similarity_dist".into(),
                function_id: None,
                args,
                distinct: false,
                over: None,
                filter: None,
                order_by: Vec::new(),
            };
        }
        Expr::Binary {
            left,
            op: BinaryOp::Concat,
            right,
        } => match (&kids[0], &kids[1]) {
            (Some(T::Jsonb), None) if is_text_literal(right) => wrap(right, &T::Jsonb),
            (None, Some(T::Jsonb)) if is_text_literal(left) => wrap(left, &T::Jsonb),
            // One more element, which may be NULL.
            (Some(T::Array(_)), Some(t)) | (Some(t), Some(T::Array(_)))
                if !matches!(t, T::Array(_)) =>
            {
                let name = match &kids[0] {
                    Some(T::Array(_)) => "array_append",
                    _ => "array_prepend",
                };
                let take = |e: &mut Box<Expr>| std::mem::replace(&mut **e, Expr::Default);
                let args = vec![take(left), take(right)];
                *expr = Expr::Function {
                    name: name.into(),
                    function_id: None,
                    args,
                    distinct: false,
                    over: None,
                    filter: None,
                    order_by: Vec::new(),
                };
            }
            _ => {}
        },
        _ => {}
    }
    let result = type_of(expr, kids, env);
    // `int4` arithmetic runs with 64 bits. The cast fails where the result does not fit.
    let is_narrow = matches!(result, Some(T::Int2 | T::Int4 | T::Float4));
    let can_overflow = match &*expr {
        Expr::Binary {
            left, op, right, ..
        } => {
            use BinaryOp::*;
            matches!(op, Add | Sub | Mul | Div)
                && !(is_literal(left) && is_literal(right) && *op == Div)
                && (*op != Div || !matches!(**right, Expr::Literal(Value::Int64(1..))))
                || (matches!(op, Add | Sub | Mul | Div | Mod) && result == Some(T::Float4))
        }
        Expr::Unary {
            op: UnaryOp::Neg,
            expr,
        } => !is_literal(expr),
        Expr::Function { name, .. } => name.eq_ignore_ascii_case("abs"),
        _ => false,
    };
    // `date - date` is an `int4` too, but always fits.
    let of_numbers = kids.iter().flatten().all(is_number);
    if is_narrow
        && can_overflow
        && of_numbers
        && let Some(t) = &result
    {
        wrap(expr, t);
    }
    Ok(result)
}
