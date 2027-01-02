//! Enum values are stored as text. Where their order matters, this puts it into the query.

use std::borrow::Cow;
use std::cell::Cell;

use super::columns::{check_label, enum_name, shown_name};
use super::describe::{series_name, view_too_deep};
use super::*;
use crate::builtins::is_builtin;
use crate::composite::{
    CompositeSchema, Row as Record, RowType, cast_to_row, composite_type, drop_field, restore_type,
};
use crate::parser::{COMPARE_ROWS, ROW, argument_value_mut, base_name, is_row_star};

/// The type of an expression, unless it is built in: an enum, a composite type, or an array of one.
/// The latter are only in here because one of their fields can be an enum.
#[derive(Clone)]
pub(super) struct EnumType {
    of: Of,
    is_array: bool,
}

#[derive(Clone)]
enum Of {
    Enum(Arc<EnumSchema>),
    Row(Arc<Fields>),
}

struct Fields {
    /// `None` for the rows of a table or query.
    ty: Option<RowType>,
    /// Their names, and their types unless those are built in.
    fields: Vec<(String, Option<EnumType>)>,
}

/// A column of a table in `FROM`.
#[derive(Clone)]
struct SourceColumn {
    table: Option<String>,
    name: String,
    ty: Option<EnumType>,
    is_tsvector: bool,
}

/// Names and types of the columns of a query, or nothing if it is not known which ones it has.
pub(super) type Outputs = Vec<(String, Option<EnumType>)>;

/// Query outputs plus per-column `tsvector` flags (kept empty when no output is `tsvector`).
#[derive(Clone, Default)]
pub(super) struct QueryOutputs {
    columns: Outputs,
    tsvectors: Vec<bool>,
}

impl QueryOutputs {
    fn from_columns(columns: Outputs) -> Self {
        Self {
            columns,
            tsvectors: Vec::new(),
        }
    }

    fn is_tsvector(&self, i: usize) -> bool {
        self.tsvectors.get(i).copied().unwrap_or(false)
    }

    fn set_tsvector(&mut self, i: usize) {
        if self.tsvectors.len() <= i {
            self.tsvectors.resize(i + 1, false);
        }
        self.tsvectors[i] = true;
    }
}

/// The columns of views, by schema, name and how many views they are inside of.
pub(super) type EnumsOfViews = HashMap<(Option<String>, String, usize), QueryOutputs>;

/// The columns that a query can refer to: its own, and those of the queries around it.
struct EnumScope<'a> {
    columns: Vec<SourceColumn>,
    outer: Option<&'a EnumScope<'a>>,
}

/// The `WITH` queries that a query can refer to.
#[derive(Clone, Copy)]
struct Ctes<'a> {
    /// Those that ran already.
    done: &'a CteMap,
    /// Those between them and the query.
    nested: &'a [(String, QueryOutputs)],
}

impl<'a> From<&'a CteMap> for Ctes<'a> {
    fn from(done: &'a CteMap) -> Self {
        Self { done, nested: &[] }
    }
}

/// Goes through expressions and does something wherever an enum meets a constant or its order.
struct Walk<'a> {
    session: &'a Session,
    task: Task<'a>,
}

#[derive(Clone, Copy)]
pub(super) enum Task<'a> {
    /// Make comparisons, `min`, `max` and so on follow the order of the enum.
    Order {
        params: &'a [Value],
        /// Fail if there is no such label.
        checks: bool,
    },
    RenameLabel {
        ty: &'a EnumSchema,
        from: &'a str,
        to: &'a str,
    },
    /// Take the field at a position out of the constants of a composite type.
    DropField {
        of: &'a CompositeSchema,
        position: usize,
    },
    /// Find out which of `needed` is used. If it is several, the first one counts.
    Find {
        needed: &'a [TypePart<'a>],
        found: &'a Cell<Option<usize>>,
    },
}

/// A type that others may need, or a field of it.
#[derive(Clone, Copy)]
pub(super) enum TypePart<'a> {
    Enum(&'a EnumSchema),
    Composite(&'a CompositeSchema),
    Field(&'a CompositeSchema, &'a str),
}

const ORDER: Task<'static> = Task::Order {
    params: &[],
    checks: true,
};

/// The name of a column that stands for those of a table or query that are not known.
const UNKNOWN: &str = "*";

const RANK: &str = "__kvist_enum_rank";
const LABEL: &str = "__kvist_enum_label";

/// Whether what a function returns can be an enum because its arguments are.
pub(super) fn may_return_enum(name: &str) -> bool {
    is_any(
        name,
        &[
            "coalesce",
            "nullif",
            "greatest",
            "least",
            "unnest",
            "array_agg",
        ],
    ) || is_any(name, SAME_TYPE)
}

fn is_any(name: &str, of: &[&str]) -> bool {
    of.iter().any(|f| name.eq_ignore_ascii_case(f))
}

pub(super) fn same_enum(a: &EnumSchema, b: &EnumSchema) -> bool {
    a.schema.eq_ignore_ascii_case(&b.schema) && a.name.eq_ignore_ascii_case(&b.name)
}

fn has_labels(ty: &Option<EnumType>) -> bool {
    ty.as_ref().is_some_and(EnumType::has_labels)
}

fn has_any_using(from: &[TableFactor], joins: &[Join]) -> bool {
    let factor_has = |tf: &TableFactor| tf.as_joins().is_some_and(|(f, j)| has_any_using(f, j));
    from.iter().any(factor_has) || joins.iter().any(|j| j.has_using() || factor_has(&j.right))
}

impl EnumType {
    fn of_enum(ty: EnumSchema, is_array: bool) -> Self {
        Self {
            of: Of::Enum(Arc::new(ty)),
            is_array,
        }
    }

    /// Whether this is an enum, or has one in it.
    pub(super) fn has_labels(&self) -> bool {
        match &self.of {
            Of::Enum(_) => true,
            Of::Row(row) => row.fields.iter().any(|(_, ty)| has_labels(ty)),
        }
    }

    pub(super) fn has_enum(&self, ty: &EnumSchema) -> bool {
        match &self.of {
            Of::Enum(own) => same_enum(own, ty),
            Of::Row(row) => (row.fields.iter())
                .filter_map(|(_, field)| field.as_ref())
                .any(|field| field.has_enum(ty)),
        }
    }

    pub(super) fn is_same(&self, other: &Self) -> bool {
        self.is_array == other.is_array
            && match (&self.of, &other.of) {
                (Of::Enum(a), Of::Enum(b)) => same_enum(a, b),
                (Of::Row(a), Of::Row(b)) => a.ty.is_some() && a.ty == b.ty,
                _ => false,
            }
    }

    /// The type itself, without that it is an array.
    fn item(&self) -> Self {
        Self {
            is_array: false,
            ..self.clone()
        }
    }

    pub(super) fn element(&self) -> Option<Self> {
        self.is_array.then(|| self.item())
    }

    fn field(&self, name: &str) -> Option<Self> {
        match &self.of {
            Of::Row(row) if !self.is_array => {
                (row.fields.iter().find(|f| f.0.eq_ignore_ascii_case(name)))?
                    .1
                    .clone()
            }
            _ => None,
        }
    }

    /// The types of the fields of a row.
    pub(super) fn fields(&self) -> Option<Vec<Option<Self>>> {
        match &self.of {
            Of::Row(row) if !self.is_array => {
                Some(row.fields.iter().map(|(_, ty)| ty.clone()).collect())
            }
            _ => None,
        }
    }

    /// The composite type. The rows of a table have none.
    fn row_type(&self) -> Option<&RowType> {
        match &self.of {
            Of::Enum(_) => None,
            Of::Row(row) => row.ty.as_ref(),
        }
    }

    pub(super) fn is_array(&self) -> bool {
        self.is_array
    }

    /// Whether this is `part`, or an array of it.
    pub(super) fn is(&self, part: &TypePart<'_>) -> bool {
        match (part, &self.of) {
            (TypePart::Enum(ty), Of::Enum(own)) => same_enum(own, ty),
            (TypePart::Composite(ty), Of::Row(row)) => row.ty.as_ref().is_some_and(|t| t.is(ty)),
            _ => false,
        }
    }

    /// Fails if a value has a label in it that does not exist.
    pub(super) fn check(&self, value: &Value) -> SqlResult<()> {
        match (&self.of, value) {
            (Of::Enum(ty), value) => check_label(ty, value),
            (_, Value::Array(items)) => items.iter().try_for_each(|v| self.check(v)),
            (Of::Row(own), Value::Row(row)) => (own.fields.iter().zip(row.values()))
                .filter_map(|((_, ty), value)| Some((ty.as_ref()?, value)))
                .try_for_each(|(ty, value)| ty.check(value)),
            (Of::Row(own), Value::Text(_)) if self.has_labels() => match &own.ty {
                Some(ty) => self.check(&cast_to_row(value, ty)?),
                None => Ok(()),
            },
            _ => Ok(()),
        }
    }

    /// Use the new name of a label. Returns whether `value` had it.
    pub(super) fn rename(&self, value: &mut Value, ty: &EnumSchema, from: &str, to: &str) -> bool {
        match (&self.of, value) {
            (_, Value::Array(items)) => {
                (items.iter_mut()).fold(false, |found, v| self.rename(v, ty, from, to) | found)
            }
            (Of::Enum(own), Value::Text(s)) if s == from && same_enum(own, ty) => {
                *s = to.to_string();
                true
            }
            (Of::Row(own), Value::Row(row)) => (own.fields.iter().zip(row.values_mut()))
                .filter_map(|((_, field), value)| Some((field.as_ref()?, value)))
                .fold(false, |found, (field, v)| {
                    field.rename(v, ty, from, to) | found
                }),
            (Of::Row(own), value @ Value::Text(_)) => {
                let Some(row_type) = own.ty.as_ref().filter(|_| self.has_enum(ty)) else {
                    return false;
                };
                let Ok(mut row) = cast_to_row(value, row_type) else {
                    return false;
                };
                let found = self.rename(&mut row, ty, from, to);
                if found {
                    *value = Value::Text(time_zone::in_utc(|| row.to_pg_text()));
                }
                found
            }
            _ => false,
        }
    }

    /// What `RANK` and `LABEL` get: the labels of an enum, or a row with those of each field.
    fn labels(&self) -> Value {
        match &self.of {
            Of::Enum(ty) => Value::Array(ty.variants.iter().cloned().map(Value::Text).collect()),
            Of::Row(row) => {
                let labels = |ty: &Option<Self>| match ty {
                    Some(ty) if ty.has_labels() => ty.labels(),
                    _ => Value::Null,
                };
                Record::record(row.fields.iter().map(|(_, ty)| labels(ty)).collect()).into()
            }
        }
    }

    /// Its full name, as in errors.
    pub(super) fn display_name(&self) -> String {
        let array = if self.is_array { "[]" } else { "" };
        format!("{}{array}", self.shown_name())
    }

    /// The name that columns and casts have for the type, or for that of the items of an array.
    pub(super) fn type_name(&self) -> Option<String> {
        match &self.of {
            Of::Enum(ty) => Some(enum_name(ty)),
            Of::Row(row) => row
                .ty
                .as_ref()?
                .schema()
                .map(CompositeSchema::column_type_name),
        }
    }

    /// The catalog keys of it and of all types in it.
    pub(super) fn add_keys(&self, out: &mut Vec<Vec<u8>>) {
        match &self.of {
            Of::Enum(ty) => out.push(enum_catalog_key_in_schema(&ty.schema, &ty.name)),
            Of::Row(row) => {
                if let Some(ty) = row.ty.as_ref().and_then(RowType::schema) {
                    out.push(composite_catalog_key(&ty.schema, &ty.name));
                }
                for (_, field) in &row.fields {
                    field.iter().for_each(|f| f.add_keys(out));
                }
            }
        }
    }

    fn shown_name(&self) -> String {
        match &self.of {
            Of::Enum(ty) => shown_name(ty),
            Of::Row(row) => (row.ty.as_ref()).map_or("record".into(), RowType::display_name),
        }
    }
}

fn row_of(fields: Outputs) -> EnumType {
    EnumType {
        of: Of::Row(Arc::new(Fields { ty: None, fields })),
        is_array: false,
    }
}

impl EnumScope<'_> {
    /// Whether no enum is among the columns.
    fn is_empty(&self) -> bool {
        self.columns.iter().all(|c| !has_labels(&c.ty)) && self.outer.is_none_or(Self::is_empty)
    }

    fn column(&self, table: Option<&str>, name: &str) -> Option<&SourceColumn> {
        let is_table = |c: &SourceColumn| match table {
            Some(t) => c.table.as_ref().is_some_and(|q| q.eq_ignore_ascii_case(t)),
            None => true,
        };
        (self.columns.iter())
            .find(|c| c.name.eq_ignore_ascii_case(name) && is_table(c))
            .or_else(|| self.outer?.column(table, name))
    }

    /// The type of the whole rows of a table.
    fn row(&self, table: &str) -> Option<EnumType> {
        let is_table =
            |c: &&SourceColumn| (c.table.as_ref()).is_some_and(|q| q.eq_ignore_ascii_case(table));
        let fields: Vec<_> = (self.columns.iter().filter(is_table))
            .map(|c| (c.name.clone(), c.ty.clone()))
            .collect();
        if fields.is_empty() {
            return self.outer?.row(table);
        }
        let is_known = fields.iter().all(|(name, _)| name != UNKNOWN);
        is_known.then(|| row_of(fields))
    }
}

/// Whether an expression can be of a type that is not built in, whatever the columns are.
fn names_type(expr: &Expr) -> bool {
    let mut found = match expr {
        Expr::Cast { type_name, .. } => type_name.is_some(),
        Expr::Function { name, .. } => !is_builtin(name),
        Expr::Subquery(_) => true,
        _ => false,
    };
    for_each_child(expr, &mut |e| found = found || names_type(e));
    found
}

fn select_names_type(sel: &SelectStmt) -> bool {
    let items = (sel.projection.iter()).filter_map(|item| match item {
        SelectItem::Expr { expr, .. } => Some(expr),
        _ => None,
    });
    let mut group_names = false;
    sel.for_each_group_expr(&mut |e| group_names = group_names || names_type(e));
    group_names
        || items
            .chain(&sel.where_clause)
            .chain(&sel.having)
            .chain(&sel.distinct_on)
            .chain(sel.joins.iter().filter_map(|j| j.on.as_ref()))
            .any(names_type)
}

impl Walk<'_> {
    /// Whether `expr` evaluates to `tsvector`, using table/CTE/subquery/view column metadata in
    /// `scope` without invoking `Describer`.
    fn is_tsvector_expr(&self, expr: &Expr, scope: &EnumScope<'_>, ctes: Ctes<'_>) -> bool {
        match expr {
            Expr::Identifier(name) => scope.column(None, name).is_some_and(|c| c.is_tsvector),
            Expr::CompoundIdent(parts) => match parts.as_slice() {
                [table, name] => scope
                    .column(Some(table), name)
                    .is_some_and(|c| c.is_tsvector),
                _ => false,
            },
            Expr::Param(n) => {
                if let Task::Order { params, .. } = self.task
                    && matches!(params.get(n.saturating_sub(1)), Some(Value::TsVector(_)))
                {
                    return true;
                }
                self.session
                    .param_types
                    .borrow()
                    .get(n.saturating_sub(1))
                    .and_then(|t| t.as_ref())
                    .is_some_and(|t| matches!(crate::typing::plain(t), DataType::TsVector))
            }
            Expr::Cast { data_type, .. } => *data_type == DataType::TsVector,
            Expr::Field { expr: inner, name } => self
                .type_of(inner, scope, ctes)
                .and_then(|t| t.row_type().cloned())
                .and_then(|rt| rt.field(name).ok().cloned())
                .is_some_and(|f| f.data_type == DataType::TsVector),
            Expr::Subquery(query) => self
                .session
                .query_enums(query, Some(scope), ctes)
                .ok()
                .is_some_and(|q| q.is_tsvector(0)),
            Expr::Binary {
                op: BinaryOp::Concat,
                left,
                right,
            } => {
                self.is_tsvector_expr(left, scope, ctes)
                    || self.is_tsvector_expr(right, scope, ctes)
            }
            Expr::Case {
                when_then,
                else_expr,
                ..
            } => {
                when_then
                    .iter()
                    .any(|(_, r)| self.is_tsvector_expr(r, scope, ctes))
                    || else_expr
                        .as_deref()
                        .is_some_and(|e| self.is_tsvector_expr(e, scope, ctes))
            }
            Expr::Function { name, args, .. } => {
                let lower = base_name(name);
                if matches!(
                    lower.to_ascii_lowercase().as_str(),
                    "to_tsvector"
                        | "setweight"
                        | "strip"
                        | "array_to_tsvector"
                        | "json_to_tsvector"
                        | "jsonb_to_tsvector"
                        | "tsvector_delete"
                        | "tsvector_filter"
                ) {
                    return true;
                }
                if lower.eq_ignore_ascii_case("coalesce") || lower.eq_ignore_ascii_case("nullif") {
                    return args.iter().any(|a| self.is_tsvector_expr(a, scope, ctes));
                }
                false
            }
            _ => false,
        }
    }

    /// The type of `expr`, if it has labels in it.
    fn enum_of(&self, expr: &Expr, scope: &EnumScope<'_>, ctes: Ctes<'_>) -> Option<EnumType> {
        self.type_of(expr, scope, ctes).filter(EnumType::has_labels)
    }

    fn type_of(&self, expr: &Expr, scope: &EnumScope<'_>, ctes: Ctes<'_>) -> Option<EnumType> {
        let of = |e: &Expr| self.type_of(e, scope, ctes);
        match expr {
            Expr::Identifier(name) => match scope.column(None, name) {
                Some(column) => column.ty.clone(),
                None => scope.row(name),
            },
            Expr::CompoundIdent(parts) => match &parts[..] {
                [table, star] if star == "*" => scope.row(table),
                [table, name] => scope.column(Some(table), name)?.ty.clone(),
                _ => None,
            },
            Expr::Cast {
                type_name: Some(name),
                data_type,
                ..
            } => self.session.type_of_cast(name, data_type).ok()?,
            Expr::Field { expr, name } => of(expr)?.field(name),
            Expr::Case {
                when_then,
                else_expr,
                ..
            } => (when_then.iter().map(|(_, then)| then))
                .chain(else_expr.as_deref())
                .find_map(of),
            Expr::Subscript { expr, .. } => of(expr)?.element(),
            Expr::ArrayLiteral(items) => array_of(&items.iter().find_map(of)?),
            Expr::Subquery(query) => {
                let outputs = self.session.query_enums(query, Some(scope), ctes).ok()?;
                outputs.columns.into_iter().next()?.1
            }
            Expr::Binary {
                left,
                op: BinaryOp::Concat,
                right,
            } => array_of(&of(left).or_else(|| of(right))?),
            Expr::Function {
                name,
                args,
                function_id,
                ..
            } => {
                if name == ROW {
                    let mut fields = Outputs::new();
                    for arg in args {
                        match of(arg) {
                            Some(EnumType {
                                of: Of::Row(row), ..
                            }) if is_row_star(arg) => fields.extend(row.fields.iter().cloned()),
                            None if is_row_star(arg) => return None,
                            ty => fields.push((format!("f{}", fields.len() + 1), ty)),
                        }
                    }
                    Some(row_of(fields))
                } else if name == LABEL {
                    let Some(Expr::Function { args, .. }) = args.first() else {
                        return None;
                    };
                    args.iter().filter_map(enum_call_argument).find_map(of)
                } else if srf::is_populate_record_srf(name) {
                    let base = args.first()?;
                    of(base).or_else(|| {
                        let fields = self
                            .session
                            .resolve_populate_record_fields(name, base, None)
                            .ok()?;
                        let mut out = Outputs::with_capacity(fields.len());
                        for field in fields {
                            let ty = match &field.type_name {
                                Some(tn) => self
                                    .session
                                    .type_of_cast(tn, &field.data_type)
                                    .ok()
                                    .flatten(),
                                None => self
                                    .session
                                    .enum_type(None, &field.data_type)
                                    .ok()
                                    .flatten(),
                            };
                            out.push((field.name, ty));
                        }
                        Some(row_of(out))
                    })
                } else if is_any(name, &["coalesce", "nullif", "greatest", "least"]) {
                    args.iter().find_map(of)
                } else if is_any(name, SAME_TYPE) {
                    of(args.first()?)
                } else if is_any(name, &["unnest"]) {
                    of(args.first()?)?.element()
                } else if is_any(name, &["array_agg"]) {
                    array_of(&of(args.first()?)?)
                } else if is_any(name, RETURNS_ARRAY) {
                    array_of(&args.iter().find_map(of)?)
                } else if !is_builtin(name) {
                    self.session
                        .type_of_call(name, *function_id, args, &of)
                        .ok()?
                } else {
                    None
                }
            }
            _ => None,
        }
    }

    /// The constants in an expression that gives a column or an argument its value.
    fn assigned(&self, expr: &mut Expr, t: &EnumType) -> SqlResult<()> {
        // `'{a}'` stays the text that it is.
        let is_text = matches!(expr, Expr::Literal(Value::Text(_)));
        self.constants(expr, t)?;
        if is_text && let Expr::Literal(v @ Value::Array(_)) = expr {
            *v = Value::Text(v.to_pg_text());
        }
        Ok(())
    }

    /// Note that a part of a type is used.
    fn uses(&self, is_it: impl Fn(&TypePart<'_>) -> bool) {
        if let Task::Find { needed, found } = self.task
            && let Some(i) = needed.iter().position(is_it)
            && found.get().is_none_or(|known| i < known)
        {
            found.set(Some(i));
        }
    }

    /// Check, change or find a constant that becomes a value of type `t`.
    fn constant(&self, v: &mut Value, t: &EnumType) -> SqlResult<()> {
        if t.is_array && matches!(v, Value::Text(_) | Value::Array(_)) {
            match v.cast_to(&DataType::Array(Box::new(DataType::Text))) {
                Ok(array) => *v = array,
                Err(e) if e.is_needs_offload() => return Err(e),
                Err(e) if matches!(self.task, Task::Order { checks: true, .. }) => return Err(e),
                // It has no items that could matter.
                Err(_) => {}
            }
        }
        match self.task {
            Task::Order { checks: true, .. } => t.check(v)?,
            Task::Order { .. } => {}
            Task::RenameLabel { ty, from, to } => _ = t.rename(v, ty, from, to),
            Task::DropField { of, position } => {
                if let Some(ty) = t.row_type() {
                    drop_field_in_text(v, ty, of, position);
                }
            }
            Task::Find { .. } => self.uses(|part| t.is(part)),
        }
        Ok(())
    }

    /// The same for the constants in an expression that becomes one.
    fn constants(&self, expr: &mut Expr, t: &EnumType) -> SqlResult<()> {
        match expr {
            Expr::Literal(v @ (Value::Text(_) | Value::Array(_) | Value::Null)) => {
                self.constant(v, t)?;
            }
            Expr::Param(n) => {
                if let Task::Order {
                    params,
                    checks: true,
                } = self.task
                    && let Some(v @ (Value::Text(_) | Value::Array(_))) =
                        n.checked_sub(1).and_then(|i| params.get(i))
                {
                    if t.is_array {
                        *expr = Expr::Literal(v.clone());
                        return self.constants(expr, t);
                    }
                    t.check(v)?;
                }
            }
            Expr::ArrayLiteral(items) => {
                let element = t.item();
                for item in items {
                    self.constants(item, &element)?;
                }
            }
            Expr::Case {
                when_then,
                else_expr,
                ..
            } => {
                for e in
                    (when_then.iter_mut().map(|(_, then)| then)).chain(else_expr.as_deref_mut())
                {
                    self.constants(e, t)?;
                }
            }
            Expr::Function { name, args, .. } if name == ROW && !t.is_array => {
                if let Of::Row(row) = &t.of {
                    // It has as many fields as the type.
                    self.uses(|part| match (part, &row.ty) {
                        (TypePart::Field(of, _), Some(ty)) => ty.is(of),
                        _ => false,
                    });
                    for (arg, (_, ty)) in args.iter_mut().zip(&row.fields) {
                        if let Some(ty) = ty {
                            self.constants(arg, ty)?;
                        }
                    }
                }
            }
            Expr::Function { name, args, .. }
                if is_any(name, &["coalesce", "nullif", "greatest", "least"]) =>
            {
                for arg in args {
                    self.constants(arg, t)?;
                }
            }
            _ => {}
        }
        Ok(())
    }

    fn rank(&self, expr: &mut Expr, t: &EnumType) {
        let is_ranked = matches!(expr, Expr::Function { name, .. } if name == RANK);
        if !matches!(self.task, Task::Order { .. }) || is_ranked {
            return;
        }
        let mut inner = std::mem::replace(expr, Expr::Default);
        // What is next to it no longer says which type this has.
        let has_no_type = match &inner {
            Expr::Literal(_) | Expr::Param(_) | Expr::ArrayLiteral(_) => true,
            Expr::Function { name, .. } => name == ROW,
            _ => false,
        };
        if let Some(schema) = t.row_type().and_then(RowType::schema)
            && has_no_type
        {
            inner = Expr::Cast {
                expr: Box::new(inner),
                type_name: Some(schema.column_type_name()),
                data_type: composite_type(RowType::named(schema.clone()), t.is_array),
                numeric_precision: None,
                numeric_scale: None,
                implicit: false,
                is_domain: false,
            };
        }
        *expr = call(RANK, inner, t);
    }

    /// What it takes to be found, apart from constants.
    fn find(&self, expr: &Expr, scope: &EnumScope<'_>, ctes: Ctes<'_>) {
        match expr {
            Expr::Cast {
                type_name: Some(_), ..
            } => {
                if let Some(t) = self.type_of(expr, scope, ctes) {
                    self.uses(|part| t.is(part));
                }
            }
            Expr::Field { expr, name } => {
                if let Some(t) = self.type_of(expr, scope, ctes)
                    && let Some(ty) = t.row_type()
                {
                    self.uses(|part| match part {
                        TypePart::Field(of, field) => {
                            ty.is(of) && (name == "*" || name.eq_ignore_ascii_case(field))
                        }
                        _ => false,
                    });
                }
            }
            _ => {}
        }
    }

    /// The constants among the arguments of a function that is not built in.
    fn arguments(
        &self,
        name: &str,
        id: Option<u32>,
        args: &mut [Expr],
        of: &dyn Fn(&Expr) -> Option<EnumType>,
    ) -> SqlResult<()> {
        let types = self.session.types_of_arguments(name, id, args, of)?;
        for (arg, ty) in args.iter_mut().zip(types) {
            if let Some(ty) = ty {
                self.constants(argument_value_mut(arg), &ty)?;
            }
        }
        Ok(())
    }

    /// The constants whose type comes from what is next to them, apart from comparisons.
    #[inline(never)]
    fn neighbors(
        &self,
        expr: &mut Expr,
        scope: &EnumScope<'_>,
        ctes: Ctes<'_>,
        of: &dyn Fn(&Expr) -> Option<EnumType>,
    ) -> SqlResult<()> {
        let is_order = matches!(self.task, Task::Order { .. });
        if matches!(expr, Expr::Case { .. } | Expr::ArrayLiteral(_))
            && let Some(t) = of(expr)
        {
            self.constants(expr, &t)?;
        }
        match expr {
            Expr::Case {
                operand: Some(operand),
                when_then,
                ..
            } => {
                if let Some(t) = when_then.iter().find_map(|(when, _)| of(when)) {
                    self.constants(operand, &t)?;
                }
            }
            Expr::InList { expr, list, .. } => {
                if let Some(t) = list.iter().find_map(of) {
                    for e in list.iter_mut().chain([&mut **expr]) {
                        self.constants(e, &t)?;
                    }
                }
            }
            Expr::InSubquery { expr, subquery, .. } if !is_order => {
                let outputs = self.session.query_enums(subquery, Some(scope), ctes)?;
                let values = match &mut **expr {
                    Expr::Function { name, args, .. } if name == ROW => &mut args[..],
                    value => std::slice::from_mut(value),
                };
                for (value, (_, ty)) in values.iter_mut().zip(outputs.columns) {
                    if let Some(ty) = ty {
                        self.constants(value, &ty)?;
                    }
                }
            }
            Expr::Binary {
                left,
                op:
                    op @ (BinaryOp::JsonContains
                    | BinaryOp::ContainedBy
                    | BinaryOp::ArrayOverlap
                    | BinaryOp::Concat),
                right,
            } if !is_order => {
                if let Some(t) = (of(left).or_else(|| of(right))).and_then(|t| array_of(&t)) {
                    for e in [left, right] {
                        // Other than in PostgreSQL, `array || 'a'` adds an item.
                        let is_item = *op == BinaryOp::Concat
                            && matches!(e.as_ref(), Expr::Literal(Value::Text(s))
                                if !s.trim_start().starts_with('{'));
                        self.constants(e, &if is_item { t.item() } else { t.clone() })?;
                    }
                }
            }
            Expr::Function { name, args, .. } => {
                if name == COMPARE_ROWS {
                    self.compare_rows_enums(args, scope, ctes, of)?;
                } else if is_any(
                    name,
                    &["__kvist_distinct_from", "__kvist_not_distinct_from"],
                ) {
                    if let Some(t) = args.iter().find_map(of) {
                        for arg in args {
                            self.constants(arg, &t)?;
                        }
                    }
                } else if is_any(name, &["lag", "lead"]) {
                    if let [value, _, default] = &mut args[..]
                        && let Some(t) = of(value)
                    {
                        self.constants(default, &t)?;
                    }
                } else if !is_order
                    && let is_cat = name.eq_ignore_ascii_case("array_cat")
                    && (is_cat || is_any(name, TAKES_ITEMS))
                    && let Some(t) = args.iter().find_map(of)
                {
                    let array_at = usize::from(name.eq_ignore_ascii_case("array_prepend"));
                    let (item, array) = (Some(t.item()), array_of(&t));
                    for (i, arg) in args.iter_mut().enumerate() {
                        let ty = if is_cat || i == array_at {
                            &array
                        } else {
                            &item
                        };
                        if let Some(ty) = ty {
                            self.constants(arg, ty)?;
                        }
                    }
                }
            }
            _ => {}
        }
        Ok(())
    }

    /// The constants among the columns of a query whose types come from its other branches or rows.
    fn output_constants(&self, body: &mut SetExpr, outputs: &Outputs) -> SqlResult<()> {
        match body {
            SetExpr::Select(sel) => {
                for (item, (_, ty)) in sel.projection.iter_mut().zip(outputs) {
                    match item {
                        SelectItem::Expr { expr, .. } if !is_all_fields(expr) => {
                            if let Some(ty) = ty {
                                self.constants(expr, ty)?;
                            }
                        }
                        // It can be any number of columns.
                        _ => break,
                    }
                }
            }
            SetExpr::Query(query) => self.output_constants(&mut query.body, outputs)?,
            SetExpr::Union { left, right, .. }
            | SetExpr::Intersect { left, right, .. }
            | SetExpr::Except { left, right, .. } => {
                self.output_constants(left, outputs)?;
                self.output_constants(right, outputs)?;
            }
            SetExpr::Values(rows) => {
                for (value, (_, ty)) in rows.iter_mut().flat_map(|r| r.iter_mut().zip(outputs)) {
                    if let Some(ty) = ty {
                        self.constants(value, ty)?;
                    }
                }
            }
        }
        Ok(())
    }

    fn expr(&self, expr: &mut Expr, scope: &EnumScope<'_>, ctes: Ctes<'_>) -> SqlResult<()> {
        let is_order = matches!(self.task, Task::Order { .. });
        // Only the order does not depend on those without labels.
        let of = |e: &Expr| match is_order {
            true => self.enum_of(e, scope, ctes),
            false => self.type_of(e, scope, ctes),
        };
        if matches!(self.task, Task::Find { .. }) {
            self.find(expr, scope, ctes);
        }
        self.neighbors(expr, scope, ctes, &of)?;
        // From the outside in, as the operands no longer look like an enum afterwards.
        match &mut *expr {
            Expr::Binary { left, op, right } => {
                use BinaryOp::{Eq, Gt, Gte, Lt, Lte, Neq};
                if matches!(op, Eq | Neq | Lt | Lte | Gt | Gte)
                    && let Some(t) = of(left).or_else(|| of(right))
                {
                    for e in [left, right] {
                        self.constants(e, &t)?;
                        if !matches!(op, Eq | Neq) {
                            self.rank(e, &t);
                        }
                    }
                }
            }
            Expr::Between {
                expr, low, high, ..
            } => {
                if let Some(t) = of(expr) {
                    for e in [expr, low, high] {
                        self.constants(e, &t)?;
                        self.rank(e, &t);
                    }
                }
            }
            Expr::InList { expr, list, .. } => {
                if let Some(t) = of(expr) {
                    for e in list {
                        self.constants(e, &t)?;
                    }
                }
            }
            Expr::AnyAll {
                expr, right, op, ..
            } => {
                let t = of(expr).or_else(|| match &**right {
                    // Returns the elements.
                    Expr::Subquery(_) => of(right),
                    right => of(right).filter(|t| t.is_array),
                });
                if let Some(t) = t {
                    let element = t.item();
                    let array = EnumType {
                        is_array: true,
                        ..t
                    };
                    self.constants(expr, &element)?;
                    self.constants(right, &array)?;
                    if !matches!(op, BinaryOp::Eq | BinaryOp::Neq) {
                        self.rank(expr, &element);
                        match &mut **right {
                            Expr::Subquery(query) => {
                                self.rank_output(&mut query.body, &element, ctes)?;
                            }
                            right => self.rank(right, &array),
                        }
                    }
                }
            }
            Expr::Case {
                operand: Some(operand),
                when_then,
                ..
            } => {
                if let Some(t) = of(operand) {
                    for (when, _) in when_then {
                        self.constants(when, &t)?;
                    }
                }
            }
            Expr::Cast {
                type_name: Some(_),
                expr: inner,
                ..
            } if matches!(&**inner, Expr::Function { name, .. } if name == ROW)
                || matches!(
                    **inner,
                    Expr::Literal(Value::Text(_)) | Expr::ArrayLiteral(_)
                ) =>
            {
                let is_text = matches!(**inner, Expr::Literal(_));
                if let Some(t) = of(expr)
                    && let Expr::Cast { expr: inner, .. } = &mut *expr
                {
                    self.constants(inner, &t)?;
                    if is_text && let Expr::Literal(v @ Value::Array(_)) = &mut **inner {
                        *v = Value::Text(v.to_pg_text());
                    }
                }
            }
            Expr::Function {
                name,
                args,
                function_id,
                order_by,
                over,
                ..
            } => {
                let keys = over.iter_mut().flat_map(|w| &mut w.order_by);
                for key in order_by.iter_mut().chain(keys) {
                    if let Some(t) = of(&key.expr) {
                        self.rank(&mut key.expr, &t);
                    }
                }
                let compares = is_any(name, &["min", "max", "greatest", "least"]);
                if let Some(t) = args.iter().find_map(of).filter(|_| compares) {
                    for arg in args {
                        self.constants(arg, &t)?;
                        self.rank(arg, &t);
                    }
                    if is_order {
                        let inner = std::mem::replace(expr, Expr::Default);
                        *expr = call(LABEL, inner, &t);
                    }
                } else if is_any(name, &["coalesce", "nullif"])
                    && let Some(t) = args.iter().find_map(of)
                {
                    for arg in args {
                        self.constants(arg, &t)?;
                    }
                } else if !is_order && !is_builtin(name) {
                    self.arguments(name, *function_id, args, &of)?;
                }
            }
            _ => {}
        }
        let mut res = Ok(());
        for_each_child_mut(expr, &mut |e| {
            if res.is_ok() {
                res = self.expr(e, scope, ctes);
            }
        });
        res?;
        match expr {
            Expr::Subquery(query)
            | Expr::Exists {
                subquery: query, ..
            }
            | Expr::InSubquery {
                subquery: query, ..
            } => self.query(query, Some(scope), ctes),
            _ => Ok(()),
        }
    }

    /// Make a query with one column return positions instead of the values of an enum.
    fn rank_output(&self, body: &mut SetExpr, ty: &EnumType, ctes: Ctes<'_>) -> SqlResult<()> {
        match body {
            SetExpr::Select(sel) => {
                let is_wildcard = matches!(
                    sel.projection[..],
                    [SelectItem::Wildcard | SelectItem::QualifiedWildcard(_)]
                );
                if is_wildcard
                    && let [(name, _)] = &self.session.select_enums(sel, None, ctes)?.columns[..]
                {
                    sel.projection = vec![SelectItem::Expr {
                        expr: Expr::Identifier(name.clone()),
                        alias: None,
                    }];
                }
                if let [SelectItem::Expr { expr, alias }] = &mut sel.projection[..] {
                    if alias.is_none() {
                        *alias = Some(default_expr_name(expr));
                    }
                    self.rank(expr, ty);
                }
            }
            SetExpr::Query(query) => self.rank_output(&mut query.body, ty, ctes)?,
            SetExpr::Union { left, right, .. }
            | SetExpr::Intersect { left, right, .. }
            | SetExpr::Except { left, right, .. } => {
                self.rank_output(left, ty, ctes)?;
                self.rank_output(right, ty, ctes)?;
            }
            SetExpr::Values(rows) => {
                for value in rows.iter_mut().flat_map(|r| r.first_mut()) {
                    self.rank(value, ty);
                }
            }
        }
        Ok(())
    }

    #[inline(never)]
    fn compare_rows_enums(
        &self,
        args: &mut [Expr],
        scope: &EnumScope<'_>,
        ctes: Ctes<'_>,
        of: &dyn Fn(&Expr) -> Option<EnumType>,
    ) -> SqlResult<()> {
        let [Expr::Literal(op), left, right] = args else {
            return Ok(());
        };
        let has_order = !matches!(
            op,
            Value::Text(op)
                if matches!(
                    op.as_str(),
                    "=" | "<>" | "IS DISTINCT FROM" | "IS NOT DISTINCT FROM"
                )
        );
        if matches!(left, Expr::Subquery(_)) || matches!(right, Expr::Subquery(_)) {
            let side_outputs = |e: &Expr| -> SqlResult<Option<Outputs>> {
                Ok(match e {
                    Expr::Subquery(q) => {
                        Some(self.session.query_enums(q, Some(scope), ctes)?.columns)
                    }
                    // Use `type_of` (not `of`/`enum_of`) so a `ROW(...)` containing only untyped
                    // literals still yields its field slots and gets validated/ranked against the
                    // subquery's enum columns.
                    _ => match self.type_of(e, scope, ctes) {
                        Some(EnumType {
                            of: Of::Row(row), ..
                        }) => Some(row.fields.clone()),
                        _ => None,
                    },
                })
            };
            let (l_out, r_out) = (side_outputs(left)?, side_outputs(right)?);
            let merged: Outputs = match (l_out, r_out) {
                (Some(l), Some(r)) if !l.is_empty() && !r.is_empty() && l.len() == r.len() => l
                    .into_iter()
                    .zip(r)
                    .map(|((name, lt), (_, rt))| (name, lt.or(rt)))
                    .collect(),
                // When a subquery uses `USING` / `NATURAL JOIN` bare `*`, `query_enums` returns
                // empty outputs; fall back to the `ROW(...)` side so both sides are ranked.
                (Some(l), Some(r)) if !l.is_empty() && r.is_empty() => l,
                (Some(l), Some(r)) if l.is_empty() && !r.is_empty() => r,
                (Some(l), None) if !l.is_empty() => l,
                (None, Some(r)) if !r.is_empty() => r,
                _ => Outputs::new(),
            };
            if merged.iter().any(|(_, ty)| has_labels(ty)) {
                for side in [&mut *left, &mut *right] {
                    match side {
                        Expr::Subquery(q) => {
                            self.output_constants(&mut q.body, &merged)?;
                            if has_order {
                                let t = row_of(merged.clone());
                                self.rank(side, &t);
                            }
                        }
                        Expr::Function { name, args, .. }
                            if name == ROW && !args.iter().any(is_row_star) =>
                        {
                            for (arg, (_, ty)) in args.iter_mut().zip(&merged) {
                                if let Some(ty) = ty {
                                    self.constants(arg, ty)?;
                                    if has_order {
                                        self.rank(arg, ty);
                                    }
                                }
                            }
                        }
                        other => {
                            let t = row_of(merged.clone());
                            self.constants(other, &t)?;
                            if has_order {
                                self.rank(other, &t);
                            }
                        }
                    }
                }
            }
        } else {
            for t in [of(left), of(right)].into_iter().flatten() {
                for e in [&mut *left, &mut *right] {
                    self.constants(e, &t)?;
                    if has_order {
                        self.rank(e, &t);
                    }
                }
            }
        }
        Ok(())
    }

    /// A query inside of another one. While it only is about the order, everything that does not
    /// depend on `outer` can wait until the query runs.
    fn query(
        &self,
        query: &mut Query,
        outer: Option<&EnumScope<'_>>,
        ctes: Ctes<'_>,
    ) -> SqlResult<()> {
        if matches!(self.task, Task::Order { .. }) && outer.is_none_or(EnumScope::is_empty) {
            return Ok(());
        }
        let mut nested = ctes.nested.to_vec();
        for cte in &mut query.with {
            let before = Ctes {
                nested: &nested,
                ..ctes
            };
            let outputs = (self.session).cte_enums(cte, query.recursive, outer, before)?;
            let itself = (cte.name.clone(), outputs);
            let CteBody::Query(q) = &mut cte.body else {
                nested.push(itself);
                continue;
            };
            if query.recursive {
                nested.push(itself);
                let ctes = Ctes {
                    nested: &nested,
                    ..ctes
                };
                self.query(q, outer, ctes)?;
            } else {
                self.query(q, outer, before)?;
                nested.push(itself);
            }
        }
        let ctes = Ctes {
            nested: &nested,
            ..ctes
        };
        self.body(&mut query.body, outer, ctes)?;
        if !matches!(self.task, Task::Order { .. }) {
            let columns = match &query.body {
                SetExpr::Select(sel) => {
                    (self.session).source_columns(&sel.from, &sel.joins, outer, ctes)?
                }
                _ => Vec::new(),
            };
            let scope = EnumScope { columns, outer };
            for key in &mut query.order_by {
                self.expr(&mut key.expr, &scope, ctes)?;
            }
        }
        Ok(())
    }

    fn body(
        &self,
        body: &mut SetExpr,
        outer: Option<&EnumScope<'_>>,
        ctes: Ctes<'_>,
    ) -> SqlResult<()> {
        if !matches!(self.task, Task::Order { .. }) && !matches!(body, SetExpr::Select(_)) {
            let outputs = self.session.body_enums(body, outer, ctes)?;
            self.output_constants(body, &outputs.columns)?;
        }
        self.branches(body, outer, ctes)
    }

    fn branches(
        &self,
        body: &mut SetExpr,
        outer: Option<&EnumScope<'_>>,
        ctes: Ctes<'_>,
    ) -> SqlResult<()> {
        match body {
            SetExpr::Select(sel) => {
                let columns = (self.session).source_columns(&sel.from, &sel.joins, outer, ctes)?;
                self.select(sel, &EnumScope { columns, outer }, ctes)
            }
            SetExpr::Query(query) => self.query(query, outer, ctes),
            SetExpr::Union { left, right, .. }
            | SetExpr::Intersect { left, right, .. }
            | SetExpr::Except { left, right, .. } => {
                self.branches(left, outer, ctes)?;
                self.branches(right, outer, ctes)
            }
            SetExpr::Values(rows) => {
                let columns = Vec::new();
                let scope = EnumScope { columns, outer };
                (rows.iter_mut().flatten()).try_for_each(|e| self.expr(e, &scope, ctes))
            }
        }
    }

    fn select(&self, sel: &mut SelectStmt, scope: &EnumScope<'_>, ctes: Ctes<'_>) -> SqlResult<()> {
        let sources = sel
            .from
            .iter_mut()
            .chain(sel.joins.iter_mut().map(|j| &mut j.right));
        for factor in sources {
            match factor {
                TableFactor::Subquery { query, lateral, .. } => {
                    let outer = if *lateral { Some(scope) } else { scope.outer };
                    self.query(query, outer, ctes)?;
                }
                TableFactor::Unnest {
                    exprs, col_defs, ..
                } => {
                    for e in exprs {
                        self.expr(e, scope, ctes)?;
                    }
                    match self.task {
                        Task::Find { .. } => {
                            for field in col_defs.iter() {
                                let ty = match &field.type_name {
                                    Some(name) => {
                                        self.session.type_of_cast(name, &field.data_type)?
                                    }
                                    None => self.session.enum_type(None, &field.data_type)?,
                                };
                                if let Some(ty) = ty {
                                    self.uses(|part| ty.is(part));
                                }
                            }
                        }
                        Task::DropField { of, position } => {
                            for field in col_defs.iter_mut() {
                                field.data_type = field.data_type.without_field(of, position);
                            }
                        }
                        _ => {}
                    }
                }
                TableFactor::GenerateSeries {
                    start, stop, step, ..
                } => {
                    for e in [start, stop].into_iter().chain(step) {
                        self.expr(e, scope, ctes)?;
                    }
                }
                TableFactor::Table { .. } => {}
            }
        }
        self.items(&mut sel.projection, scope, ctes)?;
        let on = sel.joins.iter_mut().filter_map(|j| j.on.as_mut());
        (sel.where_clause.iter_mut())
            .chain(&mut sel.having)
            .chain(&mut sel.distinct_on)
            .chain(on)
            .try_for_each(|e| self.expr(e, scope, ctes))?;
        sel.try_for_each_group_expr_mut(&mut |e| self.expr(e, scope, ctes))
    }

    fn items(
        &self,
        items: &mut [SelectItem],
        scope: &EnumScope<'_>,
        ctes: Ctes<'_>,
    ) -> SqlResult<()> {
        for item in items {
            if let SelectItem::Expr { expr, alias } = item {
                if alias.is_none() && matches!(self.task, Task::Order { .. }) {
                    *alias = Some(default_expr_name(expr));
                }
                self.expr(expr, scope, ctes)?;
            }
        }
        Ok(())
    }
}

/// Functions that return one of the values of their first argument.
const SAME_TYPE: &[&str] = &[
    "min",
    "max",
    "mode",
    "lag",
    "lead",
    "first_value",
    "last_value",
    "nth_value",
    "any_value",
];

/// Functions on an array and items for it. The array comes first, except in `array_prepend`.
const TAKES_ITEMS: &[&str] = &[
    "array_append",
    "array_prepend",
    "array_position",
    "array_remove",
    "array_replace",
];

/// Functions that return an array like the one they get.
const RETURNS_ARRAY: &[&str] = &[
    "array_append",
    "array_cat",
    "array_prepend",
    "array_remove",
    "array_replace",
];

/// The name of `unnest(...)` or a function in `FROM`.
fn unnested_name(factor: &TableFactor) -> &str {
    match factor {
        TableFactor::Unnest {
            exprs,
            is_call,
            without_unnest,
            ..
        } if (*is_call || *without_unnest)
            && let [Expr::Function { name, .. }] = &exprs[..] =>
        {
            base_name(name)
        }
        _ => "unnest",
    }
}

fn array_of(ty: &EnumType) -> Option<EnumType> {
    Some(EnumType {
        is_array: true,
        ..ty.clone()
    })
}

/// Whether this is `(row).*`.
fn is_all_fields(expr: &Expr) -> bool {
    matches!(expr, Expr::Field { name, .. } if name == "*")
}

/// Whether a column of a query gets its type from another branch of a `UNION`.
fn is_constant(body: &SetExpr, column: usize) -> bool {
    let is_literal = |e: &Expr| {
        matches!(
            e,
            Expr::Literal(Value::Text(_) | Value::Null) | Expr::Param(_)
        )
    };
    match body {
        SetExpr::Select(sel) => {
            let is_one = |item: &SelectItem| matches!(item, SelectItem::Expr { expr, .. } if !is_all_fields(expr));
            sel.projection.iter().take(column).all(is_one)
                && matches!(
                    sel.projection.get(column),
                    Some(SelectItem::Expr { expr, .. }) if is_literal(expr)
                )
        }
        SetExpr::Query(query) => is_constant(&query.body, column),
        SetExpr::Union { left, right, .. }
        | SetExpr::Intersect { left, right, .. }
        | SetExpr::Except { left, right, .. } => {
            is_constant(left, column) && is_constant(right, column)
        }
        SetExpr::Values(rows) => rows.iter().all(|r| r.get(column).is_some_and(is_literal)),
    }
}

/// Replace an enum value by its position, or the other way around.
fn call(function: &str, arg: Expr, ty: &EnumType) -> Expr {
    let labels = Expr::Literal(ty.labels());
    Expr::Function {
        name: function.into(),
        function_id: None,
        args: vec![arg, labels, Expr::Literal(Value::Text(ty.shown_name()))],
        distinct: false,
        over: None,
        filter: None,
        order_by: Vec::new(),
    }
}

/// The argument of a call that [`Walk`] added.
pub(crate) fn enum_call_argument(expr: &Expr) -> Option<&Expr> {
    match expr {
        Expr::Function { name, args, .. } if name == RANK || name == LABEL => args.first(),
        _ => None,
    }
}

/// Take out what [`Walk`] added.
fn remove_enum_calls(expr: &mut Expr) {
    while let Expr::Function { name, args, .. } = expr
        && (name == RANK || name == LABEL)
        && !args.is_empty()
    {
        *expr = args.swap_remove(0);
    }
    for_each_child_mut(expr, &mut remove_enum_calls);
}

/// Take a field out of the text of a row of type `ty`, or of an array of such texts.
fn drop_field_in_text(value: &mut Value, ty: &RowType, of: &CompositeSchema, position: usize) {
    if let Value::Array(items) = value {
        (items.iter_mut()).for_each(|v| drop_field_in_text(v, ty, of, position));
    }
    if (ty.is(of) || ty.contains(of))
        && let Value::Text(_) = value
        && let Ok(mut row) = cast_to_row(value, ty)
    {
        let ty = DataType::Composite(ty.clone());
        drop_field(&mut row, &ty, of, position);
        restore_type(&mut row, &ty.without_field(of, position));
        *value = Value::Text(time_zone::in_utc(|| row.to_pg_text()));
    }
}

/// The expressions of a table that are about its rows.
pub(crate) fn row_exprs(schema: &mut TableSchema) -> impl Iterator<Item = &mut Expr> {
    let generated = (schema.columns.iter_mut()).filter_map(|c| c.generated_expr.as_mut());
    let indexes = (schema.indexes.iter_mut())
        .flat_map(|i| i.expressions.iter_mut().chain(&mut i.where_clause));
    (schema.check_constraints.iter_mut())
        .chain(generated)
        .chain(indexes)
}

/// Position of `value` among the labels of its type, to sort by.
pub(super) fn label_position(t: &EnumType, value: &Value) -> Value {
    match (&t.of, value) {
        (_, Value::Array(items)) => {
            Value::Array(items.iter().map(|v| label_position(t, v)).collect())
        }
        (Of::Enum(ty), Value::Text(s)) => {
            let position = ty.variants.iter().position(|v| v == s);
            position.map_or_else(|| value.clone(), |i| Value::Int64(i as i64))
        }
        (Of::Row(own), Value::Row(row)) => {
            let types = own.fields.iter().map(|(_, ty)| ty.as_ref());
            let values = (row
                .values()
                .iter()
                .zip(types.chain(std::iter::repeat(None))))
            .map(|(value, ty)| ty.map_or_else(|| value.clone(), |t| label_position(t, value)));
            Record::record(values.collect()).into()
        }
        _ => value.clone(),
    }
}

/// Fast check: true iff any column of `table` could hold an enum or composite type.
fn table_may_have_enum(table: &TableSchema) -> bool {
    table.columns.iter().any(|col| {
        let item = match &col.data_type {
            DataType::Array(inner) => inner.as_ref(),
            dt => dt,
        };
        col.data_type.composite().is_some_and(|ty| !ty.is_record())
            || (*item == DataType::Text && col.type_display.is_some())
    })
}

impl Session {
    /// Zero-allocation fast check: returns `false` only when every source is a cached plain table
    /// or materialized CTE with no enum or composite columns.
    fn sources_may_have_enum(
        &self,
        from: &[TableFactor],
        joins: &[Join],
        ctes: Ctes<'_>,
    ) -> SqlResult<bool> {
        for factor in from.iter().chain(joins.iter().map(|j| &j.right)) {
            if let Some((sub_from, sub_joins)) = factor.as_joins() {
                if self.sources_may_have_enum(sub_from, sub_joins, ctes)? {
                    return Ok(true);
                }
                continue;
            }
            match factor {
                TableFactor::Table { schema, name, .. } => {
                    if schema.is_none() {
                        if ctes.nested.iter().any(|c| c.0.eq_ignore_ascii_case(name)) {
                            return Ok(true);
                        }
                        if let Some(cte) = ctes.done.get(&name.to_ascii_lowercase()) {
                            if cte.enums.iter().any(has_labels) {
                                return Ok(true);
                            }
                            continue;
                        }
                    }
                    let Some(t) = self.resolve_table_cached(schema.as_deref(), name)? else {
                        return Ok(true);
                    };
                    if table_may_have_enum(&t) {
                        return Ok(true);
                    }
                }
                _ => return Ok(true),
            }
        }
        Ok(false)
    }

    fn source_columns(
        &self,
        from: &[TableFactor],
        joins: &[Join],
        outer: Option<&EnumScope<'_>>,
        ctes: Ctes<'_>,
    ) -> SqlResult<Vec<SourceColumn>> {
        let mut out = Vec::new();
        for factor in from.iter().chain(joins.iter().map(|j| &j.right)) {
            self.add_source(factor, outer, ctes, &mut out)?;
        }
        Ok(out)
    }

    fn table_columns(&self, schema: &TableSchema, table: &str) -> SqlResult<Vec<SourceColumn>> {
        let mut out = Vec::with_capacity(schema.columns.len());
        for col in &schema.columns {
            out.push(SourceColumn {
                table: Some(table.into()),
                name: col.name.clone(),
                ty: self.enum_type(col.type_display.as_ref(), &col.data_type)?,
                is_tsvector: col.data_type == DataType::TsVector,
            });
        }
        Ok(out)
    }

    /// The type that a column, a field or an argument has, unless that is built in.
    pub(super) fn enum_type(
        &self,
        name: Option<&String>,
        data_type: &DataType,
    ) -> SqlResult<Option<EnumType>> {
        let (is_array, item) = match data_type {
            DataType::Array(item) => (true, &**item),
            item => (false, item),
        };
        match (data_type.composite(), name) {
            (Some(ty), _) if ty.is_record() => Ok(None),
            (Some(ty), _) => Ok(Some(EnumType {
                of: self.fields_of(ty.clone())?,
                is_array,
            })),
            (None, Some(name)) if *item == DataType::Text => {
                let found = self.find_enum(name)?;
                Ok(found.map(|ty| EnumType::of_enum(ty, is_array)))
            }
            _ => Ok(None),
        }
    }

    fn fields_of(&self, ty: RowType) -> SqlResult<Of> {
        let fields = (ty.fields().iter())
            .map(|f| {
                let ty = self.enum_type(f.type_name.as_ref(), &f.data_type)?;
                Ok((f.name.clone(), ty))
            })
            .collect::<SqlResult<_>>()?;
        Ok(Of::Row(Arc::new(Fields {
            ty: Some(ty),
            fields,
        })))
    }

    /// The type that a cast names.
    pub(super) fn type_named(&self, name: &str, is_array: bool) -> SqlResult<Option<EnumType>> {
        if let Some(ty) = self.find_enum(name)? {
            return Ok(Some(EnumType::of_enum(ty, is_array)));
        }
        let Some(ty) = self.find_composite(name)? else {
            return Ok(None);
        };
        let of = self.fields_of(ty)?;
        Ok(Some(EnumType { of, is_array }))
    }

    /// Resolve an enum or composite cast strictly by `search_path` (unlike [`Self::find_enum`],
    /// which checks `public` first for stored column metadata).
    pub(super) fn cast_enum_type(&self, name: &str, is_array: bool) -> SqlResult<Option<EnumType>> {
        let (schema, base) = match name.split_once('.') {
            Some((schema, base)) => (Some(schema), base),
            None => (None, name),
        };
        if let Some(ty) = self.lookup_enum(schema, base)? {
            return Ok(Some(EnumType::of_enum(ty, is_array)));
        }
        let Some(ty) = self.find_composite(name)? else {
            return Ok(None);
        };
        let of = self.fields_of(ty)?;
        Ok(Some(EnumType { of, is_array }))
    }

    fn type_of_cast(&self, name: &str, data_type: &DataType) -> SqlResult<Option<EnumType>> {
        // The name could mean another one by now, depending on the search path.
        match data_type.composite() {
            Some(_) => self.enum_type(None, data_type),
            None => self.type_named(name, matches!(data_type, DataType::Array(_))),
        }
    }

    /// The catalog keys of all types that an expression casts to.
    pub(super) fn add_cast_types(&self, expr: &Expr, out: &mut Vec<Vec<u8>>) -> SqlResult<()> {
        if let Expr::Cast {
            type_name: Some(name),
            data_type,
            ..
        } = expr
            && let Some(ty) = self.type_of_cast(name, data_type)?
        {
            ty.add_keys(out);
        }
        let mut res = Ok(());
        for_each_child(expr, &mut |e| {
            if res.is_ok() {
                res = self.add_cast_types(e, out);
            }
        });
        res
    }

    /// The types of each column of a table, or nothing if there is no enum in them.
    pub(super) fn enums_of_table(&self, table: &TableSchema) -> SqlResult<Vec<Option<EnumType>>> {
        let columns = self.table_columns(table, &table.name)?;
        let enums: Vec<_> = columns.into_iter().map(|c| c.ty).collect();
        Ok(match enums.iter().any(has_labels) {
            true => enums,
            false => Vec::new(),
        })
    }

    fn add_source(
        &self,
        factor: &TableFactor,
        outer: Option<&EnumScope<'_>>,
        ctes: Ctes<'_>,
        out: &mut Vec<SourceColumn>,
    ) -> SqlResult<()> {
        if let Some((from, joins)) = factor.as_joins() {
            out.extend(self.source_columns(from, joins, outer, ctes)?);
            return Ok(());
        }
        // What is to the left of it.
        let scope = EnumScope {
            columns: std::mem::take(out),
            outer,
        };
        let found = match factor {
            TableFactor::Subquery { query, lateral, .. } => {
                let outer = if *lateral { Some(&scope) } else { outer };
                self.query_enums(query, outer, ctes)
            }
            TableFactor::Unnest { .. } => self.unnested_enums(factor, &scope, ctes),
            _ => Ok(QueryOutputs::default()),
        };
        *out = scope.columns;
        let found = found?;
        let mut add = |mut qo: QueryOutputs, table: Option<&String>, names: &[String]| {
            let names = if qo.columns.is_empty() { &[] } else { names };
            if qo.columns.is_empty() {
                qo.columns.push((UNKNOWN.into(), None));
            }
            let tsvectors = qo.tsvectors;
            out.extend(
                (qo.columns.into_iter().enumerate()).map(|(i, (name, ty))| SourceColumn {
                    table: table.cloned(),
                    name: names.get(i).cloned().unwrap_or(name),
                    ty,
                    is_tsvector: tsvectors.get(i).copied().unwrap_or(false),
                }),
            );
        };
        match factor {
            TableFactor::Subquery {
                alias, col_aliases, ..
            } => add(found, alias.as_ref(), col_aliases),
            TableFactor::Table {
                schema,
                name,
                alias,
                ..
            } => {
                let qualifier = alias.as_ref().unwrap_or(name);
                if schema.is_none() {
                    let nested =
                        (ctes.nested.iter().rev()).find(|c| c.0.eq_ignore_ascii_case(name));
                    if let Some((_, outputs)) = nested {
                        add(outputs.clone(), Some(qualifier), &[]);
                        return Ok(());
                    }
                    if let Some(cte) = ctes.done.get(&name.to_ascii_lowercase()) {
                        let mut qo = QueryOutputs::default();
                        for (i, c) in cte.columns.iter().enumerate() {
                            qo.columns
                                .push((c.name.clone(), cte.enums.get(i).cloned().flatten()));
                            if c.data_type == DataType::TsVector {
                                qo.set_tsvector(i);
                            }
                        }
                        add(qo, Some(qualifier), &[]);
                        return Ok(());
                    }
                }
                if let Some(t) = self.resolve_table_cached(schema.as_deref(), name)? {
                    out.extend(self.table_columns(&t, qualifier)?);
                    return Ok(());
                }
                struct EnumsOfViewsGuard<'a, T>(&'a RefCell<Option<T>>, bool);
                impl<T> Drop for EnumsOfViewsGuard<'_, T> {
                    fn drop(&mut self) {
                        if self.1 {
                            self.0.take();
                        }
                    }
                }
                let is_first = self.enums_of_views.borrow().is_none();
                if is_first {
                    self.enums_of_views.replace(Some(HashMap::new()));
                }
                let _enums_guard = EnumsOfViewsGuard(&self.enums_of_views, is_first);
                let columns = self.view_enums(schema.as_deref(), name);
                drop(_enums_guard);
                add(columns?, Some(qualifier), &[]);
            }
            TableFactor::Unnest {
                alias, col_aliases, ..
            } => {
                let table = alias
                    .clone()
                    .unwrap_or_else(|| unnested_name(factor).into());
                add(found, Some(&table), col_aliases);
            }
            TableFactor::GenerateSeries { alias, column, .. } => {
                let (table, name) = series_name(alias, column);
                add(
                    QueryOutputs::from_columns(vec![(name, None)]),
                    table.as_ref(),
                    &[],
                );
            }
        }
        Ok(())
    }

    /// The columns that `unnest(...)` or a function has in `FROM`.
    fn unnested_enums(
        &self,
        factor: &TableFactor,
        scope: &EnumScope<'_>,
        ctes: Ctes<'_>,
    ) -> SqlResult<QueryOutputs> {
        let TableFactor::Unnest {
            exprs,
            is_call,
            without_unnest,
            with_ordinality,
            alias,
            col_aliases,
            col_defs,
            ..
        } = factor
        else {
            return Ok(QueryOutputs::default());
        };
        let table = alias.as_deref().unwrap_or_else(|| unnested_name(factor));
        let walk = Walk {
            session: self,
            task: ORDER,
        };
        let mut columns = Vec::new();
        let mut tsvectors = Vec::new();
        if !col_defs.is_empty() {
            for (i, field) in col_defs.iter().enumerate() {
                let ty = match &field.type_name {
                    Some(tn) => self.type_of_cast(tn, &field.data_type)?,
                    None => self.enum_type(None, &field.data_type)?,
                };
                columns.push((field.name.clone(), ty));
                if field.data_type == DataType::TsVector {
                    if tsvectors.len() <= i {
                        tsvectors.resize(i + 1, false);
                    }
                    tsvectors[i] = true;
                }
            }
        } else {
            match &exprs[..] {
                [
                    Expr::Function {
                        name,
                        args,
                        function_id,
                        ..
                    },
                ] if *is_call => {
                    let of = |e: &Expr| walk.type_of(e, scope, ctes);
                    columns = self.outputs_of_call(name, *function_id, args, &of, table)?;
                    if columns.is_empty() {
                        return Ok(QueryOutputs::default());
                    }
                }
                [Expr::Function { name, args, .. }]
                    if *without_unnest && srf::is_builtin_srf(name) =>
                {
                    if srf::is_populate_record_srf(name)
                        && let Some(base) = args.first()
                    {
                        if let Some(EnumType {
                            of: Of::Row(row), ..
                        }) = walk.type_of(base, scope, ctes)
                        {
                            columns.extend(row.fields.iter().cloned());
                        } else if let Ok(fields) =
                            self.resolve_populate_record_fields(name, base, None)
                        {
                            for field in fields {
                                let ty = match &field.type_name {
                                    Some(tn) => self.type_of_cast(tn, &field.data_type)?,
                                    None => self.enum_type(None, &field.data_type)?,
                                };
                                columns.push((field.name, ty));
                            }
                        }
                    } else {
                        let (names, _) = srf::builtin_srf_columns(name, alias, col_aliases, false);
                        columns.extend(names.into_iter().map(|(_, name)| (name, None)));
                    }
                }
                exprs => {
                    let out_name = srf::builtin_unnest_out_name(exprs, *without_unnest);
                    for e in exprs {
                        if !*without_unnest && walk.is_tsvector_expr(e, scope, ctes) {
                            columns.push(("lexeme".into(), None));
                            columns.push(("positions".into(), None));
                            columns.push(("weights".into(), None));
                            continue;
                        }
                        let ty = walk.type_of(e, scope, ctes).and_then(|t| t.element());
                        match ty {
                            // Such a row becomes several columns.
                            Some(EnumType {
                                of: Of::Row(row), ..
                            }) => columns.extend(row.fields.iter().cloned()),
                            ty => {
                                let col_name = out_name.unwrap_or(table).to_string();
                                let idx = columns.len();
                                columns.push((col_name, ty));
                                if *without_unnest && walk.is_tsvector_expr(e, scope, ctes) {
                                    if tsvectors.len() <= idx {
                                        tsvectors.resize(idx + 1, false);
                                    }
                                    tsvectors[idx] = true;
                                }
                            }
                        }
                    }
                }
            }
        }
        if *with_ordinality {
            columns.push(("ordinality".into(), None));
        }
        Ok(QueryOutputs { columns, tsvectors })
    }

    /// The columns of a table or view, by their names.
    pub(super) fn outputs_of_relation(&self, schema: &str, name: &str) -> SqlResult<Outputs> {
        match self.resolve_table_cached(Some(schema), name)? {
            Some(table) => {
                let columns = self.table_columns(&table, name)?.into_iter();
                Ok(columns.map(|c| (c.name, c.ty)).collect())
            }
            None => Ok(self.view_enums(Some(schema), name)?.columns),
        }
    }

    /// `query_enums` for a view, or nothing if there is no such view.
    fn view_enums(&self, schema: Option<&str>, name: &str) -> SqlResult<QueryOutputs> {
        let depth = self.view_depth.get();
        if depth >= MAX_VIEW_DEPTH {
            return Ok(QueryOutputs::default());
        }
        let key = (
            schema.map(str::to_ascii_lowercase),
            name.to_ascii_lowercase(),
            depth,
        );
        let known = |views: &EnumsOfViews| views.get(&key).cloned();
        if let Some(columns) = self.enums_of_views.borrow().as_ref().and_then(known) {
            return Ok(columns);
        }
        if self.check_stack().is_err() {
            return Err(view_too_deep(name));
        }
        self.interrupt.check()?;
        let view = self.with_view(|v| {
            for s in self.schemas_of(schema) {
                if let Some(found) = load_view_in_schema(v, &s, name)? {
                    return Ok(Some(found));
                }
            }
            Ok(None)
        })?;
        let Some(view) = view else {
            return Ok(QueryOutputs::default());
        };
        let _depth = CellGuard::set(&self.view_depth, depth + 1);
        let res = self.query_enums(&view.query, None, (&CteMap::new()).into());
        drop(_depth);
        let columns = res?;
        if let Some(views) = &mut *self.enums_of_views.borrow_mut() {
            views.insert(key, columns.clone());
        }
        Ok(columns)
    }

    fn query_enums(
        &self,
        query: &Query,
        outer: Option<&EnumScope<'_>>,
        ctes: Ctes<'_>,
    ) -> SqlResult<QueryOutputs> {
        if query.with.is_empty() {
            return self.body_enums(&query.body, outer, ctes);
        }
        let nested = self.with_enums(query, outer, ctes)?;
        let ctes = Ctes {
            nested: &nested,
            ..ctes
        };
        self.body_enums(&query.body, outer, ctes)
    }

    /// The `WITH` queries that the body of a query can refer to.
    fn with_enums(
        &self,
        query: &Query,
        outer: Option<&EnumScope<'_>>,
        ctes: Ctes<'_>,
    ) -> SqlResult<Vec<(String, QueryOutputs)>> {
        let mut nested = ctes.nested.to_vec();
        for cte in &query.with {
            let ctes = Ctes {
                nested: &nested,
                ..ctes
            };
            let outputs = self.cte_enums(cte, query.recursive, outer, ctes)?;
            nested.push((cte.name.clone(), outputs));
        }
        Ok(nested)
    }

    fn cte_enums(
        &self,
        cte: &Cte,
        recursive: bool,
        outer: Option<&EnumScope<'_>>,
        ctes: Ctes<'_>,
    ) -> SqlResult<QueryOutputs> {
        let CteBody::Query(query) = &cte.body else {
            return Ok(QueryOutputs::default());
        };
        let mut outputs = match &query.body {
            // The first part alone tells the types.
            SetExpr::Union { left, right, .. }
                if recursive && set_expr_references_table(right, &cte.name) =>
            {
                let nested = self.with_enums(query, outer, ctes)?;
                let ctes = Ctes {
                    nested: &nested,
                    ..ctes
                };
                self.body_enums(left, outer, ctes)?
            }
            _ => self.query_enums(query, outer, ctes)?,
        };
        for ((column, _), name) in outputs.columns.iter_mut().zip(&cte.columns) {
            column.clone_from(name);
        }
        Ok(outputs)
    }

    /// The enums of the columns of a `WITH` query that ran.
    pub(super) fn enums_of_cte(
        &self,
        cte: &Cte,
        recursive: bool,
        ctes: &CteMap,
    ) -> SqlResult<Vec<Option<EnumType>>> {
        let outputs = self.cte_enums(cte, recursive, None, ctes.into())?;
        Ok(outputs.columns.into_iter().map(|(_, ty)| ty).collect())
    }

    fn body_enums(
        &self,
        body: &SetExpr,
        outer: Option<&EnumScope<'_>>,
        ctes: Ctes<'_>,
    ) -> SqlResult<QueryOutputs> {
        match body {
            SetExpr::Select(sel) => self.select_enums(sel, outer, ctes),
            SetExpr::Query(q) => self.query_enums(q, outer, ctes),
            SetExpr::Union { left, right, .. }
            | SetExpr::Intersect { left, right, .. }
            | SetExpr::Except { left, right, .. } => {
                let mut l = self.body_enums(left, outer, ctes)?;
                let r = self.body_enums(right, outer, ctes)?;
                for (i, ((_, ty), (_, other))) in l.columns.iter_mut().zip(r.columns).enumerate() {
                    if r.tsvectors.get(i).copied().unwrap_or(false) {
                        if l.tsvectors.len() <= i {
                            l.tsvectors.resize(i + 1, false);
                        }
                        l.tsvectors[i] = true;
                    }
                    if ty.is_some() && is_constant(right, i) {
                        continue;
                    }
                    if other.is_some() && is_constant(left, i) {
                        *ty = other;
                    } else if !matches!((&ty, &other), (Some(a), Some(b)) if a.is_same(b)) {
                        *ty = None;
                    }
                }
                Ok(l)
            }
            SetExpr::Values(rows) => {
                let scope = EnumScope {
                    columns: Vec::new(),
                    outer,
                };
                let walk = Walk {
                    session: self,
                    task: ORDER,
                };
                let width = rows.first().map_or(0, Vec::len);
                let mut qo = QueryOutputs::default();
                for i in 0..width {
                    let ty = rows
                        .iter()
                        .filter_map(|row| row.get(i))
                        .find_map(|e| walk.type_of(e, &scope, ctes));
                    if rows
                        .iter()
                        .filter_map(|row| row.get(i))
                        .any(|e| walk.is_tsvector_expr(e, &scope, ctes))
                    {
                        qo.set_tsvector(i);
                    }
                    qo.columns.push((format!("column{}", i + 1), ty));
                }
                Ok(qo)
            }
        }
    }

    fn select_enums(
        &self,
        sel: &SelectStmt,
        outer: Option<&EnumScope<'_>>,
        ctes: Ctes<'_>,
    ) -> SqlResult<QueryOutputs> {
        let scope = EnumScope {
            columns: self.source_columns(&sel.from, &sel.joins, outer, ctes)?,
            outer,
        };
        let walk = Walk {
            session: self,
            task: ORDER,
        };
        let mut qo = QueryOutputs::default();
        for item in &sel.projection {
            let row = match item {
                // These columns come out in a different order (including parenthesized joins).
                SelectItem::Wildcard if has_any_using(&sel.from, &sel.joins) => None,
                SelectItem::Wildcard => {
                    for c in &scope.columns {
                        let idx = qo.columns.len();
                        qo.columns.push((c.name.clone(), c.ty.clone()));
                        if c.is_tsvector {
                            qo.set_tsvector(idx);
                        }
                    }
                    continue;
                }
                SelectItem::QualifiedWildcard(table) => {
                    let matched: Vec<_> = scope
                        .columns
                        .iter()
                        .filter(|c| {
                            c.table
                                .as_ref()
                                .is_some_and(|q| q.eq_ignore_ascii_case(table))
                        })
                        .collect();
                    if !matched.is_empty() {
                        if matched.iter().any(|c| c.name == UNKNOWN) {
                            return Ok(QueryOutputs::default());
                        }
                        for c in matched {
                            let idx = qo.columns.len();
                            qo.columns.push((c.name.clone(), c.ty.clone()));
                            if c.is_tsvector {
                                qo.set_tsvector(idx);
                            }
                        }
                        continue;
                    }
                    scope.row(table)
                }
                SelectItem::Expr {
                    expr: Expr::Field { expr, name },
                    ..
                } if name == "*" => walk.type_of(expr, &scope, ctes),
                SelectItem::Expr { expr, alias } => {
                    let name = alias.clone().unwrap_or_else(|| default_expr_name(expr));
                    let idx = qo.columns.len();
                    qo.columns.push((name, walk.type_of(expr, &scope, ctes)));
                    if walk.is_tsvector_expr(expr, &scope, ctes) {
                        qo.set_tsvector(idx);
                    }
                    continue;
                }
            };
            match row {
                Some(EnumType {
                    of: Of::Row(row),
                    is_array: false,
                }) => qo.columns.extend(row.fields.iter().cloned()),
                _ => return Ok(QueryOutputs::default()),
            }
        }
        Ok(match qo.columns.iter().any(|(name, _)| name == UNKNOWN) {
            true => QueryOutputs::default(),
            false => qo,
        })
    }

    /// The enums among the sort keys of a query.
    pub(super) fn enum_sort_keys(
        &self,
        query: &Query,
        plan: &OutputPlan,
        ctes: &CteMap,
    ) -> SqlResult<Vec<Option<EnumType>>> {
        let ctes = Ctes::from(ctes);
        if plan.sort.is_empty() {
            return Ok(Vec::new());
        }
        let columns = match &query.body {
            SetExpr::Select(sel) => {
                if !self.sources_may_have_enum(&sel.from, &sel.joins, ctes)?
                    && !select_names_type(sel)
                    && !query.order_by.iter().any(|o| names_type(&o.expr))
                {
                    return Ok(Vec::new());
                }
                let columns = self.source_columns(&sel.from, &sel.joins, None, ctes)?;
                if columns.iter().all(|c| !has_labels(&c.ty))
                    && !select_names_type(sel)
                    && !query.order_by.iter().any(|o| names_type(&o.expr))
                {
                    return Ok(Vec::new());
                }
                columns
            }
            _ => Vec::new(),
        };
        let scope = EnumScope {
            columns,
            outer: None,
        };
        let outputs = self.body_enums(&query.body, None, ctes)?.columns;
        let walk = Walk {
            session: self,
            task: ORDER,
        };
        let keys = plan.sort.iter().zip(&query.order_by).map(|(key, ob)| {
            let output = |found: Option<&(String, Option<EnumType>)>| found?.1.clone();
            match (key, &ob.expr) {
                (SortKey::Column(i), _) => output(outputs.get(*i)),
                (SortKey::Hidden(i), _) => walk.enum_of(plan.hidden.get(*i)?, &scope, ctes),
                (SortKey::Expr, Expr::Identifier(name)) => {
                    output((outputs.iter()).find(|(n, _)| n.eq_ignore_ascii_case(name)))
                }
                _ => None,
            }
        });
        let keys: Vec<_> = keys.map(|k| k.filter(EnumType::has_labels)).collect();
        Ok(match keys.iter().any(Option::is_some) {
            true => keys,
            false => Vec::new(),
        })
    }

    /// `sel` with the order of enums spelled out, if it uses any.
    pub(super) fn with_enum_order<'s>(
        &self,
        sel: &'s SelectStmt,
        params: &[Value],
        ctes: &CteMap,
    ) -> SqlResult<Cow<'s, SelectStmt>> {
        let ctes = Ctes::from(ctes);
        if !self.sources_may_have_enum(&sel.from, &sel.joins, ctes)? && !select_names_type(sel) {
            return Ok(Cow::Borrowed(sel));
        }
        let scope = EnumScope {
            columns: self.source_columns(&sel.from, &sel.joins, None, ctes)?,
            outer: None,
        };
        if scope.is_empty() && !select_names_type(sel) {
            return Ok(Cow::Borrowed(sel));
        }
        let mut sel = sel.clone();
        let walk = Walk {
            session: self,
            task: Task::Order {
                params,
                checks: true,
            },
        };
        walk.select(&mut sel, &scope, ctes)?;
        Ok(Cow::Owned(sel))
    }

    /// The same for the parts of an `INSERT`, `UPDATE` or `DELETE`. `tables` are the names that
    /// `schema` goes by.
    pub(super) fn dml_with_enum_order<'e, T: DmlPart + ?Sized>(
        &self,
        part: &'e T,
        schema: &TableSchema,
        tables: &[&str],
        (from, joins): (&[TableFactor], &[Join]),
        params: &[Value],
        ctes: &CteMap,
    ) -> SqlResult<Cow<'e, T>> {
        let ctes = Ctes::from(ctes);
        let mut columns = Vec::new();
        for table in tables {
            columns.extend(self.table_columns(schema, table)?);
        }
        columns.extend(self.source_columns(from, joins, None, ctes)?);
        let scope = EnumScope {
            columns,
            outer: None,
        };
        if scope.is_empty() && !T::exprs(part).into_iter().any(names_type) {
            return Ok(Cow::Borrowed(part));
        }
        let mut part = part.to_owned();
        let walk = Walk {
            session: self,
            task: Task::Order {
                params,
                checks: true,
            },
        };
        T::walk(&mut part, &mut |e| walk.expr(e, &scope, ctes))?;
        Ok(Cow::Owned(part))
    }

    /// The same for the `WHEN` of a trigger of a table.
    pub(super) fn trigger_condition_with_enum_order<'e>(
        &self,
        condition: &'e Expr,
        table: &TableSchema,
    ) -> SqlResult<Cow<'e, Expr>> {
        let sources = (&[][..], &[][..]);
        let none = CteMap::new();
        self.dml_with_enum_order(condition, table, &["old", "new"], sources, &[], &none)
    }

    // ---- Expressions in the catalog ----

    /// Spell out the order of enums in the constraints, indexes and generated columns of a table,
    /// as those are evaluated without a session.
    pub(super) fn order_enums_in(&self, schema: &mut TableSchema) -> SqlResult<()> {
        // Older versions could leave a label behind that is gone, which is no reason to fail now.
        let order = Task::Order {
            params: &[],
            checks: false,
        };
        let of_table = schema.clone();
        row_exprs(schema).try_for_each(|e| self.walk_row_expr(&of_table, e, order))
    }

    /// The same for an expression that is not part of `schema` yet.
    pub(super) fn order_enums(&self, schema: &TableSchema, expr: &mut Expr) -> SqlResult<()> {
        self.qualify_types(expr)?;
        self.walk_row_expr(schema, expr, ORDER)
    }

    pub(super) fn walk_row_expr(
        &self,
        schema: &TableSchema,
        expr: &mut Expr,
        task: Task<'_>,
    ) -> SqlResult<()> {
        let scope = EnumScope {
            columns: self.table_columns(schema, &schema.name)?,
            outer: None,
        };
        let walk = Walk {
            session: self,
            task,
        };
        // Around them, constants do not look like those of an enum.
        remove_enum_calls(expr);
        walk.expr(expr, &scope, (&CteMap::new()).into())
    }

    /// Check the constants in what gives a column of an enum type its value.
    pub(super) fn check_enum_value(&self, col: &mut ColumnDef) -> SqlResult<()> {
        self.walk_values(col, ORDER)
    }

    pub(super) fn walk_values(&self, col: &mut ColumnDef, task: Task<'_>) -> SqlResult<()> {
        let walk = Walk {
            session: self,
            task,
        };
        let scope = EnumScope {
            columns: Vec::new(),
            outer: None,
        };
        let ty = self.enum_type(col.type_display.as_ref(), &col.data_type)?;
        for e in col.default_expr.iter_mut().chain(&mut col.generated_expr) {
            if let Some(ty) = &ty {
                walk.assigned(e, ty)?;
            }
        }
        if let Some(default) = &mut col.default_expr {
            walk.expr(default, &scope, (&CteMap::new()).into())?;
            if matches!(task, Task::Order { .. }) {
                remove_enum_calls(default);
            }
        }
        Ok(())
    }

    /// Do something in all expressions that the definition of a table has.
    pub(super) fn walk_table(&self, schema: &mut TableSchema, task: Task<'_>) -> SqlResult<()> {
        let of_table = schema.clone();
        for e in row_exprs(schema) {
            self.walk_row_expr(&of_table, e, task)?;
        }
        for condition in schema.triggers.iter_mut().flat_map(|t| &mut t.condition) {
            self.walk_condition(&of_table, condition, task)?;
        }
        (schema.columns.iter_mut()).try_for_each(|c| self.walk_values(c, task))
    }

    /// The same for the `WHEN` of a trigger of `table`.
    pub(super) fn walk_condition(
        &self,
        table: &TableSchema,
        condition: &mut Expr,
        task: Task<'_>,
    ) -> SqlResult<()> {
        let mut columns = self.table_columns(table, "old")?;
        columns.extend(self.table_columns(table, "new")?);
        let scope = EnumScope {
            columns,
            outer: None,
        };
        let walk = Walk {
            session: self,
            task,
        };
        walk.expr(condition, &scope, (&CteMap::new()).into())
    }

    /// The same for the query of a view.
    pub(super) fn walk_query(&self, query: &mut Query, task: Task<'_>) -> SqlResult<()> {
        let walk = Walk {
            session: self,
            task,
        };
        walk.query(query, None, (&CteMap::new()).into())
    }

    /// The same for the defaults of the arguments of a function.
    pub(super) fn walk_function(&self, f: &mut FunctionSchema, task: Task<'_>) -> SqlResult<()> {
        let walk = Walk {
            session: self,
            task,
        };
        let scope = EnumScope {
            columns: Vec::new(),
            outer: None,
        };
        for arg in &mut f.args {
            if let Some(default) = &mut arg.default {
                if let Some(ty) = self.enum_type(arg.ty.name.as_ref(), &arg.ty.data_type)? {
                    walk.assigned(default, &ty)?;
                }
                walk.expr(default, &scope, (&CteMap::new()).into())?;
            }
        }
        Ok(())
    }

    /// Write out the full names of the types that an expression casts to, and what composite types are.
    pub(super) fn qualify_types(&self, expr: &mut Expr) -> SqlResult<()> {
        self.qualify_type(expr)?;
        let mut res = Ok(());
        for_each_child_mut(expr, &mut |e| {
            if res.is_ok() {
                res = self.qualify_types(e);
            }
        });
        res
    }

    /// The same for `expr` alone. Returns the type if it is a cast to an enum or composite type.
    pub(super) fn qualify_type(&self, expr: &mut Expr) -> SqlResult<Option<EnumType>> {
        let Expr::Cast {
            type_name: Some(name),
            data_type,
            is_domain,
            ..
        } = expr
        else {
            return Ok(None);
        };
        // Preserve already-resolved domain casts (especially domains over composite types, whose
        // `data_type` is `DataType::Composite` and must not be overwritten with the base type name).
        if *is_domain {
            if let Some(dom) = self.find_domain(name)? {
                let is_array = matches!(data_type, DataType::Array(_))
                    && !matches!(dom.base_type, DataType::Array(_));
                *name = dom.column_type_name();
                *data_type = if is_array {
                    DataType::Array(Box::new(dom.base_type))
                } else {
                    dom.base_type
                };
            }
            return Ok(None);
        }
        let ty = self.type_of_cast(name, data_type)?;
        if let Some(ty) = &ty {
            if let Some(full) = ty.type_name() {
                *name = full;
            }
            if let Some(row) = ty.row_type() {
                // Expressions in the catalog run without a session that could look it up.
                *data_type = composite_type(row.clone(), ty.is_array);
            }
        } else if let Some(dom) = self.find_domain_in_search_path(name)? {
            let is_array = matches!(data_type, DataType::Array(_))
                && !matches!(dom.base_type, DataType::Array(_));
            *name = dom.column_type_name();
            *data_type = if is_array {
                DataType::Array(Box::new(dom.base_type))
            } else {
                dom.base_type
            };
            *is_domain = true;
        }
        Ok(ty)
    }

    /// Resolve a user-written cast type name strictly by `search_path`, checking enum, domain, and
    /// composite within each schema before advancing to the next schema in `search_path`.
    fn resolve_cast_in_search_path(&self, name: &str) -> SqlResult<Option<ResolvedCastType>> {
        let (schema, base) = match name.split_once('.') {
            Some((schema, base)) => (Some(schema), base),
            None => (None, name),
        };
        self.with_view(|v| {
            for s in self.schemas_of(schema) {
                if let Some(found) = load_enum_in_schema(v, &s, base)? {
                    return Ok(Some(ResolvedCastType::Enum(found)));
                }
                if let Some(found) = load_domain(v, &s, base)? {
                    return Ok(Some(ResolvedCastType::Domain(Box::new(found))));
                }
                if let Some(found) = load_composite(v, &s, base)? {
                    return Ok(Some(ResolvedCastType::Composite(found)));
                }
            }
            Ok(None)
        })
    }

    /// Resolve a table or view row type strictly by `search_path`, returning both its
    /// schema-qualified `"schema.name"` and its `RowType`.
    fn resolve_relation_row_type(&self, name: &str) -> SqlResult<Option<(String, RowType)>> {
        let (schema, base) = match name.split_once('.') {
            Some((s, b)) => (Some(s), b),
            None => (None, name),
        };
        for s in self.schemas_of(schema) {
            if let Some(table) = self.resolve_table_cached(Some(&s), base)? {
                let fields: Vec<crate::composite::RowField> = table
                    .columns
                    .iter()
                    .map(crate::composite::RowField::from)
                    .collect();
                return Ok(Some((
                    format!("{}.{}", table.schema, table.name),
                    RowType::of_fields(fields),
                )));
            }
            let view = self.with_view(|v| load_view_in_schema(v, &s, base))?;
            if let Some(view) = view
                && let Some(cols) = self.columns_of_relation(Some(&view.schema), &view.name)?
            {
                let fields: Vec<crate::composite::RowField> =
                    cols.iter().map(crate::composite::RowField::from).collect();
                return Ok(Some((
                    format!("{}.{}", view.schema, view.name),
                    RowType::of_fields(fields),
                )));
            }
        }
        Ok(None)
    }

    /// Resolve cast type names in a query or DML expression strictly by `search_path`, checking
    /// enum, domain, and composite within each schema before advancing to the next schema.
    ///
    /// Resolved casts are written as explicit `"schema.name"` (including `"public."`) so
    /// partial-index matching can distinguish a resolved `public` enum from an unresolved
    /// unqualified cast when `public` is absent from `search_path`.
    /// When `strict` is true, unresolved cast types fail with `42704`.
    pub(super) fn qualify_query_types(&self, expr: &mut Expr, strict: bool) -> SqlResult<()> {
        if let Expr::Cast {
            type_name: Some(name),
            data_type,
            is_domain,
            ..
        } = expr
        {
            let is_array = matches!(data_type, DataType::Array(_));
            if data_type.composite().is_none() {
                match self.resolve_cast_in_search_path(name)? {
                    Some(ResolvedCastType::Enum(ty)) => {
                        *name = format!("{}.{}", ty.schema, ty.name);
                        *is_domain = false;
                    }
                    Some(ResolvedCastType::Domain(dom)) => {
                        let is_domain_array =
                            is_array && !matches!(dom.base_type, DataType::Array(_));
                        *name = format!("{}.{}", dom.schema, dom.name);
                        *data_type = if is_domain_array {
                            DataType::Array(Box::new(dom.base_type))
                        } else {
                            dom.base_type
                        };
                        *is_domain = true;
                    }
                    Some(ResolvedCastType::Composite(comp)) => {
                        *name = format!("{}.{}", comp.schema, comp.name);
                        *data_type = composite_type(RowType::named(comp), is_array);
                        *is_domain = false;
                    }
                    None => {
                        if let Some((full_name, row)) = self.resolve_relation_row_type(name)? {
                            *name = full_name;
                            *data_type = composite_type(row, is_array);
                            *is_domain = false;
                        } else if is_builtin_named_cast(name) {
                            *name = "pg_catalog.jsonpath".into();
                        } else if strict {
                            return Err(super::composites::undefined_type(name));
                        }
                    }
                }
            } else if !name.contains('.') {
                if *is_domain {
                    if let Some(dom) = self.find_domain_in_search_path(name)? {
                        *name = format!("{}.{}", dom.schema, dom.name);
                    }
                } else if let Some(comp) = data_type.composite().and_then(RowType::schema) {
                    *name = format!("{}.{}", comp.schema, comp.name);
                } else if let Some((full_name, _)) = self.resolve_relation_row_type(name)? {
                    *name = full_name;
                }
            }
        }
        let mut res = Ok(());
        for_each_child_mut(expr, &mut |e| {
            if res.is_ok() {
                res = self.qualify_query_types(e, strict);
            }
        });
        res
    }
}

fn is_builtin_named_cast(name: &str) -> bool {
    let base = name
        .split_once('.')
        .filter(|(s, _)| s.eq_ignore_ascii_case("pg_catalog"))
        .map_or(name, |(_, b)| b);
    base.trim_end_matches("[]").eq_ignore_ascii_case("jsonpath")
}

enum ResolvedCastType {
    Enum(EnumSchema),
    Domain(Box<DomainSchema>),
    Composite(CompositeSchema),
}

/// A part of a data-modifying statement that has expressions in it.
pub(super) trait DmlPart: ToOwned {
    fn exprs(part: &Self) -> Vec<&Expr>;

    fn walk(part: &mut Self::Owned, f: &mut dyn FnMut(&mut Expr) -> SqlResult<()>)
    -> SqlResult<()>;
}

impl DmlPart for Expr {
    fn exprs(part: &Self) -> Vec<&Expr> {
        vec![part]
    }

    fn walk(part: &mut Self, f: &mut dyn FnMut(&mut Expr) -> SqlResult<()>) -> SqlResult<()> {
        f(part)
    }
}

/// The assignments of `SET`.
impl DmlPart for [(String, Expr)] {
    fn exprs(part: &Self) -> Vec<&Expr> {
        part.iter().map(|(_, e)| e).collect()
    }

    fn walk(
        part: &mut Vec<(String, Expr)>,
        f: &mut dyn FnMut(&mut Expr) -> SqlResult<()>,
    ) -> SqlResult<()> {
        part.iter_mut().try_for_each(|(_, e)| f(e))
    }
}

/// `RETURNING`.
impl DmlPart for [SelectItem] {
    fn exprs(part: &Self) -> Vec<&Expr> {
        (part.iter())
            .filter_map(|item| match item {
                SelectItem::Expr { expr, .. } => Some(expr),
                _ => None,
            })
            .collect()
    }

    fn walk(
        part: &mut Vec<SelectItem>,
        f: &mut dyn FnMut(&mut Expr) -> SqlResult<()>,
    ) -> SqlResult<()> {
        for item in part {
            if let SelectItem::Expr { expr, alias } = item {
                if alias.is_none() {
                    *alias = Some(default_expr_name(expr));
                }
                f(expr)?;
            }
        }
        Ok(())
    }
}
