//! Runs a function statement by statement.

use std::borrow::Cow;
use std::collections::{BTreeSet, HashMap};
use std::ops::{ControlFlow, Deref};
use std::rc::Rc;
use std::sync::Arc;

use serde::{Deserialize, Serialize};

use super::ast::*;
use super::bind::{
    Bound, LateBinding, Named, Plan, Reference, Scope, Scopes, Sql, SqlKind, sql_text,
};
use super::conditions::{intern_state, is_state, state_of};
use super::host::{Budget, Notice, Params, PlPgSqlHost};
use super::lexer::tokenize;
use super::parser::{array_of, unknown_condition};
use super::simple::{
    DynamicCache, DynamicPrepared, FastAtom, FastExpr, PreparedExpr, SimpleCell, SimpleSlot,
    resolve_simple,
};
use super::value::{
    Columns, Datum, Record, Type, assign_cast, cannot_subscript, dimensions, parts_at,
    row_by_position, set_element,
};
use crate::ast::{BinaryOp, Expr, Statement};
use crate::catalog::ColumnInfo;
use crate::composite::{Row, RowType};
use crate::error::{DetailedError, ErrorFields, SqlError, SqlResult};
use crate::eval::{RowEnv, effective_now_us, eval_binary, eval_cast, eval_expr, is_null_test};
use crate::executor::QueryResult;
use crate::parser::{argument_value, parse_one, parse_sql};
use crate::types::{DataType, Value};

/// How many steps are made between two looks at whether the statement was cancelled.
const CHECK_EVERY: u64 = 64;

/// What a function returns.
#[derive(Debug, Clone)]
pub enum Returned {
    /// The function returns `void`.
    Void,
    Value(Value),
    /// A row, also of several `OUT` arguments.
    Record(Record),
    /// The rows of a function that returns a set. If it is a set of single values, each row has one.
    Rows(Vec<Vec<Value>>),
}

/// Why a trigger function runs, and for which row.
#[derive(Debug, Clone)]
pub struct TriggerCall {
    pub name: String,
    pub event: TriggerEvent,
    pub time: TriggerTime,
    pub level: TriggerLevel,
    pub table_schema: String,
    pub table_name: String,
    /// `TG_RELID`
    pub table_oid: i64,
    /// Those of `CREATE TRIGGER`.
    pub args: Vec<String>,
    pub columns: Arc<[ColumnInfo]>,
    /// The new row of `INSERT` and `UPDATE`.
    pub new: Option<Vec<Value>>,
    /// The old row of `UPDATE` and `DELETE`.
    pub old: Option<Vec<Value>>,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum TriggerEvent {
    Insert,
    Update,
    Delete,
    Truncate,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
pub enum TriggerTime {
    Before,
    After,
    InsteadOf,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
pub enum TriggerLevel {
    Row,
    Statement,
}

impl Function {
    /// Run the function with values for its `IN` and `INOUT` arguments.
    pub fn call(
        &self,
        host: &mut dyn PlPgSqlHost,
        args: Vec<Value>,
        budget: &Budget,
    ) -> SqlResult<Returned> {
        if self.trigger.is_some() {
            return Err(SqlError::feature_not_supported(
                "trigger functions can only be called as triggers",
            ));
        }
        if args.len() != self.inputs.len() {
            return Err(SqlError::internal(format!(
                "function {} takes {} arguments, not {}",
                self.signature,
                self.inputs.len(),
                args.len()
            )));
        }
        let _call = budget.enter()?;
        #[cfg(debug_assertions)]
        let mut frame = Frame::new_boxed(self, host, budget);
        #[cfg(not(debug_assertions))]
        let mut frame = Frame::new(self, host, budget);
        let result = frame.call(args).and_then(|r| {
            frame.flush_steps()?;
            Ok(r)
        });
        result.map_err(|e| frame.add_context(e))
    }

    /// Run the trigger function. `None` means that it returned NULL, so a `BEFORE` trigger skips the
    /// row. For all others, the result does not matter.
    pub fn fire(
        &self,
        host: &mut dyn PlPgSqlHost,
        trigger: TriggerCall,
        budget: &Budget,
    ) -> SqlResult<Option<Vec<Value>>> {
        let Some(variables) = &self.trigger else {
            return Err(SqlError::Pg {
                code: "42P17",
                message: format!("function {} must return type trigger", self.name),
            });
        };
        let _call = budget.enter()?;
        let mut frame = Frame::new(self, host, budget);
        let result = frame.fire(variables, trigger).and_then(|r| {
            frame.flush_steps()?;
            Ok(r)
        });
        result.map_err(|e| frame.add_context(e))
    }
}

/// How a statement ends, if there is no error.
enum Flow<'a> {
    Next,
    /// Leave the innermost loop, or the block or loop with this label.
    Exit(Option<&'a str>),
    Continue(Option<&'a str>),
    Return,
}

struct Slot {
    ty: Type,
    value: Datum,
}

/// Where an error comes from.
enum Fault {
    At(usize, &'static str),
    /// The error says so already.
    Known,
}

/// The error that a handler deals with.
struct Caught {
    code: &'static str,
    message: String,
    fields: ErrorFields,
}

/// What the rows of a function that returns a set look like.
enum Returning {
    /// The values of `OUT` arguments.
    Args(Vec<Type>),
    One(Type),
}

/// SQL that can run as it is.
enum Binding<'a> {
    Static(&'a Bound),
    Late(Rc<Bound>),
}

impl Deref for Binding<'_> {
    type Target = Bound;

    fn deref(&self) -> &Bound {
        match self {
            Self::Static(bound) => bound,
            Self::Late(bound) => bound,
        }
    }
}

/// An open cursor portal inside a function call.
struct OpenCursor {
    open_id: u64,
    columns: Columns,
    rows: Vec<Vec<Value>>,
    /// -1 = before first row, 0..rows.len() = on row, rows.len() = after last row.
    pos: isize,
    scrollable: bool,
}

/// One call of a function.
struct Frame<'a, 'h> {
    function: &'a Function,
    host: &'h mut dyn PlPgSqlHost,
    budget: &'h Budget,
    slots: Vec<Slot>,
    result: Datum,
    rows: Vec<Vec<Value>>,
    row_type: Option<Returning>,
    row_count: u64,
    /// Innermost last.
    caught: Vec<Caught>,
    fault: Option<Fault>,
    /// For SQL whose conflicts were checked: the references that are columns after all.
    checked: HashMap<usize, BTreeSet<usize>>,
    /// SQL that was bound again, and the columns that its records had then.
    bindings: HashMap<usize, (Vec<Columns>, Rc<Bound>)>,
    /// Open cursors by portal name.
    cursors: HashMap<String, OpenCursor>,
    /// Counter for auto-generated unnamed portal names.
    next_portal_id: u64,
    /// Reusable parameter value buffer for direct simple-expression evaluation.
    eval_values: Vec<Value>,
    /// Steps counted locally since the last flush into `budget`.
    pending_steps: u64,
    /// Local step threshold (`<= CHECK_EVERY`) before flushing to `budget`.
    step_batch: u64,
}

impl Drop for Frame<'_, '_> {
    fn drop(&mut self) {
        if self.pending_steps > 0 {
            let _ = self.budget.add_steps(self.pending_steps);
            self.pending_steps = 0;
        }
    }
}

impl<'a, 'h> Frame<'a, 'h> {
    #[cfg(debug_assertions)]
    #[inline(never)]
    fn new_boxed(
        function: &'a Function,
        host: &'h mut dyn PlPgSqlHost,
        budget: &'h Budget,
    ) -> Box<Self> {
        Box::new(Self::new(function, host, budget))
    }

    fn new(function: &'a Function, host: &'h mut dyn PlPgSqlHost, budget: &'h Budget) -> Self {
        let slot = |v: &Variable| Slot {
            ty: match &v.ty {
                TypeSpec::Scalar(ty) => Type::Scalar(ty.clone()),
                // Others are looked up when their block starts.
                _ => Type::Record,
            },
            value: Datum::Value(Value::Null),
        };
        let step_batch = budget.remaining().clamp(1, CHECK_EVERY);
        Self {
            function,
            host,
            budget,
            slots: function.variables.iter().map(slot).collect(),
            result: Datum::Unassigned,
            rows: Vec::new(),
            row_type: None,
            row_count: 0,
            caught: Vec::new(),
            fault: None,
            checked: HashMap::new(),
            bindings: HashMap::new(),
            cursors: HashMap::new(),
            next_portal_id: 0,
            eval_values: Vec::new(),
            pending_steps: 0,
            step_batch,
        }
    }

    // ---- Start and end

    fn call(&mut self, args: Vec<Value>) -> SqlResult<Returned> {
        self.step()?;
        let function = self.function;
        for variable in &function.outputs {
            self.reset(*variable)?;
        }
        for (variable, value) in function.inputs.iter().zip(args) {
            let var = &function.variables[*variable];
            if !matches!(var.ty, TypeSpec::Scalar(ScalarType { name: None, .. })) {
                self.slots[*variable].ty = self.resolve_type(&var.ty)?;
            }
            self.set(*variable, Datum::Value(value))?;
        }
        self.set_found(false);
        if let Returns::SetOf(ty) = &function.returns {
            self.row_type = Some(match function.outputs.is_empty() {
                true => Returning::One(self.resolve_type(ty)?),
                false => {
                    let types = function.outputs.iter().map(|v| self.slots[*v].ty.clone());
                    Returning::Args(types.collect())
                }
            });
        }
        let returned = matches!(self.block(&function.body)?, Flow::Return);
        match &function.returns {
            Returns::SetOf(_) => return Ok(Returned::Rows(std::mem::take(&mut self.rows))),
            Returns::Void if function.outputs.is_empty() => return Ok(Returned::Void),
            _ => {}
        }
        if let [variable] = function.outputs[..] {
            return Ok(self.slots[variable].value.clone().into());
        }
        if !function.outputs.is_empty() {
            return self.output_record().map(Returned::Record);
        }
        if !returned {
            return Err(no_return("function"));
        }
        let Returns::One(ty) = &function.returns else {
            return Err(SqlError::internal("unexpected return type"));
        };
        let result = std::mem::replace(&mut self.result, Datum::Unassigned);
        if let (
            TypeSpec::Scalar(ScalarType {
                data_type,
                precision: None,
                scale: None,
                name: None,
            }),
            Datum::Value(v),
        ) = (ty, &result)
            && matches_plain_scalar(data_type, v)
        {
            return Ok(result.into());
        }
        let ty = self.resolve_type(ty)?;
        Ok(coerce(self.host, result, &ty, false)?.into())
    }

    /// All `OUT` arguments as one row.
    fn output_record(&self) -> SqlResult<Record> {
        let mut columns = Vec::new();
        let mut values = Vec::new();
        for variable in &self.function.outputs {
            let slot = &self.slots[*variable];
            columns.push(ColumnInfo {
                name: self.function.variables[*variable].name.clone(),
                data_type: slot.ty.data_type().unwrap_or(DataType::Text),
                own_oid: None,
            });
            values.push(slot.value.clone().into_value()?);
        }
        Ok(Record::new(columns.into(), Some(values)))
    }

    fn fire(
        &mut self,
        variables: &TriggerVariables,
        trigger: TriggerCall,
    ) -> SqlResult<Option<Vec<Value>>> {
        self.step()?;
        self.set_found(false);
        let columns = trigger.columns;
        for (variable, values) in [(variables.new, trigger.new), (variables.old, trigger.old)] {
            let columns = columns.clone();
            self.slots[variable] = Slot {
                ty: Type::Row(columns.clone(), None),
                value: Datum::Record(Record::new(columns, values)),
            };
        }
        let event = match trigger.event {
            TriggerEvent::Insert => "INSERT",
            TriggerEvent::Update => "UPDATE",
            TriggerEvent::Delete => "DELETE",
            TriggerEvent::Truncate => "TRUNCATE",
        };
        let time = match trigger.time {
            TriggerTime::Before => "BEFORE",
            TriggerTime::After => "AFTER",
            TriggerTime::InsteadOf => "INSTEAD OF",
        };
        let level = match trigger.level {
            TriggerLevel::Row => "ROW",
            TriggerLevel::Statement => "STATEMENT",
        };
        let nargs = trigger.args.len() as i64;
        let argv = match nargs {
            0 => Value::Null,
            _ => Value::Array(trigger.args.into_iter().map(Value::Text).collect()),
        };
        let values = [
            (variables.op, Value::Text(event.into())),
            (variables.when, Value::Text(time.into())),
            (variables.level, Value::Text(level.into())),
            (variables.name, Value::Text(trigger.name)),
            (variables.relid, Value::Int64(trigger.table_oid)),
            (variables.relname, Value::Text(trigger.table_name.clone())),
            (variables.table_name, Value::Text(trigger.table_name)),
            (variables.table_schema, Value::Text(trigger.table_schema)),
            (variables.nargs, Value::Int64(nargs)),
            (variables.argv, argv),
        ];
        for (variable, value) in values {
            self.slots[variable].value = Datum::Value(value);
        }
        if !matches!(self.block(&self.function.body)?, Flow::Return) {
            return Err(no_return("trigger procedure"));
        }
        if trigger.level == TriggerLevel::Statement {
            return Ok(None);
        }
        let result = std::mem::replace(&mut self.result, Datum::Unassigned);
        let Datum::Record(record) = result else {
            return Ok(None);
        };
        if record.values.is_some() {
            check_width(
                record.columns.len(),
                columns.len(),
                "returned row structure does not match the structure of the triggering table",
            )?;
        }
        record.into_row(&columns)
    }

    fn add_context(&mut self, e: SqlError) -> SqlError {
        match self.fault.take() {
            Some(Fault::Known) => e,
            fault => {
                let place = self.place_text(fault.as_ref());
                e.in_context(|context| push_line(context, &place))
            }
        }
    }

    fn place_text(&self, fault: Option<&Fault>) -> String {
        let name = &self.function.signature;
        if self.function.is_sql {
            return match fault {
                Some(Fault::At(statement, _)) => {
                    format!("SQL function \"{name}\" statement {statement}")
                }
                _ => format!("SQL function \"{name}\""),
            };
        }
        match fault {
            Some(Fault::At(line, what)) => format!("PL/pgSQL function {name} line {line} {what}"),
            _ => format!("PL/pgSQL function {name}"),
        }
    }

    // ---- Variables

    fn resolve_type(&mut self, ty: &TypeSpec) -> SqlResult<Type> {
        Ok(match ty {
            TypeSpec::Record => Type::Record,
            TypeSpec::Scalar(ty) => {
                let composite = match (ty.data_type.composite(), &ty.name) {
                    (Some(found), _) => Some(found.clone()),
                    (None, Some(name)) => self.host.composite_type(name)?,
                    _ => None,
                };
                if let Some(composite) = composite {
                    let data_type = DataType::Composite(composite);
                    return Ok(match ty.data_type {
                        DataType::Array(_) => Type::Scalar(array_of(data_type).into()),
                        _ => data_type.into(),
                    });
                }
                // The name of a table stands for its rows.
                let columns = match &ty.name {
                    Some(name) => {
                        let (schema, table) = match name.split_once('.') {
                            Some((schema, table)) => (Some(schema), table),
                            None => (None, name.as_str()),
                        };
                        self.host.table_columns(schema, table)?
                    }
                    _ => None,
                };
                match columns {
                    Some(columns) if matches!(ty.data_type, DataType::Array(_)) => {
                        let row = DataType::Composite(RowType::of_columns(&columns));
                        Type::Scalar(array_of(row).into())
                    }
                    Some(columns) => Type::Row(columns, None),
                    None => Type::Scalar(ty.clone()),
                }
            }
            TypeSpec::RowOf { schema, table } => {
                let name = match schema {
                    Some(schema) => format!("{schema}.{table}"),
                    None => table.clone(),
                };
                match self.host.composite_type(&name)? {
                    Some(composite) => DataType::Composite(composite).into(),
                    None => Type::Row(self.columns_of(schema, table)?, None),
                }
            }
            TypeSpec::ColumnOf {
                schema,
                table,
                column,
                array,
            } => {
                let columns = self.columns_of(schema, table)?;
                let column = (columns.iter().find(|c| c.name == *column))
                    .ok_or_else(|| SqlError::undefined_column_of(table, column))?;
                let data_type = column.data_type.clone();
                let data_type = if *array {
                    array_of(data_type)
                } else {
                    data_type
                };
                data_type.into()
            }
            TypeSpec::RefCursor => Type::Scalar(DataType::Text.into()),
        })
    }

    fn columns_of(&mut self, schema: &Option<String>, table: &str) -> SqlResult<Columns> {
        let columns = self.host.table_columns(schema.as_deref(), table)?;
        columns.ok_or_else(|| match schema {
            Some(schema) => SqlError::undefined_table(&format!("{schema}.{table}")),
            None => SqlError::undefined_table(table),
        })
    }

    /// Give a variable its type and make it NULL (or its portal name for a bound cursor).
    fn reset(&mut self, variable: usize) -> SqlResult<()> {
        let var = &self.function.variables[variable];
        if !matches!(var.ty, TypeSpec::Scalar(ScalarType { name: None, .. })) {
            self.slots[variable].ty = self.resolve_type(&var.ty)?;
        }
        let slot = &mut self.slots[variable];
        if var.cursor.is_some() {
            slot.value = Datum::Value(Value::Text(var.name.clone()));
        } else {
            slot.value = coerce(self.host, Datum::Value(Value::Null), &slot.ty, false)?;
        }
        Ok(())
    }

    fn set(&mut self, variable: usize, value: Datum) -> SqlResult<()> {
        let slot = &mut self.slots[variable];
        // Fast path when assigning a built-in scalar value that already matches the variable's type.
        if let (
            Type::Scalar(ScalarType {
                data_type,
                precision: None,
                scale: None,
                name: None,
            }),
            Datum::Value(v),
        ) = (&slot.ty, &value)
            && matches_plain_scalar(data_type, v)
        {
            slot.value = value;
            return Ok(());
        }
        let named = matches!(
            self.slots[variable].ty,
            Type::Scalar(ScalarType { name: Some(_), .. }) | Type::Row(_, Some(_))
        );
        if named && self.pending_steps > 0 {
            self.flush_steps()?;
        }
        let coerced = coerce(self.host, value, &self.slots[variable].ty, true);
        if named {
            self.refresh_step_batch();
        }
        let value = coerced?;
        let slot = &mut self.slots[variable];
        let known = &self.function.variables[variable];
        if known.not_null && value.is_null() {
            return Err(SqlError::Pg {
                code: "22004",
                message: format!(
                    "null value cannot be assigned to variable \"{}\" declared NOT NULL",
                    known.name
                ),
            });
        }
        slot.value = value;
        Ok(())
    }

    fn set_found(&mut self, found: bool) {
        self.slots[self.function.found].value = Datum::Value(Value::Bool(found));
    }

    fn assign(&mut self, place: &'a Place, value: Datum) -> SqlResult<()> {
        let mut subscripts = Vec::with_capacity(place.subscripts.len());
        for sql in &place.subscripts {
            let i = self.eval(sql)?.into_value()?.cast_to(&DataType::Int4)?;
            subscripts.push(i.as_i64()?.ok_or_else(|| SqlError::Pg {
                code: "22004",
                message: "array subscript in assignment must not be null".into(),
            })?);
        }
        self.put(place.variable, place.field.as_deref(), &subscripts, value)
    }

    /// `x := x || item`, `x := x || array` and the like, without a copy of the array `x`. Returns `false`, with nothing
    /// done, for everything else.
    fn extend_array(&mut self, place: &'a Place, sql: &'a Sql) -> SqlResult<bool> {
        let variable = place.variable;
        if place.field.is_some() || !place.subscripts.is_empty() {
            return Ok(false);
        }
        let Slot {
            ty: Type::Scalar(ty @ ScalarType { name: None, .. }),
            value: Datum::Value(Value::Array(items)),
        } = &self.slots[variable]
        else {
            return Ok(false);
        };
        let DataType::Array(item_type) = &ty.data_type else {
            return Ok(false);
        };
        if matches!(items.first(), Some(Value::Array(_))) {
            return Ok(false);
        }
        let bound = match &sql.late {
            None => &sql.bound,
            Some(_) => return Ok(false),
        };
        let is_target = |e: &Expr| match e {
            Expr::Param(n) => (n.checked_sub(1).and_then(|n| bound.params.get(n)))
                .is_some_and(|r| *r == Reference::Whole(variable)),
            _ => false,
        };
        let Plan::Expr(expr) = &bound.plan else {
            return Ok(false);
        };
        let Some((added, at_end)) = added_item(expr, &is_target) else {
            return Ok(false);
        };
        let item_type = ScalarType {
            data_type: (**item_type).clone(),
            ..ty.clone()
        };
        // For any other type, the whole array may be converted.
        self.binding(sql)?;
        let typed = |host: &mut dyn PlPgSqlHost, params: &Params| Ok(host.type_of(added, params));
        let added_type = self.with_params(bound, typed)?;
        let is_int = |t: &DataType| matches!(t, DataType::Int2 | DataType::Int4 | DataType::Int8);
        let fits = |t: &DataType| match &item_type.data_type {
            own if t == own => true,
            own => {
                is_int(t) && (is_int(own) || matches!(own, DataType::Numeric | DataType::Float8))
            }
        };
        let is_list = match &added_type {
            Some(t) if fits(t) => false,
            Some(DataType::Array(t)) if fits(t) && matches!(expr, Expr::Binary { .. }) => true,
            _ => return Ok(false),
        };
        let value = self.with_params(bound, |host, params| host.eval(added, params))?;
        let added = match value {
            Value::Null if is_list => Vec::new(),
            Value::Array(list) if is_list => {
                if matches!(list.first(), Some(Value::Array(_))) {
                    let own = self.slots[variable].value.clone().into_value()?;
                    let list = Value::Array(list);
                    let (left, right) = if at_end { (own, list) } else { (list, own) };
                    let all = eval_binary(BinaryOp::Concat, left, right)?;
                    self.assign(place, Datum::Value(all))?;
                    return Ok(true);
                }
                list
            }
            item => vec![item],
        };
        let added = (added.into_iter())
            .map(|item| assign_cast(item, &item_type))
            .collect::<SqlResult<Vec<_>>>()?;
        if let Datum::Value(Value::Array(items)) = &mut self.slots[variable].value {
            let at = if at_end { items.len() } else { 0 };
            items.splice(at..at, added);
        }
        Ok(true)
    }

    /// Assign to `variable`, or to a field or an element in there.
    fn put(
        &mut self,
        variable: usize,
        field: Option<&str>,
        subscripts: &[i64],
        value: Datum,
    ) -> SqlResult<()> {
        if field.is_none() && subscripts.is_empty() {
            return self.set(variable, value);
        }
        let name = &self.function.variables[variable].name;
        let slot = &mut self.slots[variable];
        // The type of the variable or field.
        let (index, ty) = match (field, &slot.value) {
            (None, _) => match &slot.ty {
                Type::Scalar(ty) => (0, ty.clone()),
                _ => return Err(cannot_subscript(&DataType::Jsonb)),
            },
            (Some(field), Datum::Record(record)) => {
                let index = record.columns.iter().position(|c| c.name == field);
                let index = index.ok_or_else(|| no_field(name, field))?;
                (index, record.columns[index].data_type.clone().into())
            }
            (Some(_), Datum::Unassigned) => return Err(not_assigned(name)),
            (Some(field), Datum::Value(_)) => {
                return Err(SqlError::undefined_column_in(name, field));
            }
        };
        let value_type = match (&ty.data_type, subscripts.is_empty()) {
            (_, true) => ty,
            (DataType::Array(element), false) => ScalarType {
                data_type: (**element).clone(),
                ..ty
            },
            (other, false) => return Err(cannot_subscript(other)),
        };
        let value = coerce(self.host, value, &Type::Scalar(value_type), true)?.into_value()?;
        let current = match &mut slot.value {
            Datum::Record(record) => {
                let width = record.columns.len();
                let values = (record.values).get_or_insert_with(|| vec![Value::Null; width]);
                values.resize(width, Value::Null);
                &mut values[index]
            }
            Datum::Value(v) => v,
            Datum::Unassigned => return Err(not_assigned(name)),
        };
        if subscripts.is_empty() {
            *current = value;
            return Ok(());
        }
        current.loaded()?;
        let was_null = current.is_null();
        let result = set_element(current, subscripts, value);
        if result.is_err() && was_null {
            *current = Value::Null;
        }
        result
    }

    /// Assign a row of a query, or NULL to all columns if there is none.
    fn assign_row(
        &mut self,
        target: &'a Target,
        columns: &Columns,
        row: Option<Vec<Value>>,
    ) -> SqlResult<()> {
        if let [place] = &target[..]
            && place.field.is_none()
            && !matches!(self.slots[place.variable].ty, Type::Scalar(_))
        {
            // Not a NULL row, but one of NULLs. That matters for `RETURN rec` in a trigger.
            let values = row.unwrap_or_else(|| vec![Value::Null; columns.len()]);
            let value = Record::new(columns.clone(), Some(values));
            return self.set(place.variable, Datum::Record(value));
        }
        let mut values = row.unwrap_or_default().into_iter();
        for place in target {
            let value = values.next().unwrap_or(Value::Null);
            self.assign(place, Datum::Value(value))?;
        }
        Ok(())
    }

    // ---- SQL

    /// The SQL with parameters, after checking that its names are not ambiguous.
    fn binding(&mut self, sql: &'a Sql) -> SqlResult<Binding<'a>> {
        if !sql.conflicts.is_empty() && !self.checked.contains_key(&sql.id) {
            let mut are_columns = BTreeSet::new();
            for conflict in &sql.conflicts {
                if self.has_column(&conflict.outputs, &conflict.column)?
                    || self.has_unnest_column(&conflict.unnest_output_checks, &conflict.column)?
                {
                    are_columns.insert(conflict.reference);
                    continue;
                }
                if !conflict.certain
                    && !self.has_column(&conflict.tables, &conflict.column)?
                    && !self.has_unnest_column(&conflict.unnest_checks, &conflict.column)?
                {
                    continue;
                }
                // Only `#variable_conflict use_column` decides this later.
                if sql.late.as_ref().is_none_or(|l| !l.prefers_columns) {
                    return Err(ambiguous(&conflict.name));
                }
                are_columns.insert(conflict.reference);
            }
            self.checked.insert(sql.id, are_columns);
        }
        let Some(late) = &sql.late else {
            return Ok(Binding::Static(&sql.bound));
        };
        let columns = late.columns(&self.slots, &|v| self.function.variables[v].name.clone())?;
        let same = |known: &[Columns]| known.iter().zip(&columns).all(|(a, b)| Arc::ptr_eq(a, b));
        if let Some((known, bound)) = self.bindings.get(&sql.id)
            && same(known)
        {
            return Ok(Binding::Late(bound.clone()));
        }
        let none = BTreeSet::new();
        let not_variables = self.checked.get(&sql.id).unwrap_or(&none);
        let by_variable = late.records.iter().copied().zip(columns.iter().cloned());
        let bound = Rc::new(late.bind(&by_variable.collect(), not_variables)?);
        self.bindings.insert(sql.id, (columns, bound.clone()));
        Ok(Binding::Late(bound))
    }

    /// Whether one of `tables` has this column.
    fn has_column(&mut self, tables: &[(Option<String>, String)], column: &str) -> SqlResult<bool> {
        for (schema, table) in tables {
            let columns = self.host.table_columns(schema.as_deref(), table)?;
            if columns.is_some_and(|c| c.iter().any(|c| c.name == column)) {
                return Ok(true);
            }
        }
        Ok(false)
    }

    /// Whether any candidate `(schema, table, column)` has type `tsvector`.
    fn has_tsvector_column(&mut self, cols: &[super::bind::TableColRef]) -> SqlResult<bool> {
        for (schema, table, col) in cols {
            let columns = self.host.table_columns(schema.as_deref(), table)?;
            if columns.is_some_and(|cs| {
                cs.iter()
                    .any(|c| c.name == *col && c.data_type == DataType::TsVector)
            }) {
                return Ok(true);
            }
        }
        Ok(false)
    }

    /// Whether any speculative `unnest(...)` item in `checks` produces an unaliased column named
    /// `column` at runtime after resolving each argument's `tsvector` vs array width and applying
    /// `col_aliases`.
    fn has_unnest_column(
        &mut self,
        checks: &[super::bind::UnnestCheck],
        column: &str,
    ) -> SqlResult<bool> {
        for check in checks {
            let mut pos = 0usize;
            for arg in &check.args {
                let is_tsv = match arg {
                    Ok(known) => *known,
                    Err(cands) => self.has_tsvector_column(cands)?,
                };
                if is_tsv {
                    for name in ["lexeme", "positions", "weights"] {
                        if pos >= check.col_aliases_len && name == column {
                            return Ok(true);
                        }
                        pos += 1;
                    }
                } else {
                    if pos >= check.col_aliases_len && check.default_col == column {
                        return Ok(true);
                    }
                    pos += 1;
                }
            }
            if check.with_ordinality && pos >= check.col_aliases_len && column == "ordinality" {
                return Ok(true);
            }
        }
        Ok(false)
    }

    /// Run `f` with the variables that `bound` needs. They are not copied, as an array can be large:
    /// `f` borrows them, whatever it returns.
    #[cfg_attr(debug_assertions, inline(never))]
    fn with_params<T>(
        &mut self,
        bound: &Bound,
        f: impl FnOnce(&mut dyn PlPgSqlHost, &Params) -> SqlResult<T>,
    ) -> SqlResult<T> {
        if self.pending_steps > 0 {
            self.flush_steps()?;
        }
        let name = |v: usize| self.function.variables[v].name.clone();
        let mut params = params(&self.slots, &bound.params, &name, true)?;
        self.swap_values(bound, &mut params);
        let result = f(self.host, &params);
        self.swap_values(bound, &mut params);
        self.refresh_step_batch();
        result
    }

    /// Exchange the values in `params` with those of the variables that they are for.
    fn swap_values(&mut self, bound: &Bound, params: &mut Params) {
        for (reference, value) in bound.params.iter().zip(&mut params.values) {
            if let Reference::Whole(v) = reference
                && let Datum::Value(own) = &mut self.slots[*v].value
            {
                std::mem::swap(own, value);
            }
        }
    }

    fn params(&self, bound: &Bound) -> SqlResult<Params> {
        params(
            &self.slots,
            &bound.params,
            &|v| self.function.variables[v].name.clone(),
            false,
        )
    }

    /// `s := s || suffix` for a plain `text` variable, mutating the string in place to avoid
    /// O(N^2) copies. Returns `false`, with nothing done, for everything else.
    #[cfg_attr(debug_assertions, inline(never))]
    fn append_text(&mut self, place: &'a Place, sql: &'a Sql) -> SqlResult<bool> {
        let variable = place.variable;
        if place.field.is_some()
            || !place.subscripts.is_empty()
            || sql.late.is_some()
            || !sql.conflicts.is_empty()
        {
            return Ok(false);
        }
        let Slot {
            ty:
                Type::Scalar(ScalarType {
                    data_type: DataType::Text,
                    precision: None,
                    scale: None,
                    name: None,
                }),
            value: Datum::Value(Value::Text(_)),
        } = &self.slots[variable]
        else {
            return Ok(false);
        };
        let bound = &sql.bound;
        let Plan::Expr(expr) = &bound.plan else {
            return Ok(false);
        };
        let SimpleSlot::Fixed(Some(prepared)) =
            bound
                .simple
                .get_or_init(expr, &bound.params, &self.function.variables)
        else {
            return Ok(false);
        };
        let PreparedExpr::Binary {
            left: FastAtom::WholeVar(lhs),
            op: BinaryOp::Concat,
            right,
            narrow: None,
        } = &**prepared
        else {
            return Ok(false);
        };
        if *lhs != variable {
            return Ok(false);
        }
        let rhs = self.atom_ref(right, &bound.params, None)?;
        match rhs.into_owned() {
            Value::Null => {
                self.set(variable, Datum::Value(Value::Null))?;
                Ok(true)
            }
            Value::Text(suffix) => {
                let current_len = match &self.slots[variable].value {
                    Datum::Value(Value::Text(s)) => s.len(),
                    _ => return Ok(false),
                };
                crate::helpers::check_text_size(current_len.saturating_add(suffix.len()))?;
                if let Datum::Value(Value::Text(s)) = &mut self.slots[variable].value {
                    s.push_str(&suffix);
                }
                Ok(true)
            }
            _ => Ok(false),
        }
    }

    #[inline(never)]
    fn eval_row_plan(&mut self, bound: &Bound, fields: &[Expr]) -> SqlResult<Datum> {
        let eval = |host: &mut dyn PlPgSqlHost, params: &Params| {
            fields.iter().map(|f| host.eval(f, params)).collect()
        };
        let values: Vec<Value> = self.with_params(bound, eval)?;
        let columns = unnamed_columns(&values);
        Ok(Datum::Record(Record::new(columns, Some(values))))
    }

    fn eval(&mut self, sql: &'a Sql) -> SqlResult<Datum> {
        let bound = self.binding(sql)?;
        let value = match &bound.plan {
            Plan::Constant(v) => v.clone(),
            Plan::Variable(Reference::Whole(variable)) => {
                return Ok(self.slots[*variable].value.clone());
            }
            Plan::Variable(reference) => self.read_reference(reference, None)?,
            Plan::Row(fields) => return self.eval_row_plan(&bound, fields),
            Plan::Expr(expr) => match self.eval_simple(&bound.simple, expr, &bound.params)? {
                Some(val) => val,
                None => self.with_params(&bound, |host, params| host.eval(expr, params))?,
            },
            Plan::DeferredError {
                code,
                message,
                fields,
            } => {
                return Err(SqlError::from_parts(
                    code,
                    message.clone(),
                    fields.as_deref(),
                ));
            }
            Plan::Statement(stmt) => self.eval_statement(&bound, stmt)?,
        };
        Ok(Datum::Value(value))
    }

    /// The value of an expression, and its type if that is known.
    #[inline(never)]
    fn eval_typed(&mut self, sql: &'a Sql) -> SqlResult<(Datum, Option<DataType>)> {
        let bound = self.binding(sql)?;
        let value = match &bound.plan {
            Plan::Constant(v) => v.clone(),
            Plan::Variable(Reference::Whole(variable)) => {
                let slot = &self.slots[*variable];
                return Ok((slot.value.clone(), slot.data_type()));
            }
            Plan::Variable(_) => {
                let mut params = self.params(&bound)?;
                let value = params.values.pop().unwrap_or(Value::Null);
                return Ok((Datum::Value(value), params.types.pop().flatten()));
            }
            Plan::Row(fields) => return Ok((self.eval_row_plan(&bound, fields)?, None)),
            Plan::Expr(expr) => {
                if let Some(val) = self.eval_simple(&bound.simple, expr, &bound.params)? {
                    val
                } else {
                    self.with_params(&bound, |host, params| host.eval(expr, params))?
                }
            }
            Plan::DeferredError {
                code,
                message,
                fields,
            } => {
                return Err(SqlError::from_parts(
                    code,
                    message.clone(),
                    fields.as_deref(),
                ));
            }
            Plan::Statement(stmt) => self.eval_statement(&bound, stmt)?,
        };
        let is_known = !matches!(value, Value::Null | Value::Text(_));
        let ty = is_known.then(|| value.data_type());
        Ok((Datum::Value(value), ty))
    }

    #[inline(never)]
    fn eval_statement(&mut self, bound: &Bound, stmt: &Statement) -> SqlResult<Value> {
        let execute =
            |host: &mut dyn PlPgSqlHost, params: &Params| host.execute(stmt, params, Some(2));
        let mut result = self.with_params(bound, execute)?;
        if result.columns.len() != 1 {
            return Err(SqlError::syntax(format!(
                "query returned {} columns",
                result.columns.len()
            )));
        }
        if result.rows.len() > 1 {
            return Err(SqlError::Pg {
                code: "21000",
                message: "query returned more than one row".into(),
            });
        }
        let row = result.rows.pop();
        Ok(row.and_then(|mut r| r.pop()).unwrap_or(Value::Null))
    }

    /// Evaluate a simple `Plan::Expr` directly without `Host::eval` or snapshot refresh.
    /// Returns `Ok(None)` when the expression cannot be prepared (falls back to `Host::eval`).
    #[cfg_attr(debug_assertions, inline(never))]
    fn eval_simple(
        &mut self,
        cache: &SimpleCell,
        expr: &Expr,
        params: &[Reference],
    ) -> SqlResult<Option<Value>> {
        #[cfg(test)]
        if super::simple::DISABLE_SIMPLE_EXPR.get() {
            return Ok(None);
        }
        match cache.get_or_init(expr, params, &self.function.variables) {
            SimpleSlot::NotSimple | SimpleSlot::Fixed(None) => Ok(None),
            SimpleSlot::Fixed(Some(prepared)) => {
                self.run_prepared(prepared, params, None).map(Some)
            }
            SimpleSlot::Dynamic(dyn_cache) => {
                // Named scalar variables (domains/enums) always use `Host::eval` so DROP/ALTER
                // TYPE between calls in one session cannot reuse a stale base type.
                for reference in params {
                    if let Reference::Whole(v) = reference
                        && matches!(
                            self.slots[*v].ty,
                            Type::Scalar(ScalarType { name: Some(_), .. })
                        )
                    {
                        return Ok(None);
                    }
                }
                if let Some(first) = dyn_cache.first.get()
                    && self.matches_dynamic(params, first)
                {
                    return match &first.prepared {
                        Some(prepared) => self
                            .run_prepared(prepared, params, Some(&first.field_layout))
                            .map(Some),
                        None => Ok(None),
                    };
                }
                self.eval_simple_dynamic_slow(dyn_cache, expr, params)
            }
        }
    }

    fn matches_dynamic(&self, params: &[Reference], entry: &DynamicPrepared) -> bool {
        for (reference, (expected_ty, expected_layout)) in params
            .iter()
            .zip(entry.param_types.iter().zip(&entry.field_layout))
        {
            match reference {
                Reference::IsNull(_, _) => {}
                Reference::Field(v, _) => {
                    let (Datum::Record(r), Some((cols, _))) =
                        (&self.slots[*v].value, expected_layout)
                    else {
                        return false;
                    };
                    if !Arc::ptr_eq(&r.columns, cols) {
                        return false;
                    }
                }
                Reference::Whole(v) => {
                    if self.slots[*v].data_type() != *expected_ty {
                        return false;
                    }
                }
            }
        }
        true
    }

    #[inline(never)]
    fn eval_simple_dynamic_slow(
        &mut self,
        cache: &DynamicCache,
        expr: &Expr,
        params: &[Reference],
    ) -> SqlResult<Option<Value>> {
        // Check latest dynamic cache before scanning field names.
        if let Ok(guard) = cache.latest.lock()
            && let Some(latest) = &*guard
            && self.matches_dynamic(params, latest)
        {
            let latest = Arc::clone(latest);
            drop(guard);
            return match &latest.prepared {
                Some(prepared) => self
                    .run_prepared(prepared, params, Some(&latest.field_layout))
                    .map(Some),
                None => Ok(None),
            };
        }
        // Gather live parameter types and field indices (validating field existence).
        let mut param_types = Vec::with_capacity(params.len());
        let mut field_layout = Vec::with_capacity(params.len());
        for reference in params {
            match reference {
                Reference::Whole(v) => {
                    param_types.push(self.slots[*v].data_type());
                    field_layout.push(None);
                }
                Reference::Field(v, field) => match &self.slots[*v].value {
                    Datum::Record(r) => {
                        let index = r
                            .columns
                            .iter()
                            .position(|c| c.name == *field)
                            .ok_or_else(|| no_field(&self.function.variables[*v].name, field))?;
                        param_types.push(Some(r.columns[index].data_type.clone()));
                        field_layout.push(Some((Arc::clone(&r.columns), index)));
                    }
                    Datum::Unassigned => {
                        return Err(not_assigned(&self.function.variables[*v].name));
                    }
                    Datum::Value(_) => {
                        return Err(SqlError::undefined_column_in(
                            &self.function.variables[*v].name,
                            field,
                        ));
                    }
                },
                Reference::IsNull(_, _) => {
                    param_types.push(Some(DataType::Bool));
                    field_layout.push(None);
                }
            }
        }
        let prepared = resolve_simple(expr, params, &param_types);
        let entry = Arc::new(DynamicPrepared {
            param_types,
            field_layout,
            prepared,
        });
        if cache.first.get().is_none() {
            let _ = cache.first.set(Arc::clone(&entry));
        } else if let Ok(mut guard) = cache.latest.lock() {
            *guard = Some(Arc::clone(&entry));
        }
        match &entry.prepared {
            Some(prepared) => self
                .run_prepared(prepared, params, Some(&entry.field_layout))
                .map(Some),
            None => Ok(None),
        }
    }

    #[cfg_attr(debug_assertions, inline(never))]
    fn run_prepared(
        &mut self,
        prepared: &PreparedExpr,
        params: &[Reference],
        field_layout: Option<&[Option<(Columns, usize)>]>,
    ) -> SqlResult<Value> {
        match prepared {
            PreparedExpr::Now => Ok(Value::Timestamp(effective_now_us())),
            PreparedExpr::Binary {
                left,
                op,
                right,
                narrow,
            } => {
                let lv = self.atom_ref(left, params, field_layout)?;
                let rv = self.atom_ref(right, params, field_layout)?;
                eval_fast_binary_refs(*op, lv, rv, narrow.as_ref())
            }
            PreparedExpr::Fast(fast) => self.eval_fast_expr(fast, params, field_layout),
            PreparedExpr::Expr(resolved) => self.eval_simple_expr(resolved, params, field_layout),
        }
    }

    #[cfg_attr(debug_assertions, inline(never))]
    fn eval_fast_expr(
        &self,
        expr: &FastExpr,
        params: &[Reference],
        field_layout: Option<&[Option<(Columns, usize)>]>,
    ) -> SqlResult<Value> {
        match expr {
            FastExpr::Atom(atom) => self
                .atom_ref(atom, params, field_layout)
                .map(Cow::into_owned),
            FastExpr::Binary {
                left,
                op,
                right,
                narrow,
            } => {
                let lv = self.eval_fast_ref(left, params, field_layout)?;
                let rv = self.eval_fast_ref(right, params, field_layout)?;
                eval_fast_binary_refs(*op, lv, rv, narrow.as_ref())
            }
            FastExpr::Subscript { array, index } => {
                let base = self.atom_ref(array, params, field_layout)?;
                let idx = self.eval_fast_expr(index, params, field_layout)?;
                if base.is_null() || idx.is_null() {
                    return Ok(Value::Null);
                }
                Ok(match &*base {
                    Value::Array(items) => {
                        let i = idx.as_i64()?.unwrap_or(0);
                        i.checked_sub(1)
                            .and_then(|pos| usize::try_from(pos).ok())
                            .and_then(|pos| items.get(pos))
                            .cloned()
                            .unwrap_or(Value::Null)
                    }
                    _ => Value::Null,
                })
            }
            FastExpr::Narrow { expr, ty } => {
                let val = self.eval_fast_expr(expr, params, field_layout)?;
                narrow_value(val, ty)
            }
        }
    }

    #[inline]
    fn eval_fast_ref<'b>(
        &'b self,
        expr: &'b FastExpr,
        params: &[Reference],
        field_layout: Option<&[Option<(Columns, usize)>]>,
    ) -> SqlResult<Cow<'b, Value>> {
        match expr {
            FastExpr::Atom(atom) => self.atom_ref(atom, params, field_layout),
            other => self
                .eval_fast_expr(other, params, field_layout)
                .map(Cow::Owned),
        }
    }

    #[inline]
    fn atom_ref<'b>(
        &'b self,
        atom: &'b FastAtom,
        params: &[Reference],
        field_layout: Option<&[Option<(Columns, usize)>]>,
    ) -> SqlResult<Cow<'b, Value>> {
        match atom {
            FastAtom::WholeVar(v) => match &self.slots[*v].value {
                Datum::Value(val) => Ok(Cow::Borrowed(val.loaded()?)),
                Datum::Record(r) => r.to_value().map(Cow::Owned),
                Datum::Unassigned => Ok(Cow::Owned(Value::Null)),
            },
            FastAtom::Literal(v) => Ok(Cow::Borrowed(v)),
            FastAtom::Param(idx) => {
                let col_idx = field_layout.and_then(|l| l[*idx].as_ref().map(|(_, c)| *c));
                self.read_reference_ref(&params[*idx], col_idx)
            }
        }
    }

    fn read_reference_ref<'b>(
        &'b self,
        reference: &Reference,
        col_idx: Option<usize>,
    ) -> SqlResult<Cow<'b, Value>> {
        match reference {
            Reference::Whole(v) => match &self.slots[*v].value {
                Datum::Value(val) => Ok(Cow::Borrowed(val.loaded()?)),
                Datum::Record(r) => r.to_value().map(Cow::Owned),
                Datum::Unassigned => Ok(Cow::Owned(Value::Null)),
            },
            Reference::Field(v, field) => match &self.slots[*v].value {
                Datum::Record(r) => {
                    let index =
                        match col_idx {
                            Some(idx) => idx,
                            None => r.columns.iter().position(|c| c.name == *field).ok_or_else(
                                || no_field(&self.function.variables[*v].name, field),
                            )?,
                        };
                    let val = match &r.values {
                        Some(values) => values.get(index).unwrap_or(&Value::Null),
                        None => &Value::Null,
                    };
                    Ok(Cow::Borrowed(val.loaded()?))
                }
                Datum::Unassigned => Err(not_assigned(&self.function.variables[*v].name)),
                Datum::Value(_) => Err(SqlError::undefined_column_in(
                    &self.function.variables[*v].name,
                    field,
                )),
            },
            Reference::IsNull(_, _) => self.read_reference(reference, col_idx).map(Cow::Owned),
        }
    }

    fn read_reference(&self, reference: &Reference, col_idx: Option<usize>) -> SqlResult<Value> {
        match reference {
            Reference::Whole(v) => match &self.slots[*v].value {
                Datum::Value(val) => Ok(val.loaded()?.clone()),
                Datum::Record(r) => r.to_value(),
                Datum::Unassigned => Ok(Value::Null),
            },
            Reference::Field(v, field) => match &self.slots[*v].value {
                Datum::Record(r) => {
                    let index =
                        match col_idx {
                            Some(idx) => idx,
                            None => r.columns.iter().position(|c| c.name == *field).ok_or_else(
                                || no_field(&self.function.variables[*v].name, field),
                            )?,
                        };
                    let val = match &r.values {
                        Some(values) => values.get(index).unwrap_or(&Value::Null),
                        None => &Value::Null,
                    };
                    Ok(val.loaded()?.clone())
                }
                Datum::Unassigned => Err(not_assigned(&self.function.variables[*v].name)),
                Datum::Value(_) => Err(SqlError::undefined_column_in(
                    &self.function.variables[*v].name,
                    field,
                )),
            },
            Reference::IsNull(v, negated) => {
                let is = match &self.slots[*v].value {
                    Datum::Record(Record {
                        values: Some(values),
                        ..
                    }) => {
                        for value in values {
                            value.loaded()?;
                        }
                        values.iter().all(|v| v.is_null() != *negated)
                    }
                    Datum::Value(v) => is_null_test(v, *negated),
                    value => value.is_null() != *negated,
                };
                Ok(Value::Bool(is))
            }
        }
    }

    /// Evaluate a resolved simple `Expr` using the reusable `eval_values` buffer without copying
    /// whole scalar/array/jsonb/text variables.
    #[inline(never)]
    fn eval_simple_expr(
        &mut self,
        expr: &Expr,
        params: &[Reference],
        field_layout: Option<&[Option<(Columns, usize)>]>,
    ) -> SqlResult<Value> {
        self.eval_values.clear();
        self.eval_values.reserve(params.len());
        for (idx, reference) in params.iter().enumerate() {
            let value = match reference {
                Reference::Whole(v) => match &self.slots[*v].value {
                    Datum::Value(_) => Value::Null,
                    Datum::Record(r) => match r.to_value() {
                        Ok(v) => v,
                        Err(e) => {
                            self.eval_values.clear();
                            return Err(e);
                        }
                    },
                    Datum::Unassigned => Value::Null,
                },
                _ => {
                    let col_idx = field_layout.and_then(|l| l[idx].as_ref().map(|(_, c)| *c));
                    match self.read_reference(reference, col_idx) {
                        Ok(v) => v,
                        Err(e) => {
                            self.eval_values.clear();
                            return Err(e);
                        }
                    }
                }
            };
            self.eval_values.push(value);
        }
        // Swap `Whole` variable values into `eval_values` so large arrays/jsonb/text aren't copied.
        for (reference, value) in params.iter().zip(&mut self.eval_values) {
            if let Reference::Whole(v) = reference
                && let Datum::Value(own) = &mut self.slots[*v].value
            {
                std::mem::swap(own, value);
            }
        }
        let branch = self.host.active_branch();
        let env = RowEnv::empty(&self.eval_values, branch);
        let result = eval_expr(expr, &env);
        // Always swap values back before returning, even on Err (EXCEPTION handlers may read them).
        for (reference, value) in params.iter().zip(&mut self.eval_values) {
            if let Reference::Whole(v) = reference
                && let Datum::Value(own) = &mut self.slots[*v].value
            {
                std::mem::swap(own, value);
            }
        }
        self.eval_values.clear();
        result
    }

    /// NULL counts as false.
    fn is_true(&mut self, sql: &'a Sql) -> SqlResult<bool> {
        match self.eval(sql)? {
            Datum::Value(Value::Bool(b)) => Ok(b),
            Datum::Value(Value::Null) => Ok(false),
            other => {
                let value = other.into_value()?;
                let value = assign_cast(value, &DataType::Bool.into())?;
                Ok(value.as_bool()? == Some(true))
            }
        }
    }

    /// The value as text, or `None` for NULL.
    fn eval_text(&mut self, sql: &'a Sql) -> SqlResult<Option<String>> {
        let (value, ty) = self.eval_typed(sql)?;
        let value = value.into_value()?;
        let ty = ty.unwrap_or_else(|| value.data_type());
        Ok(match value.loaded()? {
            Value::Null => None,
            Value::Text(_) => value.as_str().map(str::to_string),
            _ => Some(value.to_column_text(&ty)),
        })
    }

    /// Run a command as it is written.
    fn run(&mut self, sql: &'a Sql, max_rows: Option<usize>) -> SqlResult<QueryResult> {
        let bound = self.binding(sql)?;
        let stmt = match &bound.plan {
            Plan::Statement(stmt) => stmt,
            Plan::DeferredError {
                code,
                message,
                fields,
            } => {
                return Err(SqlError::from_parts(
                    code,
                    message.clone(),
                    fields.as_deref(),
                ));
            }
            _ => return Err(SqlError::internal("expected an SQL command")),
        };
        check_command(stmt, false)?;
        self.with_params(&bound, |host, params| host.execute(stmt, params, max_rows))
    }

    /// Run the text of `EXECUTE`. This gives the result of the last command in it, or the error
    /// `no_rows` if that is a command without rows.
    fn run_dynamic(
        &mut self,
        dynamic: &'a Dynamic,
        no_rows: Option<fn() -> SqlError>,
    ) -> SqlResult<QueryResult> {
        let text = self
            .eval_text(&dynamic.command)?
            .ok_or_else(|| SqlError::Pg {
                code: "22004",
                message: "query string argument of EXECUTE is null".into(),
            })?;
        let mut args = Vec::with_capacity(dynamic.using.len());
        for sql in &dynamic.using {
            let (value, ty) = self.eval_typed(sql)?;
            let ty = match &value {
                Datum::Record(r) => Type::Row(r.columns.clone(), r.composite.clone()),
                Datum::Unassigned => Type::Record,
                Datum::Value(Value::Null | Value::Text(_)) => Type::Unknown,
                Datum::Value(_) => ty.map_or(Type::Unknown, |ty| Type::Scalar(ty.into())),
            };
            args.push(Slot { ty, value });
        }
        let has_record = args.iter().any(|s| matches!(s.value, Datum::Record(_)));
        let (stmts, params) = if has_record {
            let bound = bind_records(&text, &args)?;
            let params = params(&args, &bound.params, &|v| format!("${}", v + 1), false)?;
            match bound.plan {
                Plan::Statement(stmt) => (vec![*stmt], params),
                Plan::DeferredError {
                    code,
                    message,
                    fields,
                } => {
                    return Err(SqlError::from_parts(code, message, fields.as_deref()));
                }
                _ => return Err(SqlError::internal("expected an SQL command")),
            }
        } else if args.is_empty() {
            (parse_sql(&text)?, Params::default())
        } else {
            let mut params = Params::default();
            for slot in args {
                params.types.push(slot.ty.data_type());
                params.values.push(slot.value.into_value()?);
            }
            (vec![parse_one(&text)?], params)
        };
        stmts.iter().try_for_each(|s| check_command(s, true))?;
        if let Some(no_rows) = no_rows
            && !(stmts.last()).is_some_and(|s| {
                returns_rows(s) || matches!(s, Statement::Call(_) | Statement::Execute { .. })
            })
        {
            return Err(no_rows());
        }
        self.flush_steps()?;
        let mut result = QueryResult::empty("");
        for stmt in &stmts {
            let r = self.host.execute(stmt, &params, None);
            self.refresh_step_batch();
            result = r?;
        }
        if let Some(no_rows) = no_rows
            && matches!(stmts.last(), Some(Statement::Execute { .. }))
            && result.columns.is_empty()
        {
            return Err(no_rows());
        }
        // Unlike without `EXECUTE`, all rows count, even if `INTO` takes only the first.
        self.row_count = result.count(None);
        Ok(result)
    }

    /// Put the first row of a result into variables.
    fn store(
        &mut self,
        into: &'a Destination,
        result: QueryResult,
        only_one: bool,
    ) -> SqlResult<()> {
        if result.rows.is_empty() && into.strict {
            return Err(SqlError::Pg {
                code: "P0002",
                message: "query returned no rows".into(),
            });
        }
        if result.rows.len() > 1 && only_one {
            return Err(SqlError::Pg {
                code: "P0003",
                message: "query returned more than one row".into(),
            }
            .with_hint("Make sure the query returns a single row, or use LIMIT 1."));
        }
        let row = result.rows.into_iter().next();
        self.assign_row(&into.target, &result.columns.into(), row)
    }

    // ---- Statements

    fn block(&mut self, block: &'a Block) -> SqlResult<Flow<'a>> {
        for d in &block.declarations {
            let result = self.step().and_then(|()| self.initialize(d));
            if result.is_err() && self.fault.is_none() {
                let what = "during statement block local variable initialization";
                self.fault = Some(Fault::At(d.line, what));
            }
            result?;
        }
        let flow = match &block.exceptions {
            None => self.statements(&block.body, true)?,
            Some(exceptions) => self.guarded(&block.body, exceptions)?,
        };
        Ok(match flow {
            Flow::Exit(Some(label)) if block.label.as_deref() == Some(label) => Flow::Next,
            flow => flow,
        })
    }

    fn initialize(&mut self, d: &'a Declaration) -> SqlResult<()> {
        self.reset(d.variable)?;
        match &d.default {
            Some(sql) => {
                let value = self.eval(sql)?;
                self.set(d.variable, value)
            }
            None => Ok(()),
        }
    }

    /// The statements of a block with exception handlers.
    fn guarded(&mut self, body: &'a [Stmt], exceptions: &'a Exceptions) -> SqlResult<Flow<'a>> {
        let existing_portals: HashMap<String, u64> = self
            .cursors
            .iter()
            .map(|(k, c)| (k.clone(), c.open_id))
            .collect();
        self.host.begin_subtransaction()?;
        let result = self.statements(body, true).and_then(|flow| {
            self.host.commit_subtransaction()?;
            Ok(flow)
        });
        let e = match result {
            Ok(flow) => return Ok(flow),
            Err(e) => e,
        };
        self.cursors
            .retain(|k, c| existing_portals.get(k) == Some(&c.open_id));
        self.host.rollback_subtransaction()?;
        let code = e.sqlstate();
        let matches = |h: &&Handler| h.conditions.iter().any(|c| c.includes(code));
        let handler = exceptions.handlers.iter().find(matches);
        let Some(handler) = handler.filter(|_| !self.is_fatal(&e)) else {
            return Err(e);
        };
        let mut fields = e.fields().cloned().unwrap_or_default();
        match self.fault.take() {
            Some(Fault::Known) => {}
            fault => push_line(&mut fields.context, &self.place_text(fault.as_ref())),
        }
        let message = e.to_string();
        self.slots[exceptions.sqlstate].value = Datum::Value(Value::Text(code.into()));
        self.slots[exceptions.sqlerrm].value = Datum::Value(Value::Text(message.clone()));
        self.caught.push(Caught {
            code,
            message,
            fields,
        });
        let result = self.statements(&handler.body, true);
        self.caught.pop();
        result
    }

    /// Whether no handler may see an error, because the whole statement has to end.
    fn is_fatal(&self, e: &SqlError) -> bool {
        self.budget.steps().saturating_add(self.pending_steps) > self.budget.max_steps()
            || self.host.must_end(e)
            // The statement is run again with all columns or on the offload pool.
            || matches!(e, SqlError::ColumnNotRead { .. })
            || e.is_needs_offload()
            // The connection is going away.
            || e.sqlstate().starts_with("57P")
    }

    #[inline]
    fn refresh_step_batch(&mut self) {
        self.step_batch = self.budget.remaining().clamp(1, CHECK_EVERY);
    }

    #[cfg_attr(not(debug_assertions), inline)]
    fn step(&mut self) -> SqlResult<()> {
        self.pending_steps += 1;
        if self.pending_steps >= self.step_batch {
            return self.flush_steps();
        }
        Ok(())
    }

    #[inline(never)]
    fn flush_steps(&mut self) -> SqlResult<()> {
        let count = std::mem::replace(&mut self.pending_steps, 0);
        if count > 0 {
            let steps = self.budget.add_steps(count)?;
            self.refresh_step_batch();
            if (steps - count) / CHECK_EVERY != steps / CHECK_EVERY {
                self.host.check_interrupt()?;
            }
        }
        Ok(())
    }

    fn statements(&mut self, stmts: &'a [Stmt], nest: bool) -> SqlResult<Flow<'a>> {
        let _level = if nest {
            Some(self.budget.nest()?)
        } else {
            None
        };
        for stmt in stmts {
            let result = self.step().and_then(|()| self.statement(&stmt.kind));
            if result.is_err() && self.fault.is_none() {
                self.fault = Some(Fault::At(stmt.line, stmt.kind.place()));
            }
            match result? {
                Flow::Next => {}
                flow => return Ok(flow),
            }
        }
        Ok(Flow::Next)
    }

    fn statement(&mut self, stmt: &'a StmtKind) -> SqlResult<Flow<'a>> {
        match stmt {
            StmtKind::Block(block) => return self.block(block),
            StmtKind::If {
                branches,
                otherwise,
            } => {
                for (condition, body) in branches {
                    if self.is_true(condition)? {
                        return self.statements(body, true);
                    }
                }
                return self.statements(otherwise, true);
            }
            StmtKind::Case {
                operand,
                branches,
                otherwise,
            } => return self.case(operand.as_ref(), branches, otherwise.as_ref()),
            StmtKind::Loop(repeat) => return self.exec_loop(repeat),
            StmtKind::While { condition, repeat } => return self.exec_while(condition, repeat),
            StmtKind::ForRange(range) => return self.for_range(range),
            StmtKind::ForQuery {
                target,
                query,
                repeat,
            } => return self.for_query(target, query, repeat),
            StmtKind::ForEach {
                target,
                slice,
                array,
                repeat,
            } => return self.for_each(target, *slice, array, repeat),
            StmtKind::ForCursor {
                target,
                cursor,
                args,
                repeat,
            } => return self.for_cursor(target, *cursor, args, repeat),
            StmtKind::Exit(jump) => {
                if self.is_taken(jump)? {
                    return Ok(Flow::Exit(jump.label.as_deref()));
                }
            }
            StmtKind::Continue(jump) => {
                if self.is_taken(jump)? {
                    return Ok(Flow::Continue(jump.label.as_deref()));
                }
            }
            StmtKind::SqlStep { command, is_last } => {
                self.sql_step(command, *is_last)?;
                if *is_last {
                    return Ok(Flow::Return);
                }
            }
            StmtKind::Return(value) => {
                if let Some(value) = value {
                    self.return_value(value)?;
                }
                return Ok(Flow::Return);
            }
            _ => self.simple_statement(stmt)?,
        }
        Ok(Flow::Next)
    }

    /// A statement that contains no others and does not change where to go on. This is apart from
    /// `statement` because that one calls itself, so it should not need much stack.
    #[inline(never)]
    fn simple_statement(&mut self, stmt: &'a StmtKind) -> SqlResult<()> {
        match stmt {
            StmtKind::Assign { target, value } => {
                let handled = if target.field.is_none() && target.subscripts.is_empty() {
                    match &self.slots[target.variable].value {
                        Datum::Value(Value::Array(_)) => self.extend_array(target, value)?,
                        #[cfg(test)]
                        Datum::Value(Value::Text(_))
                            if super::simple::DISABLE_SIMPLE_EXPR.get() =>
                        {
                            false
                        }
                        Datum::Value(Value::Text(_)) => self.append_text(target, value)?,
                        _ => false,
                    }
                } else {
                    false
                };
                if !handled {
                    let value = self.eval(value)?;
                    self.assign(target, value)?;
                }
            }
            StmtKind::Perform(sql) => {
                let result = self.run(sql, None)?;
                self.row_count = result.count(None);
                self.set_found(self.row_count > 0);
            }
            StmtKind::Sql { command, into } => self.command(command, into.as_ref())?,
            StmtKind::Dynamic { command, into } => {
                let no_rows = into.as_ref().map(|_| no_result as fn() -> SqlError);
                let strict = into.as_ref().is_some_and(|i| i.strict);
                let result = self.run_dynamic(command, no_rows)?;
                if let Some(into) = into {
                    self.store(into, result, strict)?;
                }
            }
            StmtKind::ReturnNext(value) => {
                let row = match value {
                    None => {
                        let outputs = self.function.outputs.iter();
                        let value = |v: &usize| self.slots[*v].value.clone().into_value();
                        outputs.map(value).collect::<SqlResult<_>>()?
                    }
                    Some(value) => {
                        let value = self.eval(value)?;
                        self.next_row(value)?
                    }
                };
                self.rows.push(row);
            }
            StmtKind::ReturnQuery(query) => {
                let result = self.query(query)?;
                self.row_count = result.count(None);
                self.set_found(self.row_count > 0);
                self.return_rows(result)?;
            }
            StmtKind::Raise(raise) => self.raise(raise)?,
            StmtKind::Assert { condition, message } => {
                if !self.is_true(condition)? {
                    let message = match message {
                        Some(sql) => self.eval_text(sql)?,
                        None => None,
                    };
                    return Err(SqlError::Pg {
                        code: "P0004",
                        message: message.unwrap_or_else(|| "assertion failed".into()),
                    });
                }
            }
            StmtKind::GetDiagnostics { stacked, items } => self.diagnostics(*stacked, items)?,
            StmtKind::OpenCursor {
                cursor,
                args,
                query,
                scroll,
            } => {
                self.open_cursor(*cursor, args, query.as_ref(), *scroll)?;
            }
            StmtKind::Fetch {
                direction,
                cursor,
                target,
            } => self.fetch_cursor(direction, *cursor, target)?,
            StmtKind::Move { direction, cursor } => self.move_cursor(direction, *cursor)?,
            StmtKind::CloseCursor(cursor) => self.close_cursor(*cursor)?,
            // Those are in `statement`.
            _ => {}
        }
        Ok(())
    }

    /// `RETURN value`
    fn return_value(&mut self, sql: &'a Sql) -> SqlResult<()> {
        self.result = self.eval(sql)?;
        if let Some(trigger) = &self.function.trigger
            && let Datum::Value(v) = &self.result
            && !v.is_null()
        {
            let result = coerce(
                self.host,
                self.result.clone(),
                &self.slots[trigger.new].ty,
                false,
            );
            self.result = result.map_err(|_| not_a_row())?;
        }
        Ok(())
    }

    fn case(
        &mut self,
        operand: Option<&'a (usize, Sql)>,
        branches: &'a [(Sql, Vec<Stmt>)],
        otherwise: Option<&'a Vec<Stmt>>,
    ) -> SqlResult<Flow<'a>> {
        if let Some((variable, sql)) = operand {
            let (value, ty) = self.eval_typed(sql)?;
            self.slots[*variable] = Slot {
                ty: ty.map_or(Type::Unknown, |ty| Type::Scalar(ty.into())),
                value: Datum::Value(value.into_value()?),
            };
        }
        for (condition, body) in branches {
            if self.is_true(condition)? {
                return self.statements(body, true);
            }
        }
        match otherwise {
            Some(body) => self.statements(body, true),
            None => Err(SqlError::Pg {
                code: "20000",
                message: "case not found".into(),
            }
            .with_hint("CASE statement is missing ELSE part.")),
        }
    }

    /// Run the body of a loop once inside an already-acquired nesting level.
    fn iterate_in_level(&mut self, repeat: &'a Loop) -> SqlResult<ControlFlow<Flow<'a>>> {
        self.step()?;
        let flow = self.statements(&repeat.body, false)?;
        let is_this = |label: &str| repeat.label.as_deref() == Some(label);
        Ok(match flow {
            Flow::Next | Flow::Continue(None) => ControlFlow::Continue(()),
            Flow::Continue(Some(label)) if is_this(label) => ControlFlow::Continue(()),
            Flow::Exit(None) => ControlFlow::Break(Flow::Next),
            Flow::Exit(Some(label)) if is_this(label) => ControlFlow::Break(Flow::Next),
            flow => ControlFlow::Break(flow),
        })
    }

    fn exec_loop(&mut self, repeat: &'a Loop) -> SqlResult<Flow<'a>> {
        let _level = self.budget.nest()?;
        loop {
            if let ControlFlow::Break(flow) = self.iterate_in_level(repeat)? {
                return Ok(flow);
            }
        }
    }

    fn exec_while(&mut self, condition: &'a Sql, repeat: &'a Loop) -> SqlResult<Flow<'a>> {
        let mut _level = None;
        while self.is_true(condition)? {
            if _level.is_none() {
                _level = Some(self.budget.nest()?);
            }
            if let ControlFlow::Break(flow) = self.iterate_in_level(repeat)? {
                return Ok(flow);
            }
        }
        Ok(Flow::Next)
    }

    fn for_range(&mut self, range: &'a ForRange) -> SqlResult<Flow<'a>> {
        let mut bound = |sql, what: &str| {
            let value = self.eval(sql)?.into_value()?;
            let value = value.cast_to(&DataType::Int4)?.as_i64()?;
            value.ok_or_else(|| SqlError::Pg {
                code: "22004",
                message: format!("{what} of FOR loop cannot be null"),
            })
        };
        let from = bound(&range.from, "lower bound")?;
        let to = bound(&range.to, "upper bound")?;
        let step = match &range.step {
            Some(sql) => bound(sql, "BY value")?,
            None => 1,
        };
        if step <= 0 {
            return Err(SqlError::Pg {
                code: "22023",
                message: "BY value of FOR loop must be greater than zero".into(),
            });
        }
        let mut flow = Flow::Next;
        let mut found = false;
        let mut _level = None;
        // The body may change the variable, but that does not change how often it runs.
        let mut i = from;
        while if range.reverse { i >= to } else { i <= to } {
            if _level.is_none() {
                _level = Some(self.budget.nest()?);
            }
            found = true;
            self.slots[range.variable].value = Datum::Value(Value::Int64(i));
            if let ControlFlow::Break(end) = self.iterate_in_level(&range.repeat)? {
                flow = end;
                break;
            }
            i += if range.reverse { -step } else { step };
        }
        self.set_found(found);
        Ok(flow)
    }

    fn for_query(
        &mut self,
        target: &'a Target,
        query: &'a Query,
        repeat: &'a Loop,
    ) -> SqlResult<Flow<'a>> {
        let result = self.query(query)?;
        let columns = result.columns.into();
        let found = !result.rows.is_empty();
        if !found {
            self.assign_row(target, &columns, None)?;
        }
        let mut flow = Flow::Next;
        let mut _level = None;
        for row in result.rows {
            if _level.is_none() {
                _level = Some(self.budget.nest()?);
            }
            self.assign_row(target, &columns, Some(row))?;
            if let ControlFlow::Break(end) = self.iterate_in_level(repeat)? {
                flow = end;
                break;
            }
        }
        self.set_found(found);
        Ok(flow)
    }

    /// All rows of a query in a loop or in `RETURN QUERY`.
    fn query(&mut self, query: &'a Query) -> SqlResult<QueryResult> {
        match query {
            Query::Static(sql) => match &sql.bound.plan {
                Plan::Statement(stmt) if returns_rows(stmt) => self.run(sql, None),
                Plan::DeferredError {
                    code,
                    message,
                    fields,
                } => Err(SqlError::from_parts(
                    code,
                    message.clone(),
                    fields.as_deref(),
                )),
                _ => Err(not_a_query()),
            },
            Query::Dynamic(dynamic) => self.run_dynamic(dynamic, Some(not_a_query)),
        }
    }

    fn for_each(
        &mut self,
        target: &'a Place,
        slice: usize,
        array: &'a Sql,
        repeat: &'a Loop,
    ) -> SqlResult<Flow<'a>> {
        let mismatch = |message: String| SqlError::Pg {
            code: "42804",
            message,
        };
        let items = match self.eval(array)?.into_value()? {
            Value::Array(items) => items,
            Value::Null => {
                return Err(SqlError::Pg {
                    code: "22004",
                    message: "FOREACH expression must not be null".into(),
                });
            }
            other => {
                return Err(mismatch(format!(
                    "FOREACH expression must yield an array, not type {}",
                    other.data_type().pg_display_name()
                )));
            }
        };
        let dimensions = dimensions(&items);
        if slice > dimensions {
            return Err(SqlError::Pg {
                code: "2202E",
                message: format!(
                    "slice dimension ({slice}) is out of the valid range 0..{dimensions}"
                ),
            });
        }
        if target.field.is_none()
            && let Type::Scalar(ty) = &self.slots[target.variable].ty
        {
            match (matches!(ty.data_type, DataType::Array(_)), slice) {
                (true, 0) => {
                    let message = "FOREACH loop variable must not be of an array type";
                    return Err(mismatch(message.into()));
                }
                (false, 1..) => {
                    let message = "FOREACH ... SLICE loop variable must be of an array type";
                    return Err(mismatch(message.into()));
                }
                _ => {}
            }
        }
        let mut parts = Vec::new();
        match dimensions.checked_sub(slice + 1) {
            Some(depth) => parts_at(items, depth, &mut parts),
            None if items.is_empty() => {}
            None => parts.push(Value::Array(items)),
        }
        let found = !parts.is_empty();
        let mut flow = Flow::Next;
        let mut _level = None;
        for part in parts {
            if _level.is_none() {
                _level = Some(self.budget.nest()?);
            }
            self.assign(target, Datum::Value(part))?;
            if let ControlFlow::Break(end) = self.iterate_in_level(repeat)? {
                flow = end;
                break;
            }
        }
        self.set_found(found);
        Ok(flow)
    }

    // ---- Cursors

    fn open_cursor(
        &mut self,
        cursor: usize,
        args: &'a [(usize, Sql)],
        query: Option<&'a Query>,
        scroll: Option<bool>,
    ) -> SqlResult<String> {
        self.host.check_interrupt()?;
        let portal = match &self.slots[cursor].value {
            Datum::Value(Value::Text(name)) if !name.is_empty() => name.clone(),
            Datum::Value(Value::Null) | Datum::Unassigned => {
                self.next_portal_id += 1;
                let generated = format!("<unnamed portal {}>", self.next_portal_id);
                self.slots[cursor].value = Datum::Value(Value::Text(generated.clone()));
                generated
            }
            Datum::Value(other) => other.to_pg_text(),
            Datum::Record(_) => {
                return Err(SqlError::Pg {
                    code: "42804",
                    message: format!(
                        "cursor variable \"{}\" must be of type refcursor",
                        self.function.variables[cursor].name
                    ),
                });
            }
        };
        if self.cursors.contains_key(&portal) {
            return Err(SqlError::Pg {
                code: "42P03",
                message: format!("cursor \"{portal}\" already in use"),
            });
        }
        let (result, effective_scroll) = if let Some(query) = query {
            (self.query(query)?, scroll.unwrap_or(true))
        } else {
            let bound = self.function.variables[cursor]
                .cursor
                .as_deref()
                .ok_or_else(|| {
                    SqlError::syntax(format!(
                        "cursor \"{}\" has no bound query",
                        self.function.variables[cursor].name
                    ))
                })?;
            // Evaluate all argument expressions before writing parameter slots so that arguments
            // referencing other variables see their current values cleanly.
            let mut evaluated = Vec::with_capacity(args.len());
            for (pvar, expr) in args {
                evaluated.push((*pvar, self.eval(expr)?));
            }
            for (pvar, val) in evaluated {
                self.reset(pvar)?;
                self.set(pvar, val)?;
            }
            let result = match &bound.query.bound.plan {
                Plan::Statement(stmt) if returns_rows(stmt) => self.run(&bound.query, None)?,
                Plan::DeferredError {
                    code,
                    message,
                    fields,
                } => {
                    return Err(SqlError::from_parts(
                        code,
                        message.clone(),
                        fields.as_deref(),
                    ));
                }
                _ => return Err(not_a_query()),
            };
            (result, bound.scroll.unwrap_or(true))
        };
        self.next_portal_id += 1;
        let open_id = self.next_portal_id;
        self.cursors.insert(
            portal.clone(),
            OpenCursor {
                open_id,
                columns: result.columns.into(),
                rows: result.rows,
                pos: -1,
                scrollable: effective_scroll,
            },
        );
        Ok(portal)
    }

    fn portal_name(&self, cursor: usize) -> SqlResult<String> {
        match &self.slots[cursor].value {
            Datum::Value(Value::Text(name)) if !name.is_empty() => Ok(name.clone()),
            Datum::Value(Value::Null) | Datum::Unassigned => Err(SqlError::Pg {
                code: "24000",
                message: format!(
                    "cursor \"{}\" is not open",
                    self.function.variables[cursor].name
                ),
            }),
            Datum::Value(other) => Ok(other.to_pg_text()),
            Datum::Record(_) => Err(SqlError::Pg {
                code: "42804",
                message: format!(
                    "cursor variable \"{}\" must be of type refcursor",
                    self.function.variables[cursor].name
                ),
            }),
        }
    }

    fn eval_cursor_count(&mut self, sql: &'a Sql) -> SqlResult<i64> {
        let value = self.eval(sql)?.into_value()?;
        let value = value.cast_to(&DataType::Int8)?.as_i64()?;
        value.ok_or_else(|| SqlError::Pg {
            code: "22004",
            message: "cursor count cannot be null".into(),
        })
    }

    fn eval_direction(&mut self, direction: &'a FetchDirection) -> SqlResult<EvalDirection> {
        Ok(match direction {
            FetchDirection::Next => EvalDirection::Next,
            FetchDirection::Prior => EvalDirection::Prior,
            FetchDirection::First => EvalDirection::First,
            FetchDirection::Last => EvalDirection::Last,
            FetchDirection::Absolute(sql) => EvalDirection::Absolute(self.eval_cursor_count(sql)?),
            FetchDirection::Relative(sql) => EvalDirection::Relative(self.eval_cursor_count(sql)?),
            FetchDirection::Forward(None) => EvalDirection::Next,
            FetchDirection::Forward(Some(sql)) => {
                EvalDirection::ForwardCount(self.eval_cursor_count(sql)?)
            }
            FetchDirection::ForwardAll => EvalDirection::ForwardAll,
            FetchDirection::Backward(None) => EvalDirection::Prior,
            FetchDirection::Backward(Some(sql)) => {
                EvalDirection::BackwardCount(self.eval_cursor_count(sql)?)
            }
            FetchDirection::BackwardAll => EvalDirection::BackwardAll,
        })
    }

    fn fetch_cursor(
        &mut self,
        direction: &'a FetchDirection,
        cursor: usize,
        target: &'a Target,
    ) -> SqlResult<()> {
        let dir = self.eval_direction(direction)?;
        let portal = self.portal_name(cursor)?;
        let open = self.cursors.get_mut(&portal).ok_or_else(|| SqlError::Pg {
            code: "24000",
            message: format!("cursor \"{portal}\" is not open"),
        })?;
        let columns = open.columns.clone();
        let (row, count) = step_cursor(open, dir, true)?;
        self.row_count = count;
        self.set_found(count > 0);
        self.assign_row(target, &columns, row)
    }

    fn move_cursor(&mut self, direction: &'a FetchDirection, cursor: usize) -> SqlResult<()> {
        let dir = self.eval_direction(direction)?;
        let portal = self.portal_name(cursor)?;
        let open = self.cursors.get_mut(&portal).ok_or_else(|| SqlError::Pg {
            code: "24000",
            message: format!("cursor \"{portal}\" is not open"),
        })?;
        let (_, count) = step_cursor(open, dir, false)?;
        self.row_count = count;
        self.set_found(count > 0);
        Ok(())
    }

    fn close_cursor(&mut self, cursor: usize) -> SqlResult<()> {
        let portal = self.portal_name(cursor)?;
        if self.cursors.remove(&portal).is_none() {
            return Err(SqlError::Pg {
                code: "24000",
                message: format!("cursor \"{portal}\" is not open"),
            });
        }
        Ok(())
    }

    fn for_cursor(
        &mut self,
        target: &'a Target,
        cursor: usize,
        args: &'a [(usize, Sql)],
        repeat: &'a Loop,
    ) -> SqlResult<Flow<'a>> {
        let portal = self.open_cursor(cursor, args, None, None)?;
        let columns = self
            .cursors
            .get(&portal)
            .map(|c| c.columns.clone())
            .unwrap_or_else(|| Arc::from([]));
        let mut found = false;
        let mut flow = Flow::Next;
        let mut _level = None;
        loop {
            let next_row = match self.cursors.get_mut(&portal) {
                Some(open) => match step_cursor(open, EvalDirection::Next, true) {
                    Ok((row, _)) => row,
                    Err(e) => {
                        self.cursors.remove(&portal);
                        return Err(e);
                    }
                },
                None => None,
            };
            let Some(row) = next_row else {
                break;
            };
            if _level.is_none() {
                _level = Some(self.budget.nest()?);
            }
            found = true;
            if let Err(e) = self.assign_row(target, &columns, Some(row)) {
                self.cursors.remove(&portal);
                return Err(e);
            }
            match self.iterate_in_level(repeat) {
                Ok(ControlFlow::Continue(())) => {}
                Ok(ControlFlow::Break(end)) => {
                    flow = end;
                    break;
                }
                Err(e) => {
                    self.cursors.remove(&portal);
                    return Err(e);
                }
            }
        }
        self.cursors.remove(&portal);
        if !found {
            self.assign_row(target, &columns, None)?;
        }
        self.set_found(found);
        Ok(flow)
    }

    fn is_taken(&mut self, jump: &'a Jump) -> SqlResult<bool> {
        match &jump.when {
            Some(condition) => self.is_true(condition),
            None => Ok(true),
        }
    }

    fn command(&mut self, sql: &'a Sql, into: Option<&'a Destination>) -> SqlResult<()> {
        let stmt = match &sql.bound.plan {
            Plan::Statement(stmt) => stmt,
            Plan::DeferredError {
                code,
                message,
                fields,
            } => {
                return Err(SqlError::from_parts(
                    code,
                    message.clone(),
                    fields.as_deref(),
                ));
            }
            _ => return Err(SqlError::internal("expected an SQL command")),
        };
        if let (Statement::Call(_), None) = (&**stmt, into) {
            return self.call_procedure(sql);
        }
        let is_query = matches!(**stmt, Statement::Query(_));
        if into.is_some() && !returns_rows(stmt) {
            check_command(stmt, false)?;
            return Err(no_result());
        }
        if into.is_none() && returns_rows(stmt) {
            let e = SqlError::syntax("query has no destination for result data");
            return Err(match is_query {
                true => e.with_hint(
                    "If you want to discard the results of a SELECT, use PERFORM instead.",
                ),
                false => e,
            });
        }
        // A command that changes rows must not change more than one, even without `STRICT`.
        let only_one = into.is_some_and(|i| i.strict) || !is_query;
        let max_rows = is_query.then_some(if only_one { 2 } else { 1 });
        let result = self.run(sql, max_rows)?;
        self.row_count = result.count(max_rows);
        let changes_rows = matches!(
            **stmt,
            Statement::Insert(_)
                | Statement::Update(_)
                | Statement::Delete(_)
                | Statement::Merge(_)
        );
        if into.is_some() || changes_rows {
            self.set_found(self.row_count > 0);
        }
        match into {
            Some(into) => self.store(into, result, only_one),
            None => Ok(()),
        }
    }

    /// `CALL`, which assigns to the variables that are given for `OUT` and `INOUT` arguments.
    #[inline(never)]
    fn call_procedure(&mut self, sql: &'a Sql) -> SqlResult<()> {
        let bound = self.binding(sql)?;
        let Plan::Statement(stmt) = &bound.plan else {
            return Err(SqlError::internal("expected an SQL command"));
        };
        let Statement::Call(call) = &**stmt else {
            return Err(SqlError::internal("expected CALL"));
        };
        self.flush_steps()?;
        let params = self.params(&bound)?;
        let outputs = self.host.call_procedure(call, &params);
        self.refresh_step_batch();
        let outputs = outputs?;
        self.row_count = 0;
        for (i, value) in outputs {
            let Some(i) = i else {
                continue;
            };
            let variable = match call.args.get(i).map(argument_value) {
                Some(Expr::Param(n)) => bound.params.get(n - 1),
                _ => None,
            };
            let (variable, field) = match variable {
                Some(Reference::Whole(variable)) => (*variable, None),
                Some(Reference::Field(variable, field)) => (*variable, Some(field.as_str())),
                _ => {
                    return Err(SqlError::syntax(format!(
                        "procedure parameter {} is an output parameter but corresponding argument \
                         is not writable",
                        i.saturating_add(1)
                    )));
                }
            };
            let known = &self.function.variables[variable];
            if known.constant {
                return Err(SqlError::Pg {
                    code: "22005",
                    message: format!("variable \"{}\" is declared CONSTANT", known.name),
                });
            }
            self.put(variable, field, &[], Datum::Value(value))?;
        }
        Ok(())
    }

    /// A statement of a function in `LANGUAGE sql`.
    #[inline(never)]
    fn sql_step(&mut self, sql: &'a Sql, is_last: bool) -> SqlResult<()> {
        let returns = &self.function.returns;
        let is_void = matches!(returns, Returns::Void) && self.function.outputs.is_empty();
        if !is_last || is_void {
            return self.run(sql, None).map(drop);
        }
        let Plan::Statement(stmt) = &sql.bound.plan else {
            // A single value.
            let value = self.eval(sql)?;
            match self.function.outputs[..] {
                [variable] => self.set(variable, value)?,
                _ => self.result = value,
            }
            return Ok(());
        };
        if let Returns::SetOf(_) = returns {
            let result = self.run(sql, None)?;
            return self.return_rows(result);
        }
        let is_query = matches!(**stmt, Statement::Query(_));
        let result = self.run(sql, is_query.then_some(1))?;
        let columns: Columns = result.columns.into();
        let row = result.rows.into_iter().next();
        if !self.function.outputs.is_empty() {
            check_width(
                columns.len(),
                self.function.outputs.len(),
                "return type mismatch in function",
            )?;
            for (variable, value) in self.function.outputs.iter().zip(row.into_iter().flatten()) {
                self.set(*variable, Datum::Value(value))?;
            }
            return Ok(());
        }
        let ty = match returns {
            Returns::One(ty) => self.resolve_type(ty)?,
            _ => return Err(SqlError::internal("unexpected return type")),
        };
        // `SELECT p FROM people p` gives a row as a single value.
        let is_value = match (&ty, &row) {
            (Type::Scalar(_), _) => {
                check_width(columns.len(), 1, "return type mismatch in function")?;
                true
            }
            (Type::Row(wanted, _), _) => {
                columns.len() == 1
                    && wanted
                        .first()
                        .is_none_or(|c| wanted.len() > 1 || c.data_type != columns[0].data_type)
            }
            (_, Some(row)) => matches!(row[..], [Value::Row(_)]),
            _ => false,
        };
        self.result = match row {
            None => Datum::Value(Value::Null),
            Some(mut row) if is_value => Datum::Value(row.pop().unwrap_or(Value::Null)),
            Some(row) => Datum::Record(Record::new(columns, Some(row))),
        };
        Ok(())
    }

    // ---- Returned rows

    fn next_row(&mut self, value: Datum) -> SqlResult<Vec<Value>> {
        let Some(Returning::One(ty)) = &self.row_type else {
            return Err(SqlError::internal("RETURN NEXT in a function without rows"));
        };
        if let Type::Scalar(_) = ty {
            return Ok(vec![coerce(self.host, value, ty, true)?.into_value()?]);
        }
        let width = match &value {
            Datum::Record(r) => Some(r.columns.len()),
            _ => None,
        };
        if let (Some(width), Type::Row(expected, _)) = (width, ty) {
            check_width(
                width,
                expected.len(),
                "wrong record type supplied in RETURN NEXT",
            )?;
        }
        let is_value = matches!(&value, Datum::Value(v) if !v.is_null());
        match coerce(self.host, value, ty, true) {
            Ok(Datum::Record(r)) => {
                let width = r.columns.len();
                Ok(r.values.unwrap_or_else(|| vec![Value::Null; width]))
            }
            Err(e) if e.is_needs_offload() => Err(e),
            Err(_) if is_value => Err(not_a_row()),
            Err(e) => Err(e),
            Ok(_) => Err(not_assigned("the returned record")),
        }
    }

    fn return_rows(&mut self, result: QueryResult) -> SqlResult<()> {
        let types: Vec<Type> = match &self.row_type {
            Some(Returning::Args(types)) => types.clone(),
            Some(Returning::One(Type::Row(columns, _))) => {
                // `SELECT ROW(1, 2)::pair` in an SQL function.
                if self.function.is_sql
                    && let [
                        ColumnInfo {
                            data_type: DataType::Composite(_),
                            ..
                        },
                    ] = result.columns[..]
                    && columns.len() != 1
                {
                    for row in result.rows {
                        let value = row.into_iter().next().unwrap_or(Value::Null);
                        let row = self.next_row(Datum::Value(value))?;
                        self.rows.push(row);
                    }
                    return Ok(());
                }
                let types = columns.iter().map(|c| c.data_type.clone());
                types.map(|t| Type::Scalar(t.into())).collect()
            }
            Some(Returning::One(ty @ Type::Scalar(_))) => vec![ty.clone()],
            Some(Returning::One(Type::Record | Type::Unknown)) | None => {
                self.rows.extend(result.rows);
                return Ok(());
            }
        };
        check_width(
            result.columns.len(),
            types.len(),
            "structure of query does not match function result type",
        )?;
        for row in result.rows {
            let mut out = Vec::with_capacity(types.len());
            for (value, ty) in row.into_iter().zip(&types) {
                out.push(coerce(self.host, Datum::Value(value), ty, true)?.into_value()?);
            }
            self.rows.push(out);
        }
        Ok(())
    }

    // ---- Errors and messages

    fn raise(&mut self, raise: &'a Raise) -> SqlResult<()> {
        let mut code = None;
        // What to say if there is no message.
        let mut condition = None;
        let mut message = None;
        match &raise.message {
            RaiseMessage::None => {}
            RaiseMessage::Again => {
                let Some(caught) = self.caught.last() else {
                    return Err(outside_handler("RAISE without parameters"));
                };
                self.fault = Some(Fault::Known);
                return Err(error(
                    caught.code,
                    caught.message.clone(),
                    caught.fields.clone(),
                ));
            }
            RaiseMessage::Condition { name, state } => {
                code = Some(*state);
                condition = Some(name.clone());
            }
            RaiseMessage::Format { texts, args } => {
                let mut text = texts.first().cloned().unwrap_or_default();
                for (arg, after) in args.iter().zip(&texts[1..]) {
                    let arg = self.eval_text(arg)?;
                    text.push_str(arg.as_deref().unwrap_or("<NULL>"));
                    text.push_str(after);
                }
                message = Some(text);
            }
        }
        let mut fields = ErrorFields::default();
        let mut datatype = None;
        for (option, sql) in &raise.options {
            let text = self.eval_text(sql)?.ok_or_else(|| SqlError::Pg {
                code: "22004",
                message: "RAISE statement option cannot be null".into(),
            })?;
            let (slot, name) = match option {
                RaiseOption::Errcode => {
                    if code.is_some() {
                        return Err(given_twice("ERRCODE"));
                    }
                    let known = state_of(&text);
                    code = Some(match known {
                        Some(state) => state,
                        None if is_state(&text) => intern_state(&text)?,
                        None => return Err(unknown_condition(&text)),
                    });
                    condition = Some(text);
                    continue;
                }
                RaiseOption::Message => (&mut message, "MESSAGE"),
                RaiseOption::Detail => (&mut fields.detail, "DETAIL"),
                RaiseOption::Hint => (&mut fields.hint, "HINT"),
                RaiseOption::Column => (&mut fields.column, "COLUMN"),
                RaiseOption::Constraint => (&mut fields.constraint, "CONSTRAINT"),
                RaiseOption::Table => (&mut fields.table, "TABLE"),
                RaiseOption::Schema => (&mut fields.schema, "SCHEMA"),
                // Errors have no place for this one.
                RaiseOption::Datatype => (&mut datatype, "DATATYPE"),
            };
            if slot.replace(text).is_some() {
                return Err(given_twice(name));
            }
        }
        let is_error = raise.severity == Severity::Exception;
        // An error can't have the code for success.
        let code = code.filter(|c| !is_error || *c != "00000");
        let code = code.unwrap_or(match raise.severity {
            Severity::Exception => "P0001",
            Severity::Warning => "01000",
            _ => "00000",
        });
        let message = (message.or(condition)).unwrap_or_else(|| code.to_string());
        if is_error {
            return Err(error(code, message, fields));
        }
        self.host.notice(Notice {
            severity: raise.severity,
            code,
            message,
            fields,
        });
        Ok(())
    }

    fn diagnostics(&mut self, stacked: bool, items: &'a [(Place, Diagnostic)]) -> SqlResult<()> {
        if stacked && self.caught.is_empty() {
            return Err(outside_handler("GET STACKED DIAGNOSTICS"));
        }
        for (place, item) in items {
            let none = ErrorFields::default();
            let (code, message, fields) = match self.caught.last() {
                Some(e) => (e.code, e.message.as_str(), &e.fields),
                None => ("", "", &none),
            };
            let text = |field: &Option<String>| field.clone().unwrap_or_default();
            let text = match item {
                Diagnostic::RowCount => {
                    let count = Value::Int64(i64::try_from(self.row_count).unwrap_or(i64::MAX));
                    self.assign(place, Datum::Value(count))?;
                    continue;
                }
                Diagnostic::Context => self.place_text(None),
                Diagnostic::ReturnedSqlstate => code.to_string(),
                Diagnostic::MessageText => message.to_string(),
                Diagnostic::Detail => text(&fields.detail),
                Diagnostic::Hint => text(&fields.hint),
                Diagnostic::ExceptionContext => text(&fields.context),
                Diagnostic::ColumnName => text(&fields.column),
                Diagnostic::ConstraintName => text(&fields.constraint),
                Diagnostic::DatatypeName => String::new(),
                Diagnostic::TableName => text(&fields.table),
                Diagnostic::SchemaName => text(&fields.schema),
            };
            self.assign(place, Datum::Value(Value::Text(text)))?;
        }
        Ok(())
    }
}

impl From<Datum> for Returned {
    fn from(value: Datum) -> Self {
        match value {
            Datum::Record(r) if r.values.is_some() => Self::Record(r),
            Datum::Value(v) => Self::Value(v),
            Datum::Record(_) | Datum::Unassigned => Self::Value(Value::Null),
        }
    }
}

impl From<DataType> for Type {
    fn from(data_type: DataType) -> Self {
        match data_type {
            DataType::Composite(ty) if !ty.is_record() => Self::Row(ty.columns().into(), Some(ty)),
            other => Self::Scalar(other.into()),
        }
    }
}

impl Type {
    /// What SQL sees, if it is known.
    fn data_type(&self) -> Option<DataType> {
        match self {
            Self::Scalar(ty) => Some(ty.data_type.clone()),
            Self::Row(_, Some(ty)) => Some(DataType::Composite(ty.clone())),
            Self::Row(columns, None) => Some(DataType::Composite(RowType::of_columns(columns))),
            Self::Record => Some(DataType::Composite(RowType::RECORD)),
            Self::Unknown => None,
        }
    }
}

impl Slot {
    /// The type of its value for SQL, if it is known.
    fn data_type(&self) -> Option<DataType> {
        match &self.value {
            Datum::Record(r) => Some(DataType::Composite(r.row_type())),
            _ => self.ty.data_type(),
        }
    }
}

impl LateBinding {
    /// The current columns of the records in `rec.*`.
    fn columns(&self, slots: &[Slot], name: &dyn Fn(usize) -> String) -> SqlResult<Vec<Columns>> {
        let columns = |v: &usize| match &slots[*v].value {
            Datum::Record(r) => Ok(r.columns.clone()),
            Datum::Unassigned => Err(not_assigned(&name(*v))),
            Datum::Value(_) => Err(SqlError::Pg {
                code: "42804",
                message: format!("variable \"{}\" is not a record", name(*v)),
            }),
        };
        self.records.iter().map(columns).collect()
    }
}

impl Condition {
    fn includes(&self, code: &str) -> bool {
        match self {
            Self::Others => !matches!(code, "57014" | "P0004"),
            Self::State(state) => {
                state == code || (state.ends_with("000") && state.get(..2) == code.get(..2))
            }
        }
    }
}

impl StmtKind {
    /// How PostgreSQL calls the statement in the context of an error.
    fn place(&self) -> &'static str {
        match self {
            Self::Null => "at NULL",
            Self::Block(_) => "at statement block",
            Self::Assign { .. } => "at assignment",
            Self::If { .. } => "at IF",
            Self::Case { .. } => "at CASE",
            Self::Loop(_) => "at LOOP",
            Self::While { .. } => "at WHILE",
            Self::ForRange(_) => "at FOR with integer loop variable",
            Self::ForQuery { query, .. } => match query {
                Query::Static(_) => "at FOR over SELECT rows",
                Query::Dynamic(_) => "at FOR over EXECUTE statement",
            },
            Self::ForEach { .. } => "at FOREACH over array",
            Self::ForCursor { .. } => "at FOR over cursor",
            Self::OpenCursor { .. } => "at OPEN",
            Self::Fetch { .. } => "at FETCH",
            Self::Move { .. } => "at MOVE",
            Self::CloseCursor(_) => "at CLOSE",
            Self::Exit(_) => "at EXIT",
            Self::Continue(_) => "at CONTINUE",
            Self::Perform(_) => "at PERFORM",
            Self::Sql { .. } => "at SQL statement",
            Self::SqlStep { .. } => "at SQL statement",
            Self::Dynamic { .. } => "at EXECUTE",
            Self::Return(_) => "at RETURN",
            Self::ReturnNext(_) => "at RETURN NEXT",
            Self::ReturnQuery(_) => "at RETURN QUERY",
            Self::Raise(_) => "at RAISE",
            Self::Assert { .. } => "at ASSERT",
            Self::GetDiagnostics { stacked: false, .. } => "at GET DIAGNOSTICS",
            Self::GetDiagnostics { stacked: true, .. } => "at GET STACKED DIAGNOSTICS",
        }
    }
}

trait Count {
    /// How many rows a command gave or changed, if it stopped at `max_rows`.
    fn count(&self, max_rows: Option<usize>) -> u64;
}

impl Count for QueryResult {
    fn count(&self, max_rows: Option<usize>) -> u64 {
        let count = self.rows_affected.max(self.rows.len() as u64);
        max_rows.map_or(count, |max| count.min(max as u64))
    }
}

/// What `expr` adds to the array that `is_array` finds in it, and whether that is at the end.
fn added_item<'e>(expr: &'e Expr, is_array: &dyn Fn(&Expr) -> bool) -> Option<(&'e Expr, bool)> {
    let (name, first, second) = match expr {
        Expr::Binary {
            left,
            op: BinaryOp::Concat,
            right,
        } => ("||", &**left, &**right),
        Expr::Function {
            name,
            args,
            distinct: false,
            over: None,
            filter: None,
            order_by,
            ..
        } if order_by.is_empty() => match &args[..] {
            [first, second] => (name.as_str(), first, second),
            _ => return None,
        },
        _ => return None,
    };
    match name {
        "||" | "array_append" if is_array(first) => Some((second, true)),
        "||" | "array_prepend" if is_array(second) => Some((first, false)),
        _ => None,
    }
}

/// Convert a value for a variable of type `ty`.
fn coerce(
    host: &mut dyn PlPgSqlHost,
    value: Datum,
    ty: &Type,
    check_null_cast: bool,
) -> SqlResult<Datum> {
    let not_composite = || SqlError::Pg {
        code: "42804",
        message: "cannot assign non-composite value to a record variable".into(),
    };
    Ok(match (ty, value) {
        (Type::Scalar(ty), value) => {
            if let DataType::Composite(row_ty) = &ty.data_type
                && !row_ty.is_record()
            {
                let row = Type::Row(row_ty.columns().into(), Some(row_ty.clone()));
                let coerced = coerce(host, value, &row, check_null_cast)?;
                return Ok(Datum::Value(coerced.into_value()?));
            }
            let value = value.into_value()?;
            value.loaded()?;
            Datum::Value(match (&ty.name, value) {
                (_, Value::Null) if !check_null_cast => Value::Null,
                (Some(name), value) => {
                    let cast = Expr::Cast {
                        expr: Box::new(Expr::Param(1)),
                        data_type: ty.data_type.clone(),
                        numeric_precision: ty.precision,
                        numeric_scale: ty.scale,
                        type_name: Some(name.clone()),
                        implicit: false,
                        is_domain: false,
                    };
                    let params = Params {
                        values: vec![value],
                        types: vec![None],
                    };
                    host.eval(&cast, &params)?
                }
                (None, Value::Null) => Value::Null,
                (None, value) => assign_cast(value, ty)?,
            })
        }
        (Type::Record, Datum::Value(Value::Null)) => Datum::Unassigned,
        (Type::Record, Datum::Value(Value::Row(row))) => Datum::Record(record_of_row(*row)),
        (Type::Record, Datum::Value(_)) => return Err(not_composite()),
        (Type::Record, value) | (Type::Unknown, value) => value,
        (Type::Row(columns, composite), value) => {
            let values = match value {
                Datum::Record(r) => r.into_row(columns)?,
                Datum::Unassigned | Datum::Value(Value::Null) => None,
                Datum::Value(Value::Row(row)) if row.values().len() == columns.len() => {
                    Some(row_by_position(row.into_values(), columns)?)
                }
                Datum::Value(value @ (Value::Row(_) | Value::Text(_))) if composite.is_some() => {
                    let ty = DataType::Composite(composite.clone().unwrap_or_default());
                    match value.cast_to(&ty)? {
                        Value::Row(row) => Some(row.into_values()),
                        _ => None,
                    }
                }
                Datum::Value(_) => return Err(not_composite()),
            };
            Datum::Record(Record {
                composite: composite.clone(),
                ..Record::new(columns.clone(), values)
            })
        }
    })
}

fn record_of_row(row: Row) -> Record {
    let ty = row.row_type().clone();
    let values = row.into_values();
    let columns = match ty.is_record() {
        true => unnamed_columns(&values),
        false => ty.columns().into(),
    };
    Record {
        composite: Some(ty).filter(|ty| !ty.is_record()),
        ..Record::new(columns, Some(values))
    }
}

/// The columns of `ROW(...)`.
fn unnamed_columns(values: &[Value]) -> Columns {
    let column = |(i, v): (usize, &Value)| ColumnInfo {
        name: format!("f{}", i + 1),
        data_type: v.data_type(),
        own_oid: None,
    };
    values.iter().enumerate().map(column).collect()
}

/// The current values of `references`. With `leave_values`, NULL stands for those of whole variables.
fn params(
    slots: &[Slot],
    references: &[Reference],
    name: &dyn Fn(usize) -> String,
    leave_values: bool,
) -> SqlResult<Params> {
    let mut params = Params::default();
    for reference in references {
        let (value, ty) = match reference {
            Reference::Whole(v) => {
                let slot = &slots[*v];
                let value = match &slot.value {
                    Datum::Value(_) if leave_values => Value::Null,
                    Datum::Value(v) => v.clone(),
                    Datum::Record(r) => r.to_value()?,
                    Datum::Unassigned => Value::Null,
                };
                (value, slot.data_type())
            }
            Reference::Field(v, field) => match &slots[*v].value {
                Datum::Record(r) => {
                    let index = r.columns.iter().position(|c| c.name == *field);
                    let index = index.ok_or_else(|| no_field(&name(*v), field))?;
                    let value = r.get(field).unwrap_or(&Value::Null).loaded()?.clone();
                    (value, Some(r.columns[index].data_type.clone()))
                }
                Datum::Unassigned => return Err(not_assigned(&name(*v))),
                Datum::Value(_) => return Err(SqlError::undefined_column_in(&name(*v), field)),
            },
            Reference::IsNull(v, negated) => {
                let is = match &slots[*v].value {
                    Datum::Record(Record {
                        values: Some(values),
                        ..
                    }) => {
                        // Neither is true for a row where only some columns are NULL.
                        for value in values {
                            value.loaded()?;
                        }
                        values.iter().all(|v| v.is_null() != *negated)
                    }
                    Datum::Value(v) => is_null_test(v, *negated),
                    value => value.is_null() != *negated,
                };
                (Value::Bool(is), Some(DataType::Bool))
            }
        };
        params.values.push(value);
        params.types.push(ty);
    }
    Ok(params)
}

#[inline]
fn matches_plain_scalar(data_type: &DataType, v: &Value) -> bool {
    match (data_type, v) {
        (DataType::Int8, Value::Int64(_))
        | (DataType::Bool, Value::Bool(_))
        | (DataType::Float8, Value::Float64(_))
        | (DataType::Text, Value::Text(_))
        | (DataType::Timestamptz, Value::Timestamp(_))
        | (DataType::Timestamp, Value::LocalTimestamp(_))
        | (DataType::Date, Value::Date(_))
        | (DataType::Jsonb, Value::Jsonb(_)) => true,
        (DataType::Int4, Value::Int64(n)) => i32::try_from(*n).is_ok(),
        (DataType::Int2, Value::Int64(n)) => i16::try_from(*n).is_ok(),
        _ => false,
    }
}

#[inline]
fn narrow_value(val: Value, ty: &DataType) -> SqlResult<Value> {
    match (&val, ty) {
        (Value::Int64(n), DataType::Int4) if i32::try_from(*n).is_ok() => Ok(val),
        (Value::Int64(n), DataType::Int2) if i16::try_from(*n).is_ok() => Ok(val),
        (Value::Null, _) => Ok(val),
        _ => eval_cast(val, ty, None, None),
    }
}

#[inline]
fn eval_fast_binary_refs(
    op: BinaryOp,
    lv: Cow<'_, Value>,
    rv: Cow<'_, Value>,
    narrow: Option<&DataType>,
) -> SqlResult<Value> {
    let val = match (&*lv, &*rv) {
        (Value::Int64(a), Value::Int64(b)) => match op {
            BinaryOp::Add => Value::Int64(
                a.checked_add(*b)
                    .ok_or_else(|| SqlError::out_of_range("bigint"))?,
            ),
            BinaryOp::Sub => Value::Int64(
                a.checked_sub(*b)
                    .ok_or_else(|| SqlError::out_of_range("bigint"))?,
            ),
            BinaryOp::Mul => Value::Int64(
                a.checked_mul(*b)
                    .ok_or_else(|| SqlError::out_of_range("bigint"))?,
            ),
            BinaryOp::Div => {
                if *b == 0 {
                    return Err(SqlError::division_by_zero());
                }
                Value::Int64(
                    a.checked_div(*b)
                        .ok_or_else(|| SqlError::out_of_range("bigint"))?,
                )
            }
            BinaryOp::Mod => {
                if *b == 0 {
                    return Err(SqlError::division_by_zero());
                }
                Value::Int64(a.wrapping_rem(*b))
            }
            BinaryOp::Eq => Value::Bool(a == b),
            BinaryOp::Neq => Value::Bool(a != b),
            BinaryOp::Lt => Value::Bool(a < b),
            BinaryOp::Lte => Value::Bool(a <= b),
            BinaryOp::Gt => Value::Bool(a > b),
            BinaryOp::Gte => Value::Bool(a >= b),
            _ => eval_binary(op, lv.into_owned(), rv.into_owned())?,
        },
        (Value::Text(a), Value::Text(b)) => match op {
            BinaryOp::Eq => Value::Bool(a == b),
            BinaryOp::Neq => Value::Bool(a != b),
            _ => eval_binary(op, lv.into_owned(), rv.into_owned())?,
        },
        _ => eval_binary(op, lv.into_owned(), rv.into_owned())?,
    };
    match narrow {
        Some(ty) => narrow_value(val, ty),
        None => Ok(val),
    }
}

/// Bind the parameters of a dynamic command if some are records, for `$1.*` and `($1).column`.
fn bind_records(text: &str, args: &[Slot]) -> SqlResult<Bound> {
    let names = (0..args.len()).map(|variable| {
        let named = Named {
            variable,
            maybe_record: matches!(args[variable].ty, Type::Record | Type::Row(..)),
            is_tsvector: matches!(
                &args[variable].ty,
                Type::Scalar(ty) if ty.data_type == DataType::TsVector
            ),
        };
        (format!("${}", variable + 1), named)
    });
    let scopes = Scopes {
        levels: vec![Scope {
            label: None,
            names: names.collect(),
        }],
        ..Scopes::default()
    };
    let tokens = tokenize(text).map_err(|(_, e)| e)?;
    let is_variable = |name: &str| scopes.resolve(&[name.to_string()]).is_some();
    let source = sql_text(text, &tokens, is_variable);
    let sql = Sql::new(0, source, SqlKind::Command, &scopes, false)?;
    let Some(late) = &sql.late else {
        return Ok(*sql.bound);
    };
    let columns = late.columns(args, &|v| format!("${}", v + 1))?;
    let by_variable = late.records.iter().copied().zip(columns);
    late.bind(&by_variable.collect(), &BTreeSet::new())
}

pub(super) fn returns_rows(stmt: &Statement) -> bool {
    match stmt {
        Statement::Query(_) | Statement::Show { .. } | Statement::Explain { .. } => true,
        Statement::Insert(s) => !s.returning.is_empty(),
        Statement::Update(s) => !s.returning.is_empty(),
        Statement::Delete(s) => !s.returning.is_empty(),
        Statement::Merge(s) => !s.returning.is_empty(),
        _ => false,
    }
}

/// Commands that a function can't run.
fn check_command(stmt: &Statement, is_dynamic: bool) -> SqlResult<()> {
    match stmt {
        Statement::Commit | Statement::Rollback { to_savepoint: None } if !is_dynamic => {
            Err(SqlError::Pg {
                code: "2D000",
                message: "invalid transaction termination".into(),
            })
        }
        Statement::Begin { .. }
        | Statement::Commit
        | Statement::Rollback { .. }
        | Statement::Savepoint(_)
        | Statement::ReleaseSavepoint(_) => {
            Err(SqlError::feature_not_supported(match is_dynamic {
                true => "EXECUTE of transaction commands is not implemented",
                false => "unsupported transaction command in PL/pgSQL",
            }))
        }
        Statement::CopyFromStdin { .. } | Statement::CopyToStdout { .. } => Err(
            SqlError::feature_not_supported("cannot COPY to/from client in PL/pgSQL"),
        ),
        _ => Ok(()),
    }
}

fn check_width(actual: usize, expected: usize, problem: &str) -> SqlResult<()> {
    if actual == expected {
        return Ok(());
    }
    Err(SqlError::Pg {
        code: "42804",
        message: problem.into(),
    }
    .with_detail(format!(
        "Number of returned columns ({actual}) does not match expected column count ({expected})."
    )))
}

fn push_line(context: &mut Option<String>, line: &str) {
    match context {
        Some(context) => {
            context.push('\n');
            context.push_str(line);
        }
        None => *context = Some(line.to_string()),
    }
}

fn error(code: &'static str, message: String, fields: ErrorFields) -> SqlError {
    match fields == ErrorFields::default() {
        true => SqlError::Pg { code, message },
        false => SqlError::Detailed(Box::new(DetailedError {
            code,
            message,
            fields,
        })),
    }
}

fn ambiguous(name: &str) -> SqlError {
    SqlError::Pg {
        code: "42702",
        message: format!("column reference \"{name}\" is ambiguous"),
    }
    .with_detail("It could refer to either a PL/pgSQL variable or a table column.")
}

fn no_field(record: &str, field: &str) -> SqlError {
    SqlError::Pg {
        code: "42703",
        message: format!("record \"{record}\" has no field \"{field}\""),
    }
}

fn not_assigned(record: &str) -> SqlError {
    SqlError::Pg {
        code: "55000",
        message: format!("record \"{record}\" is not assigned yet"),
    }
    .with_detail("The tuple structure of a not-yet-assigned record is indeterminate.")
}

fn not_a_row() -> SqlError {
    SqlError::Pg {
        code: "42804",
        message: "cannot return non-composite value from function returning composite type".into(),
    }
}

fn no_return(what: &str) -> SqlError {
    SqlError::Pg {
        code: "2F005",
        message: format!("control reached end of {what} without RETURN"),
    }
}

fn not_a_query() -> SqlError {
    SqlError::Pg {
        code: "42P11",
        message: "a command that returns no rows cannot be used as a query".into(),
    }
}

fn no_result() -> SqlError {
    SqlError::syntax("INTO used with a command that cannot return data")
}

fn outside_handler(statement: &str) -> SqlError {
    SqlError::Pg {
        code: "0Z002",
        message: format!("{statement} cannot be used outside an exception handler"),
    }
}

fn given_twice(option: &str) -> SqlError {
    SqlError::syntax(format!("RAISE option already specified: {option}"))
}

#[derive(Debug, Clone, Copy)]
enum EvalDirection {
    Next,
    Prior,
    First,
    Last,
    Absolute(i64),
    Relative(i64),
    ForwardCount(i64),
    ForwardAll,
    BackwardCount(i64),
    BackwardAll,
}

fn no_scroll_error() -> SqlError {
    SqlError::Pg {
        code: "55000",
        message: "cursor can only scan forward".into(),
    }
    .with_hint("Declare it with SCROLL option to enable backward scan.")
}

/// Move `cursor` according to `dir`. Returns `(fetched_row, row_count)`.
fn step_cursor(
    cursor: &mut OpenCursor,
    dir: EvalDirection,
    is_fetch: bool,
) -> SqlResult<(Option<Vec<Value>>, u64)> {
    let n = cursor.rows.len() as isize;
    let row_at = |pos: isize, rows: &[Vec<Value>]| -> Option<Vec<Value>> {
        if is_fetch && pos >= 0 && (pos as usize) < rows.len() {
            Some(rows[pos as usize].clone())
        } else {
            None
        }
    };
    match dir {
        EvalDirection::Next => {
            let next = cursor.pos + 1;
            if next >= 0 && next < n {
                cursor.pos = next;
                Ok((row_at(next, &cursor.rows), 1))
            } else {
                cursor.pos = n;
                Ok((None, 0))
            }
        }
        EvalDirection::Prior => {
            if !cursor.scrollable {
                return Err(no_scroll_error());
            }
            let prev = cursor.pos - 1;
            if prev >= 0 && prev < n {
                cursor.pos = prev;
                Ok((row_at(prev, &cursor.rows), 1))
            } else {
                cursor.pos = -1;
                Ok((None, 0))
            }
        }
        EvalDirection::First => {
            if !cursor.scrollable {
                return Err(no_scroll_error());
            }
            if n > 0 {
                cursor.pos = 0;
                Ok((row_at(0, &cursor.rows), 1))
            } else {
                cursor.pos = 0;
                Ok((None, 0))
            }
        }
        EvalDirection::Last => {
            if !cursor.scrollable {
                return Err(no_scroll_error());
            }
            if n > 0 {
                cursor.pos = n - 1;
                Ok((row_at(n - 1, &cursor.rows), 1))
            } else {
                cursor.pos = 0;
                Ok((None, 0))
            }
        }
        EvalDirection::Absolute(count) => {
            if !cursor.scrollable {
                return Err(no_scroll_error());
            }
            if count == 0 {
                cursor.pos = -1;
                return Ok((None, 0));
            }
            let target = if count > 0 {
                (count as i128) - 1
            } else {
                (n as i128) + (count as i128)
            };
            if target < 0 {
                cursor.pos = -1;
                Ok((None, 0))
            } else if target >= n as i128 {
                cursor.pos = n;
                Ok((None, 0))
            } else {
                let pos = target as isize;
                cursor.pos = pos;
                Ok((row_at(pos, &cursor.rows), 1))
            }
        }
        EvalDirection::Relative(count) => {
            if count <= 0 && !cursor.scrollable {
                return Err(no_scroll_error());
            }
            let target = (cursor.pos as i128) + (count as i128);
            if target < 0 {
                cursor.pos = -1;
                Ok((None, 0))
            } else if target >= n as i128 {
                cursor.pos = n;
                Ok((None, 0))
            } else {
                let pos = target as isize;
                cursor.pos = pos;
                Ok((row_at(pos, &cursor.rows), 1))
            }
        }
        EvalDirection::ForwardCount(count) => {
            if count == 0 {
                if is_fetch {
                    let on_row = cursor.pos >= 0 && cursor.pos < n;
                    return Ok((row_at(cursor.pos, &cursor.rows), u64::from(on_row)));
                }
                return Ok((None, 0));
            }
            if count < 0 {
                if !cursor.scrollable {
                    return Err(no_scroll_error());
                }
                let abs = -(count as i128);
                return step_backward_count(cursor, abs, is_fetch);
            }
            step_forward_count(cursor, count as i128, is_fetch)
        }
        EvalDirection::BackwardCount(count) => {
            if !cursor.scrollable {
                return Err(no_scroll_error());
            }
            if count == 0 {
                if is_fetch {
                    let on_row = cursor.pos >= 0 && cursor.pos < n;
                    return Ok((row_at(cursor.pos, &cursor.rows), u64::from(on_row)));
                }
                return Ok((None, 0));
            }
            if count < 0 {
                let abs = -(count as i128);
                return step_forward_count(cursor, abs, is_fetch);
            }
            step_backward_count(cursor, count as i128, is_fetch)
        }
        EvalDirection::ForwardAll => {
            let avail = (n - (cursor.pos + 1)).max(0) as u64;
            cursor.pos = n;
            Ok((None, avail))
        }
        EvalDirection::BackwardAll => {
            if !cursor.scrollable {
                return Err(no_scroll_error());
            }
            let avail = cursor.pos.clamp(0, n) as u64;
            cursor.pos = -1;
            Ok((None, avail))
        }
    }
}

fn step_forward_count(
    cursor: &mut OpenCursor,
    count: i128,
    is_fetch: bool,
) -> SqlResult<(Option<Vec<Value>>, u64)> {
    if is_fetch {
        if count != 1 {
            return Err(SqlError::syntax("FETCH cannot return multiple rows"));
        }
        return step_cursor(cursor, EvalDirection::Next, true);
    }
    let n = cursor.rows.len() as isize;
    let avail = (n - (cursor.pos + 1)).max(0) as i128;
    if count <= avail {
        cursor.pos += count as isize;
        Ok((None, count as u64))
    } else {
        cursor.pos = n;
        Ok((None, avail as u64))
    }
}

fn step_backward_count(
    cursor: &mut OpenCursor,
    count: i128,
    is_fetch: bool,
) -> SqlResult<(Option<Vec<Value>>, u64)> {
    if is_fetch {
        if count != 1 {
            return Err(SqlError::syntax("FETCH cannot return multiple rows"));
        }
        return step_cursor(cursor, EvalDirection::Prior, true);
    }
    let n = cursor.rows.len() as isize;
    let avail = cursor.pos.clamp(0, n) as i128;
    if count <= avail {
        cursor.pos -= count as isize;
        Ok((None, count as u64))
    } else {
        cursor.pos = -1;
        Ok((None, avail as u64))
    }
}
