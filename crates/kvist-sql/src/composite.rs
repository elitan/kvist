//! Composite types: `CREATE TYPE name AS (...)`, and rows as values.

use std::cmp::Ordering;
use std::sync::Arc;

use serde::{Deserialize, Serialize};

use crate::ast::ColumnDef;
use crate::catalog::{ColumnInfo, type_name_in};
use crate::error::{SqlError, SqlResult};
use crate::eval::{pg_quote_ident, value_to_json};
use crate::types::{DataType, Value};

/// A composite type, as the catalog stores it.
#[derive(Debug, Clone, PartialEq, Eq, Hash, Serialize, Deserialize)]
pub struct CompositeSchema {
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub comment: Option<String>,
    /// From the same numbers as those of tables.
    pub id: u32,
    pub schema: String,
    pub name: String,
    pub fields: Vec<RowField>,
}

#[derive(Debug, Clone, PartialEq, Eq, Hash, Serialize, Deserialize)]
pub struct RowField {
    pub name: String,
    pub data_type: DataType,
    /// The name of an enum or composite type, like [`ColumnDef::type_display`].
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub type_name: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub numeric_precision: Option<u16>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub numeric_scale: Option<u16>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub char_max_length: Option<u32>,
}

/// The type of a row. Without a name and known fields it is a `record`, like that of `ROW(1, 'a')`.
#[derive(Debug, Clone, PartialEq, Eq, Hash, Default, Serialize, Deserialize)]
#[serde(from = "Option<CompositeSchema>", into = "Option<CompositeSchema>")]
pub struct RowType(Option<Arc<CompositeSchema>>);

/// The value of a composite type.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct Row {
    ty: RowType,
    values: Vec<Value>,
}

impl From<Option<CompositeSchema>> for RowType {
    fn from(schema: Option<CompositeSchema>) -> Self {
        Self(schema.map(Arc::new))
    }
}

impl From<RowType> for Option<CompositeSchema> {
    fn from(ty: RowType) -> Self {
        ty.0.map(Arc::unwrap_or_clone)
    }
}

impl From<&ColumnDef> for RowField {
    fn from(c: &ColumnDef) -> Self {
        Self {
            name: c.name.clone(),
            data_type: c.data_type.clone(),
            type_name: c.type_display.clone(),
            numeric_precision: c.numeric_precision,
            numeric_scale: c.numeric_scale,
            char_max_length: c.char_max_length,
        }
    }
}

impl From<&ColumnInfo> for RowField {
    fn from(c: &ColumnInfo) -> Self {
        Self::of_type(&c.name, c.data_type.clone())
    }
}

impl From<Row> for Value {
    fn from(row: Row) -> Self {
        Self::Row(Box::new(row))
    }
}

impl RowField {
    pub(crate) fn of_type(name: &str, data_type: DataType) -> Self {
        Self {
            name: name.into(),
            data_type,
            type_name: None,
            numeric_precision: None,
            numeric_scale: None,
            char_max_length: None,
        }
    }

    /// The field as a column, for what works with those of tables.
    pub fn column(&self) -> ColumnDef {
        ColumnDef {
            comment: None,
            name: self.name.clone(),
            data_type: self.data_type.clone(),
            nullable: true,
            primary_key: false,
            unique: false,
            auto_increment: false,
            default_expr: None,
            check_expr: None,
            references: None,
            numeric_precision: self.numeric_precision,
            numeric_scale: self.numeric_scale,
            type_display: self.type_name.clone(),
            is_domain: false,
            char_max_length: self.char_max_length,
            generated_expr: None,
            identity: None,
            sequence_options: None,
            missing: None,
            missing_value: None,
        }
    }

    fn coerce(&self, value: Value) -> SqlResult<Value> {
        crate::executor::coerce_column_value(value, &self.column())
    }
}

impl RowType {
    pub const RECORD: Self = Self(None);

    pub fn named(mut schema: CompositeSchema) -> Self {
        // Comments belong to the catalog entry, never to the identity of a value's type.
        schema.comment = None;
        Self(Some(Arc::new(schema)))
    }

    /// The type of the rows of a table or query, which has no name here.
    pub(crate) fn of_fields(fields: Vec<RowField>) -> Self {
        Self::named(CompositeSchema {
            comment: None,
            id: 0,
            schema: "pg_catalog".into(),
            name: "record".into(),
            fields,
        })
    }

    pub(crate) fn of_columns(columns: &[ColumnInfo]) -> Self {
        Self::of_fields(columns.iter().map(Into::into).collect())
    }

    /// The definition, unless this is a `record`.
    pub fn schema(&self) -> Option<&CompositeSchema> {
        self.0.as_deref()
    }

    pub fn is_record(&self) -> bool {
        self.0.is_none()
    }

    /// The fields. None are known for a `record`.
    pub fn fields(&self) -> &[RowField] {
        self.schema().map_or(&[], |s| &s.fields)
    }

    pub fn field(&self, name: &str) -> SqlResult<&RowField> {
        let i = self.position(name)?;
        Ok(&self.fields()[i])
    }

    fn position(&self, name: &str) -> SqlResult<usize> {
        let is_it = |f: &RowField| f.name.eq_ignore_ascii_case(name);
        (self.fields().iter().position(is_it)).ok_or_else(|| SqlError::Pg {
            code: "42703",
            message: match self.schema().filter(|s| s.id != 0) {
                Some(_) => {
                    let ty = self.display_name();
                    format!("column \"{name}\" not found in data type {ty}")
                }
                None => format!("could not identify column \"{name}\" in record data type"),
            },
        })
    }

    /// The name for messages and `format_type`, with its schema unless that is `public`.
    pub fn display_name(&self) -> String {
        let Some(s) = self.schema().filter(|s| s.id != 0) else {
            return "record".into();
        };
        let name = pg_quote_ident(&s.name);
        match s.schema.eq_ignore_ascii_case("public") {
            true => name,
            false => format!("{}.{name}", pg_quote_ident(&s.schema)),
        }
    }

    pub fn name(&self) -> &str {
        self.schema().map_or("record", |s| &s.name)
    }

    /// Whether a value of this type has one of type `other` in it.
    pub(crate) fn contains(&self, other: &CompositeSchema) -> bool {
        (self.fields().iter()).any(|f| match f.data_type.composite() {
            Some(ty) => ty.is(other) || ty.contains(other),
            None => false,
        })
    }

    /// The type as it is after `of`, which it may be or have in it, has lost a field.
    pub(crate) fn without_field(&self, of: &CompositeSchema, position: usize) -> Self {
        let Some(schema) = &self.0 else {
            return self.clone();
        };
        let mut schema = CompositeSchema::clone(schema);
        if self.is(of) {
            schema.fields.remove(position);
        } else {
            for f in &mut schema.fields {
                f.data_type = f.data_type.without_field(of, position);
            }
        }
        Self::named(schema)
    }

    /// The fields as columns of a query.
    pub(crate) fn columns(&self) -> Vec<ColumnInfo> {
        let column = |f: &RowField| ColumnInfo {
            name: f.name.clone(),
            data_type: f.data_type.clone(),
            own_oid: None,
        };
        self.fields().iter().map(column).collect()
    }

    pub(crate) fn is(&self, other: &CompositeSchema) -> bool {
        self.schema().is_some_and(|s| s.id == other.id)
    }
}

impl CompositeSchema {
    /// The name that columns and the like have for the type: without `public`.
    pub fn column_type_name(&self) -> String {
        type_name_in(&self.schema, &self.name)
    }
}

impl Row {
    /// A row of the type `record`.
    pub fn record(values: Vec<Value>) -> Self {
        Self {
            ty: RowType::RECORD,
            values,
        }
    }

    /// `values` must have the types of the fields of `ty`.
    pub(crate) fn new(ty: RowType, values: Vec<Value>) -> Self {
        Self { ty, values }
    }

    pub fn row_type(&self) -> &RowType {
        &self.ty
    }

    pub fn values(&self) -> &[Value] {
        &self.values
    }

    pub(crate) fn values_mut(&mut self) -> &mut [Value] {
        &mut self.values
    }

    pub fn into_values(self) -> Vec<Value> {
        self.values
    }

    pub fn field(&self, name: &str) -> SqlResult<&Value> {
        let i = self.ty.position(name)?;
        Ok(self.values.get(i).unwrap_or(&Value::Null))
    }

    /// `IS NULL` and `IS NOT NULL` are about all fields, so both can be false.
    pub(crate) fn is_null_test(&self, negated: bool) -> bool {
        self.values.iter().all(|v| v.is_null() != negated)
    }

    /// Fields are `NULL` or equal in the same way as the items of arrays.
    pub(crate) fn compare(&self, other: &Self) -> Ordering {
        self.values.cmp(&other.values)
    }

    /// The text for a column of type `ty`, which may know more about the fields.
    pub(crate) fn to_text(&self, ty: &RowType) -> String {
        let fields = match ty.is_record() {
            true => self.ty.fields(),
            false => ty.fields(),
        };
        row_text(self.values.iter().enumerate().map(|(i, v)| {
            (!v.is_null()).then(|| match fields.get(i) {
                Some(f) => v.to_column_text(&f.data_type),
                None => v.to_pg_text(),
            })
        }))
    }

    /// As an object. The fields of a `record` are called `f1`, `f2` and so on.
    pub(crate) fn into_json(self) -> serde_json::Value {
        let names = self.ty.fields();
        let values = self.values.into_iter().enumerate().map(|(i, v)| {
            let name = (names.get(i)).map_or_else(|| format!("f{}", i + 1), |f| f.name.clone());
            (name, value_to_json(v))
        });
        serde_json::Value::Object(values.collect())
    }
}

/// Positions of the columns that the name of a table stands for, which is its whole row. A table
/// further out may have the same name, but comes later.
pub(crate) fn whole_row<'a>(
    columns: &'a [(Option<String>, String)],
    table: &'a str,
) -> impl Iterator<Item = usize> + 'a {
    let is_of_table = move |(q, _): &(Option<String>, String)| {
        q.as_deref().is_some_and(|q| q.eq_ignore_ascii_case(table))
    };
    let start = columns
        .iter()
        .position(is_of_table)
        .unwrap_or(columns.len());
    (columns[start..].iter().enumerate())
        .take_while(move |(_, c)| is_of_table(c))
        .filter(move |(i, _)| !crate::ctid::hidden(columns, start + i))
        .map(move |(i, _)| start + i)
}

/// `ty` or `ty[]`
pub(crate) fn composite_type(ty: RowType, is_array: bool) -> DataType {
    match is_array {
        true => DataType::Array(Box::new(DataType::Composite(ty))),
        false => DataType::Composite(ty),
    }
}

/// Convert a value other than NULL to a composite type.
pub(crate) fn cast_to_row(value: &Value, ty: &RowType) -> SqlResult<Value> {
    let values = match value {
        Value::Row(row) if ty.is_record() || row.ty == *ty => return Ok(value.clone()),
        Value::Row(row) => {
            let detail = match row.values.len().cmp(&ty.fields().len()) {
                Ordering::Less => Some("Input has too few columns."),
                Ordering::Greater => Some("Input has too many columns."),
                Ordering::Equal => None,
            };
            if let Some(detail) = detail {
                let target = DataType::Composite(ty.clone());
                return Err(value.cannot_cast(&target).with_detail(detail));
            }
            row.values.clone()
        }
        Value::Text(_) if ty.is_record() => {
            return Err(SqlError::feature_not_supported(
                "input of anonymous composite types is not implemented",
            ));
        }
        Value::Text(text) => {
            let fields = parse_row(text, ty.fields().len()).map_err(|problem| {
                let message = format!("malformed record literal: \"{text}\"");
                SqlError::invalid_value(message).with_detail(problem)
            })?;
            let value = |field: Option<String>| field.map_or(Value::Null, Value::Text);
            fields.into_iter().map(value).collect()
        }
        _ => return Err(value.cannot_cast(&DataType::Composite(ty.clone()))),
    };
    let values = (ty.fields().iter().zip(values))
        .map(|(field, value)| field.coerce(value))
        .collect::<SqlResult<_>>()?;
    Ok(Row::new(ty.clone(), values).into())
}

/// Give the rows in a stored value their types, which are not stored with them.
pub(crate) fn restore_type(value: &mut Value, ty: &DataType) {
    match (value, ty) {
        (Value::Row(row), DataType::Composite(ty)) => {
            for (value, field) in row.values.iter_mut().zip(ty.fields()) {
                restore_type(value, &field.data_type);
            }
            row.values.resize(ty.fields().len(), Value::Null);
            row.ty = ty.clone();
        }
        (Value::Array(items), DataType::Array(item)) => {
            items.iter_mut().for_each(|v| restore_type(v, item));
        }
        _ => {}
    }
}

/// Take a field out of all rows of type `of` in `value`, which is of type `ty`. The rows have no type
/// after that, see [`restore_type`].
pub(crate) fn drop_field(value: &mut Value, ty: &DataType, of: &CompositeSchema, position: usize) {
    match (value, ty) {
        (Value::Row(row), DataType::Composite(ty)) => {
            for (value, field) in row.values.iter_mut().zip(ty.fields()) {
                drop_field(value, &field.data_type, of, position);
            }
            if ty.is(of) && position < row.values.len() {
                row.values.remove(position);
            }
            row.ty = RowType::RECORD;
        }
        (Value::Array(items), DataType::Array(item)) => {
            (items.iter_mut()).for_each(|v| drop_field(v, item, of, position));
        }
        _ => {}
    }
}

/// Like `(1,"a b",)`, where `None` is NULL.
pub(crate) fn row_text(fields: impl Iterator<Item = Option<String>>) -> String {
    let mut out = String::from("(");
    for (i, text) in fields.enumerate() {
        if i > 0 {
            out.push(',');
        }
        let Some(text) = text else { continue };
        let special = |c: char| c.is_whitespace() || "(),\"\\".contains(c);
        if !text.is_empty() && !text.contains(special) {
            out.push_str(&text);
            continue;
        }
        out.push('"');
        for c in text.chars() {
            if matches!(c, '"' | '\\') {
                out.push(c);
            }
            out.push(c);
        }
        out.push('"');
    }
    out.push(')');
    out
}

/// The opposite of [`row_text`], for a type with `count` fields. Fails with what is wrong.
fn parse_row(text: &str, count: usize) -> Result<Vec<Option<String>>, &'static str> {
    const END: &str = "Unexpected end of input.";
    let rest = text.trim_start().strip_prefix('(');
    let mut chars = rest.ok_or("Missing left parenthesis.")?.chars().peekable();
    let mut fields = Vec::with_capacity(count);
    if count == 0 && chars.next_if_eq(&')').is_some() {
        return match chars.all(char::is_whitespace) {
            true => Ok(fields),
            false => Err("Junk after right parenthesis."),
        };
    }
    loop {
        let mut field = None;
        let mut is_quoted = false;
        loop {
            match *chars.peek().ok_or(END)? {
                ',' | ')' if !is_quoted => break,
                _ => {}
            }
            let field: &mut String = field.get_or_insert_default();
            match chars.next().ok_or(END)? {
                '\\' => field.push(chars.next().ok_or(END)?),
                '"' if is_quoted && chars.next_if_eq(&'"').is_some() => field.push('"'),
                '"' => is_quoted = !is_quoted,
                c => field.push(c),
            }
        }
        fields.push(field);
        if fields.len() > count {
            return Err("Too many columns.");
        }
        if chars.next() == Some(')') {
            break;
        }
    }
    if !chars.all(char::is_whitespace) {
        return Err("Junk after right parenthesis.");
    }
    match fields.len() < count {
        true => Err("Too few columns."),
        false => Ok(fields),
    }
}

/// For `(expr).name` where `expr` is of type `ty`.
pub(crate) fn not_composite(name: &str, ty: &DataType) -> SqlError {
    let ty = ty.pg_display_name();
    SqlError::Pg {
        code: "42809",
        message: format!(
            "column notation .{name} applied to type {ty}, which is not a composite type"
        ),
    }
}

/// `(value).name`
#[inline(never)]
pub(crate) fn eval_field(value: Value, name: &str) -> SqlResult<Value> {
    match value {
        Value::Null => Ok(Value::Null),
        Value::Row(row) => row.field(name).cloned(),
        other => Err(not_composite(name, &other.data_type())),
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn rows_survive_their_text() {
        let field = |s: &str| Some(s.to_string());
        for fields in [
            vec![field("1"), None, field("")],
            vec![field("a b"), field("say \"hi\""), field("back\\slash")],
            vec![field("(1,2)"), field(","), field(")")],
        ] {
            let text = row_text(fields.iter().cloned());
            assert_eq!(parse_row(&text, 3).as_ref(), Ok(&fields), "{text}");
        }
        assert_eq!(row_text([field("1"), None].into_iter()), "(1,)");
    }

    #[test]
    fn malformed_rows_are_errors() {
        for (text, problem) in [
            ("1,2)", "Missing left parenthesis."),
            ("(1)", "Too few columns."),
            ("(1,2,3)", "Too many columns."),
            ("(1,2) x", "Junk after right parenthesis."),
            ("(1,\"2)", "Unexpected end of input."),
            ("(1,2", "Unexpected end of input."),
        ] {
            assert_eq!(parse_row(text, 2), Err(problem), "{text}");
        }
        assert_eq!(parse_row("()", 0), Ok(Vec::new()));
    }
}
