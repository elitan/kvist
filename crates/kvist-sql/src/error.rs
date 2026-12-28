use kvist_store::StoreError;
use thiserror::Error;

use crate::catalog::TableSchema;
use crate::eval::pg_quote_ident;
use crate::types::Value;

pub type SqlResult<T> = std::result::Result<T, SqlError>;

/// SQL error carrying a standard 5-character PostgreSQL SQLSTATE code.
#[derive(Debug, Error)]
pub enum SqlError {
    #[error("{message}")]
    Pg { code: &'static str, message: String },

    /// Like `Pg`, with the optional fields that PostgreSQL sends along with some errors.
    #[error("{}", .0.message)]
    Detailed(Box<DetailedError>),

    /// A scan left out a column that the statement needs after all. That is a bug, and the statement
    /// runs again with all columns.
    #[error("a column was used but not read")]
    ColumnNotRead {
        table_id: u32,
        /// Its position in the table.
        column: u16,
    },

    /// Query memory budget (`work_mem`, branch-tier cap, or global cap) exceeded (SQLSTATE `53200`).
    #[error("{0}")]
    OutOfMemory(String),

    #[error("{}", format_store_error(.0))]
    Store(#[from] StoreError),
}

fn format_store_error(err: &StoreError) -> String {
    match err {
        StoreError::QuotaExceeded { .. } | StoreError::ReadOnly | StoreError::Fenced { .. } => {
            err.to_string()
        }
        other => format!("storage error: {other}"),
    }
}

#[derive(Debug)]
pub struct DetailedError {
    pub code: &'static str,
    pub message: String,
    pub fields: ErrorFields,
}

/// What an error is about, for clients to act on without parsing its message.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct ErrorFields {
    pub detail: Option<String>,
    pub hint: Option<String>,
    pub schema: Option<String>,
    pub table: Option<String>,
    pub column: Option<String>,
    pub constraint: Option<String>,
    /// Where it happened, like a line of the input of `COPY`.
    pub context: Option<String>,
    /// The function of PostgreSQL that reports it. Some drivers go by that.
    pub routine: Option<&'static str>,
}

impl SqlError {
    /// Construct the internal unwind signal asking the wire server to offload the current statement.
    /// Always sets the thread-local sticky flag so any accidental error-swallow is detected.
    #[inline]
    pub fn needs_offload() -> Self {
        kvist_store::mark_offload_triggered();
        Self::Store(StoreError::NeedsOffload)
    }

    /// Returns `true` if this error is the internal inline-to-offload unwind signal.
    #[inline]
    pub fn is_needs_offload(&self) -> bool {
        matches!(self, Self::Store(StoreError::NeedsOffload))
    }

    /// Rebuilds a `Pg` or `Detailed` error from saved SQLSTATE, message and optional fields.
    pub(crate) fn from_parts(
        code: &'static str,
        message: String,
        fields: Option<&ErrorFields>,
    ) -> Self {
        match fields {
            Some(fields) => Self::Detailed(Box::new(DetailedError {
                code,
                message,
                fields: fields.clone(),
            })),
            None => Self::Pg { code, message },
        }
    }

    /// The optional fields, if there are any.
    pub fn fields(&self) -> Option<&ErrorFields> {
        match self {
            Self::Detailed(e) => Some(&e.fields),
            _ => None,
        }
    }

    fn with(self, set: impl FnOnce(&mut ErrorFields)) -> Self {
        let mut detailed = match self {
            Self::Pg { code, message } => Box::new(DetailedError {
                code,
                message,
                fields: ErrorFields::default(),
            }),
            Self::OutOfMemory(message) => Box::new(DetailedError {
                code: "53200",
                message,
                fields: ErrorFields::default(),
            }),
            Self::Detailed(e) => e,
            Self::Store(_) | Self::ColumnNotRead { .. } => return self,
        };
        set(&mut detailed.fields);
        Self::Detailed(detailed)
    }

    /// With `change` for all texts in it.
    pub(crate) fn map_text(mut self, change: &dyn Fn(&str) -> String) -> Self {
        match &mut self {
            Self::Pg { message, .. } | Self::OutOfMemory(message) => *message = change(message),
            Self::Detailed(e) => {
                e.message = change(&e.message);
                let f = &mut e.fields;
                for text in [&mut f.detail, &mut f.hint, &mut f.table, &mut f.context] {
                    *text = text.as_deref().map(change);
                }
            }
            Self::Store(_) | Self::ColumnNotRead { .. } => {}
        }
        self
    }

    /// A duplicate key that an index has while it is built is no fault of the row.
    pub(crate) fn of_new_index(mut self) -> Self {
        if let Self::Detailed(e) = &mut self
            && e.code == "23505"
        {
            let constraint = "duplicate key value violates unique constraint";
            e.message = (e.message).replacen(constraint, "could not create unique index", 1);
            if let Some(detail) = &mut e.fields.detail {
                *detail = detail.replace(" already exists.", " is duplicated.");
            }
        }
        self
    }

    pub fn with_detail(self, detail: impl Into<String>) -> Self {
        self.with(|f| f.detail = Some(detail.into()))
    }

    pub fn with_hint(self, hint: impl Into<String>) -> Self {
        self.with(|f| f.hint = Some(hint.into()))
    }

    pub fn with_routine(self, routine: &'static str) -> Self {
        self.with(|f| f.routine = Some(routine))
    }

    pub(crate) fn in_context(self, set: impl FnOnce(&mut Option<String>)) -> Self {
        self.with(|f| set(&mut f.context))
    }

    pub fn on_table(self, table: &TableSchema) -> Self {
        self.with(|f| {
            f.schema = Some(table.schema.clone());
            f.table = Some(table.name.clone());
        })
    }

    pub fn on_column(self, table: &TableSchema, column: &str) -> Self {
        (self.on_table(table)).with(|f| f.column = Some(column.to_string()))
    }

    pub fn on_constraint(self, table: &TableSchema, constraint: &str) -> Self {
        (self.on_table(table)).with(|f| f.constraint = Some(constraint.to_string()))
    }

    pub fn syntax(msg: impl Into<String>) -> Self {
        Self::Pg {
            code: "42601",
            message: msg.into(),
        }
    }

    pub fn undefined_table(name: &str) -> Self {
        Self::Pg {
            code: "42P01",
            message: format!("relation \"{name}\" does not exist"),
        }
    }

    pub fn duplicate_table(name: &str) -> Self {
        Self::Pg {
            code: "42P07",
            message: format!("relation \"{name}\" already exists"),
        }
    }

    pub fn matview_not_populated(name: &str) -> Self {
        Self::Pg {
            code: "55000",
            message: format!("materialized view \"{name}\" has not been populated"),
        }
        .with_hint("Use the REFRESH MATERIALIZED VIEW command.")
    }

    pub fn cannot_change_matview(name: &str) -> Self {
        Self::Pg {
            code: "42809",
            message: format!("cannot change materialized view \"{name}\""),
        }
    }

    pub(crate) fn duplicate_constraint(name: &str, table: &str) -> Self {
        Self::Pg {
            code: "42710",
            message: format!("constraint \"{name}\" for relation \"{table}\" already exists"),
        }
    }

    pub fn undefined_column(name: &str) -> Self {
        Self::Pg {
            code: "42703",
            message: format!("column \"{name}\" does not exist"),
        }
    }

    /// `table` is a name in the query.
    pub fn undefined_column_in(table: &str, column: &str) -> Self {
        Self::Pg {
            code: "42703",
            message: format!("column {table}.{column} does not exist"),
        }
    }

    pub fn duplicate_column(name: &str) -> Self {
        Self::Pg {
            code: "42701",
            message: format!("column \"{name}\" specified more than once"),
        }
    }

    /// A `DROP` that would break something else.
    pub fn still_needed(object: impl std::fmt::Display, detail: String) -> Self {
        Self::Pg {
            code: "2BP01",
            message: format!("cannot drop {object} because other objects depend on it"),
        }
        .with_detail(detail)
        .with_hint("Use DROP ... CASCADE to drop the dependent objects too.")
    }

    /// The same for a `DROP` of all of `objects`.
    pub fn all_still_needed(objects: &[String], detail: String) -> Self {
        if let [object] = objects {
            return Self::still_needed(object, detail);
        }
        Self::Pg {
            code: "2BP01",
            message: "cannot drop desired object(s) because other objects depend on them".into(),
        }
        .with_detail(detail)
        .with_hint("Use DROP ... CASCADE to drop the dependent objects too.")
    }

    pub fn missing_from_clause(table: &str) -> Self {
        Self::Pg {
            code: "42P01",
            message: format!("missing FROM-clause entry for table \"{table}\""),
        }
    }

    /// `column` of a table that exists.
    pub fn undefined_column_of(table: &str, column: &str) -> Self {
        Self::Pg {
            code: "42703",
            message: format!("column \"{column}\" of relation \"{table}\" does not exist"),
        }
    }

    pub fn duplicate_column_of(table: &str, column: &str) -> Self {
        Self::Pg {
            code: "42701",
            message: format!("column \"{column}\" of relation \"{table}\" already exists"),
        }
    }

    /// `row` has no value in `column`.
    pub fn not_null_violation(table: &TableSchema, column: &str, row: &[Value]) -> Self {
        Self::Pg {
            code: "23502",
            message: format!(
                "null value in column \"{column}\" of relation \"{}\" violates not-null constraint",
                table.name
            ),
        }
        .with_detail(failing_row(table, row))
        .on_column(table, column)
    }

    /// A row that is in `table` already has no value in `column`.
    pub fn contains_nulls(table: &TableSchema, column: &str) -> Self {
        Self::Pg {
            code: "23502",
            message: format!(
                "column \"{column}\" of relation \"{}\" contains null values",
                table.name
            ),
        }
        .on_column(table, column)
    }

    /// `detail` says which key is missing or still needed.
    pub fn foreign_key_violation(
        message: String,
        detail: String,
        table: &TableSchema,
        constraint: &str,
    ) -> Self {
        Self::Pg {
            code: "23503",
            message,
        }
        .with_detail(detail)
        .on_constraint(table, constraint)
    }

    pub fn check_violation(table: &TableSchema, constraint: &str, row: &[Value]) -> Self {
        Self::Pg {
            code: "23514",
            message: format!(
                "new row for relation \"{}\" violates check constraint \"{constraint}\"",
                table.name
            ),
        }
        .with_detail(failing_row(table, row))
        .on_constraint(table, constraint)
    }

    /// `key` names the columns and values, like `(id)=(1)`.
    pub fn duplicate_key(table: &TableSchema, constraint: &str, key: &str) -> Self {
        Self::Pg {
            code: "23505",
            message: format!("duplicate key value violates unique constraint \"{constraint}\""),
        }
        .with_detail(format!("Key {key} already exists."))
        .on_constraint(table, constraint)
    }

    pub fn invalid_value(msg: impl Into<String>) -> Self {
        Self::Pg {
            code: "22P02",
            message: msg.into(),
        }
    }

    pub fn numeric_overflow(message: String) -> Self {
        Self::Pg {
            code: "22003",
            message,
        }
    }

    pub fn out_of_range(ty: &str) -> Self {
        Self::Pg {
            code: "22003",
            message: format!("{ty} out of range"),
        }
    }

    pub fn undefined_operator(signature: String) -> Self {
        let hint = "No operator matches the given name and argument types. You might need to add \
                    explicit type casts.";
        Self::no_operator(&signature, hint)
    }

    /// For an operator with one operand, like `- text`.
    pub fn undefined_prefix_operator(signature: String) -> Self {
        let hint = "No operator matches the given name and argument type. You might need to add \
                    an explicit type cast.";
        Self::no_operator(&signature, hint)
    }

    fn no_operator(signature: &str, hint: &str) -> Self {
        Self::Pg {
            code: "42883",
            message: format!("operator does not exist: {signature}"),
        }
        .with_hint(hint)
    }

    pub fn float_range(what: &str) -> Self {
        Self::Pg {
            code: "22003",
            message: format!("value out of range: {what}"),
        }
    }

    pub fn datetime_range(msg: impl Into<String>) -> Self {
        Self::Pg {
            code: "22008",
            message: msg.into(),
        }
    }

    pub fn too_complex() -> Self {
        Self::Pg {
            code: "54001",
            message: "statement is nested too deeply".into(),
        }
    }

    pub fn serialization_failure() -> Self {
        Self::Pg {
            code: "40001",
            message: "could not serialize access due to concurrent update".into(),
        }
    }

    pub fn division_by_zero() -> Self {
        Self::Pg {
            code: "22012",
            message: "division by zero".into(),
        }
    }

    pub fn feature_not_supported(msg: impl Into<String>) -> Self {
        Self::Pg {
            code: "0A000",
            message: msg.into(),
        }
    }

    pub fn invalid_tx_state(msg: impl Into<String>) -> Self {
        Self::Pg {
            code: "25000",
            message: msg.into(),
        }
    }

    pub fn out_of_memory(msg: impl Into<String>) -> Self {
        Self::OutOfMemory(msg.into())
    }

    pub fn internal(msg: impl Into<String>) -> Self {
        Self::Pg {
            code: "XX000",
            message: msg.into(),
        }
    }

    pub fn sqlstate(&self) -> &'static str {
        match self {
            Self::Pg { code, .. } => code,
            Self::OutOfMemory(_) => "53200",
            Self::Detailed(e) => e.code,
            Self::Store(StoreError::MergeConflict { .. }) => "40001",
            Self::Store(StoreError::Deadlock) => "40P01",
            Self::Store(StoreError::BranchNotFound(_) | StoreError::SnapshotNotFound(_)) => "3D000",
            Self::Store(
                StoreError::BranchAlreadyExists(_) | StoreError::SnapshotAlreadyExists(_),
            ) => "42P04",
            Self::Store(StoreError::KeyTooLarge { .. }) => "54000",
            Self::Store(StoreError::QuotaExceeded { .. }) => "53100",
            Self::Store(StoreError::ReadOnly | StoreError::Fenced { .. }) => "25006",
            Self::Store(StoreError::Poisoned(_)) => "58030",
            Self::Store(StoreError::HistoryPruned { .. }) => "72000",
            Self::Store(_) | Self::ColumnNotRead { .. } => "XX000",
        }
    }
}

/// The longest value shown of a failing row, in bytes.
const MAX_SHOWN_VALUE: usize = 64;

fn failing_row(table: &TableSchema, row: &[Value]) -> String {
    let show = |(v, column): (&Value, &crate::ast::ColumnDef)| {
        if v.is_null() {
            return "null".to_string();
        }
        let mut text = v.to_column_text(&column.data_type);
        if text.len() > MAX_SHOWN_VALUE {
            text.truncate(text.floor_char_boundary(MAX_SHOWN_VALUE));
            text.push_str("...");
        }
        text
    };
    let shown: Vec<_> = row.iter().zip(&table.columns).map(show).collect();
    format!("Failing row contains ({}).", shown.join(", "))
}

/// `(a, b)=(1, x)`, as in the details of errors about keys.
pub(crate) fn describe_key(
    table: &TableSchema,
    columns: &[usize],
    row: &[Value],
    quoted: bool,
) -> String {
    let name = |&c: &usize| {
        let name = &table.columns[c].name;
        if quoted {
            pg_quote_ident(name)
        } else {
            name.clone()
        }
    };
    let names: Vec<_> = columns.iter().map(name).collect();
    let value = |&c: &usize| match &row[c] {
        Value::Null => "null".to_string(),
        v => v.to_column_text(&table.columns[c].data_type),
    };
    let values: Vec<_> = columns.iter().map(value).collect();
    format!("({})=({})", names.join(", "), values.join(", "))
}
