use serde::{Deserialize, Serialize};

use crate::builtins::{is_builtin, is_volatile_builtin};
use crate::composite::RowField;
use crate::multimodal::VectorMetric;
use crate::plpgsql::{TriggerEvent, TriggerLevel, TriggerTime};
use crate::types::{DataType, Value};
use kvist_store::TableLockMode;

#[derive(Debug, Clone, Copy, PartialEq, Eq, Default, Serialize, Deserialize)]
pub enum IsolationLevel {
    #[default]
    ReadCommitted,
    RepeatableRead,
    Serializable,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
pub enum RowLockMode {
    Update,
    NoKeyUpdate,
    Share,
    KeyShare,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
pub enum LockWaitPolicy {
    Wait,
    NoWait,
    SkipLocked,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct LockClause {
    pub mode: RowLockMode,
    pub of_tables: Vec<String>,
    pub wait: LockWaitPolicy,
}

#[derive(Debug, Clone)]
pub enum CommentTarget {
    Relation {
        kind: String,
        schema: Option<String>,
        name: String,
        column: Option<String>,
    },
    Schema(String),
    Type {
        schema: Option<String>,
        name: String,
        domain: bool,
    },
    Function(Option<FunctionKind>, FunctionRef),
}

#[derive(Debug, Clone)]
pub enum Statement {
    Comment {
        target: CommentTarget,
        comment: Option<String>,
    },
    Query(Query),
    CreateDatabase {
        name: String,
        if_not_exists: bool,
        template: Option<String>,
    },
    DropDatabase {
        name: String,
        if_exists: bool,
    },
    CreateSchema {
        name: String,
        if_not_exists: bool,
        /// The `CREATE` statements that follow without a semicolon.
        elements: Vec<Statement>,
    },
    DropSchema {
        name: String,
        if_exists: bool,
        cascade: bool,
    },
    CreateTable(CreateTableStmt),
    CreateTableAs(CreateTableAsStmt),
    DropTables {
        names: Vec<(Option<String>, String)>,
        if_exists: bool,
        cascade: bool,
    },
    Truncate {
        tables: Vec<(Option<String>, String)>,
        cascade: bool,
        restart_identity: bool,
    },
    CopyFromStdin {
        schema: Option<String>,
        table: String,
        columns: Option<Vec<String>>,
        format: CopyFormat,
    },
    CopyToStdout {
        source: CopySource,
        format: CopyFormat,
    },
    CreateSequence {
        schema: Option<String>,
        name: String,
        if_not_exists: bool,
        options: SequenceOptions,
    },
    AlterSequence {
        schema: Option<String>,
        name: String,
        if_exists: bool,
        action: AlterSequenceAction,
    },
    DropSequences {
        names: Vec<(Option<String>, String)>,
        if_exists: bool,
        cascade: bool,
    },
    AlterEnum {
        schema: Option<String>,
        name: String,
        action: AlterEnumAction,
    },
    Vacuum,
    VacuumAnalyze {
        verbose: bool,
        targets: Vec<AnalyzeTarget>,
    },
    Analyze {
        verbose: bool,
        targets: Vec<AnalyzeTarget>,
    },
    /// Define a SQL-level prepared statement (`PREPARE name [(types)] AS stmt`).
    Prepare(Box<PrepareStmt>),
    /// Execute a prepared statement (`EXECUTE name [(args)]`).
    Execute {
        name: String,
        args: Vec<Expr>,
    },
    /// Forget a prepared statement, or all of them.
    Deallocate(Option<String>),
    ResetAll,
    DiscardAll,
    DiscardPlans,
    AlterTable {
        schema: Option<String>,
        name: String,
        if_exists: bool,
        actions: Vec<AlterTableAction>,
    },
    CreateIndex(CreateIndexStmt),
    DropIndex {
        schema: Option<String>,
        name: String,
        if_exists: bool,
        concurrently: bool,
    },
    RenameIndex {
        schema: Option<String>,
        name: String,
        if_exists: bool,
        new: String,
    },
    Reindex {
        target: ReindexTarget,
        concurrently: bool,
        verbose: bool,
        tablespace: Option<String>,
    },
    CreateView {
        schema: Option<String>,
        name: String,
        or_replace: bool,
        query: Box<Query>,
    },
    DropViews {
        names: Vec<(Option<String>, String)>,
        if_exists: bool,
        cascade: bool,
    },
    CreateMaterializedView(CreateMaterializedViewStmt),
    RefreshMaterializedView {
        schema: Option<String>,
        name: String,
        concurrently: bool,
        with_data: bool,
    },
    DropMaterializedViews {
        names: Vec<(Option<String>, String)>,
        if_exists: bool,
        cascade: bool,
    },
    AlterMaterializedView {
        schema: Option<String>,
        name: String,
        if_exists: bool,
        action: AlterMaterializedViewAction,
    },
    CreateEnum {
        schema: Option<String>,
        name: String,
        variants: Vec<String>,
    },
    /// `CREATE TYPE name AS (field type, ...)`
    CreateComposite {
        schema: Option<String>,
        name: String,
        fields: Vec<RowField>,
    },
    DropType {
        schema: Option<String>,
        name: String,
        if_exists: bool,
        cascade: bool,
    },
    CreateDomain(Box<CreateDomainStmt>),
    AlterDomain {
        schema: Option<String>,
        name: String,
        action: AlterDomainAction,
    },
    DropDomains {
        names: Vec<(Option<String>, String)>,
        if_exists: bool,
        cascade: bool,
    },
    CreateFunction(Box<CreateFunctionStmt>),
    Call(CallStmt),
    Do(DoStmt),
    LockTables(LockTablesStmt),
    CreateTrigger(Box<CreateTriggerStmt>),
    DropTrigger {
        name: String,
        schema: Option<String>,
        table: String,
        if_exists: bool,
    },
    CreatePolicy(Box<CreatePolicyStmt>),
    AlterPolicy(Box<AlterPolicyStmt>),
    DropPolicy {
        name: String,
        schema: Option<String>,
        table: String,
        if_exists: bool,
    },
    DropFunctions {
        /// `None` for `DROP ROUTINE`, which takes either.
        kind: Option<FunctionKind>,
        functions: Vec<FunctionRef>,
        if_exists: bool,
        cascade: bool,
    },
    Insert(InsertStmt),
    Update(UpdateStmt),
    Delete(DeleteStmt),
    Merge(Box<MergeStmt>),
    Begin {
        isolation: Option<IsolationLevel>,
        read_only: Option<bool>,
    },
    Commit,
    Rollback {
        to_savepoint: Option<String>,
    },
    Savepoint(String),
    ReleaseSavepoint(String),
    CreateExtensions {
        names: Vec<String>,
        if_not_exists: bool,
        schema: Option<String>,
        version: Option<String>,
    },
    DropExtensions {
        names: Vec<String>,
        if_exists: bool,
        cascade: bool,
    },
    Set {
        name: String,
        value: String,
        is_local: bool,
    },
    Show {
        name: String,
    },
    Listen {
        channel: String,
    },
    Unlisten {
        channel: Option<String>,
    },
    Notify {
        channel: String,
        payload: Option<String>,
    },
    SetConstraints {
        /// Empty means `ALL`.
        names: Vec<(Option<String>, String)>,
        deferred: bool,
    },
    Explain {
        analyze: bool,
        inner: Box<Statement>,
    },
    Empty,
}

/// `CALL name(args)`
#[derive(Debug, Clone)]
pub struct CallStmt {
    /// Also the schema, as in [`Expr::Function`].
    pub name: String,
    /// Those for `OUT` arguments as well.
    pub args: Vec<Expr>,
}

/// `DO [LANGUAGE lang] code`
#[derive(Debug, Clone)]
pub struct DoStmt {
    pub language: Option<String>,
    pub body: String,
}

/// `LOCK [TABLE] a, b [IN mode MODE] [NOWAIT]`
#[derive(Debug, Clone)]
pub struct LockTablesStmt {
    pub tables: Vec<(Option<String>, String)>,
    pub mode: TableLockMode,
    pub nowait: bool,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Default, Serialize, Deserialize)]
pub enum FunctionKind {
    #[default]
    Function,
    Procedure,
}

impl FunctionKind {
    /// As in error messages.
    pub fn name(self) -> &'static str {
        match self {
            Self::Function => "function",
            Self::Procedure => "procedure",
        }
    }
}

/// `CREATE [OR REPLACE] FUNCTION`, or the same for a `PROCEDURE`.
#[derive(Debug, Clone)]
pub struct CreateFunctionStmt {
    pub kind: FunctionKind,
    pub schema: Option<String>,
    pub name: String,
    pub or_replace: bool,
    pub args: Vec<FunctionArg>,
    /// `None` if it follows from the `OUT` arguments.
    pub returns: Option<FunctionReturns>,
    pub language: String,
    pub body: String,
    pub options: FunctionOptions,
    /// Names in `SET name FROM CURRENT`, whose values are looked up when the function is created.
    pub current_settings: Vec<String>,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct FunctionArg {
    #[serde(default)]
    pub name: Option<String>,
    #[serde(default)]
    pub mode: FunctionArgMode,
    pub ty: FunctionType,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub default: Option<Expr>,
}

impl FunctionArg {
    /// Whether a caller passes a value for it.
    pub fn is_input(&self) -> bool {
        !matches!(self.mode, FunctionArgMode::Out | FunctionArgMode::Table)
    }

    pub fn is_output(&self) -> bool {
        !matches!(self.mode, FunctionArgMode::In | FunctionArgMode::Variadic)
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Default, Serialize, Deserialize)]
pub enum FunctionArgMode {
    #[default]
    In,
    Out,
    InOut,
    /// The last one, an array of all further values.
    Variadic,
    /// A column of `RETURNS TABLE (...)`.
    Table,
}

/// The type of an argument or a result. As in PostgreSQL, `varchar(10)` has no length here.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct FunctionType {
    pub data_type: DataType,
    /// The name of a type that is not built in: an enum, a table whose rows are meant, `record`,
    /// `void` or `trigger`.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub name: Option<String>,
    /// `[schema.]table.column%TYPE`, until the function is created.
    #[serde(skip)]
    pub column: Option<Vec<String>>,
}

impl FunctionType {
    pub fn is(&self, name: &str) -> bool {
        self.name.as_deref() == Some(name)
    }
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub enum FunctionReturns {
    One(FunctionType),
    /// Also `RETURNS TABLE (...)`, whose columns are arguments.
    SetOf(FunctionType),
}

impl FunctionReturns {
    pub fn ty(&self) -> &FunctionType {
        match self {
            Self::One(ty) | Self::SetOf(ty) => ty,
        }
    }
}

#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct FunctionOptions {
    #[serde(default)]
    pub volatility: Volatility,
    /// `STRICT`: the result is NULL if any argument is.
    #[serde(default)]
    pub strict: bool,
    #[serde(default)]
    pub security_definer: bool,
    #[serde(default)]
    pub leakproof: bool,
    #[serde(default)]
    pub parallel: ParallelSafety,
    /// `SET name = value`: settings while the function runs.
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub settings: Vec<(String, String)>,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Default, Serialize, Deserialize)]
pub enum Volatility {
    #[default]
    Volatile,
    Stable,
    Immutable,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Default, Serialize, Deserialize)]
pub enum ParallelSafety {
    #[default]
    Unsafe,
    Restricted,
    Safe,
}

#[derive(Debug, Clone)]
pub struct CreateTriggerStmt {
    pub name: String,
    pub or_replace: bool,
    /// The table or view.
    pub schema: Option<String>,
    pub table: String,
    pub time: TriggerTime,
    pub level: TriggerLevel,
    pub events: TriggerEvents,
    /// The names in `REFERENCING OLD TABLE AS a NEW TABLE AS b`.
    pub old_table: Option<String>,
    pub new_table: Option<String>,
    /// `WHEN (...)`
    pub condition: Option<Expr>,
    pub function_schema: Option<String>,
    pub function: String,
    pub args: Vec<String>,
}

/// What a trigger waits for.
#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct TriggerEvents {
    #[serde(default)]
    pub insert: bool,
    #[serde(default)]
    pub update: bool,
    #[serde(default)]
    pub delete: bool,
    #[serde(default)]
    pub truncate: bool,
    /// `UPDATE OF a, b`. Empty for all columns.
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub columns: Vec<String>,
}

impl TriggerEvents {
    pub fn includes(&self, event: TriggerEvent) -> bool {
        match event {
            TriggerEvent::Insert => self.insert,
            TriggerEvent::Update => self.update,
            TriggerEvent::Delete => self.delete,
            TriggerEvent::Truncate => self.truncate,
        }
    }
}

/// A function that `DROP FUNCTION` names.
#[derive(Debug, Clone)]
pub struct FunctionRef {
    pub schema: Option<String>,
    pub name: String,
    /// `None` without parentheses. Then there must be only one with this name.
    pub args: Option<Vec<FunctionArg>>,
}

/// What `COPY ... TO STDOUT` sends.
#[derive(Debug, Clone)]
pub enum CopySource {
    Table {
        schema: Option<String>,
        table: String,
        columns: Option<Vec<String>>,
    },
    Query(Box<Query>),
}

/// The options of `COPY`. All special characters are ASCII.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct CopyFormat {
    pub delimiter: u8,
    /// Stands for `NULL`.
    pub null: String,
    /// Stands for the default of a column.
    pub default: Option<String>,
    pub header: CopyHeader,
    /// `None` for the text format.
    pub csv: Option<CsvFormat>,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Default)]
pub enum CopyHeader {
    #[default]
    None,
    Present,
    /// The names have to be those of the columns.
    Match,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct CsvFormat {
    pub quote: u8,
    pub escape: u8,
    pub force_quote: ColumnChoice,
    pub force_not_null: ColumnChoice,
    pub force_null: ColumnChoice,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub enum ColumnChoice {
    All,
    Only(Vec<String>),
}

impl ColumnChoice {
    pub fn includes(&self, name: &str) -> bool {
        match self {
            Self::All => true,
            Self::Only(names) => names.iter().any(|n| n.eq_ignore_ascii_case(name)),
        }
    }
}

/// The options of `CREATE SEQUENCE` and `ALTER SEQUENCE` that are given.
#[derive(Debug, Clone, Default)]
pub struct SequenceOptions {
    pub data_type: Option<DataType>,
    pub start: Option<i64>,
    /// `RESTART` without a value is `Some(None)`.
    pub restart: Option<Option<i64>>,
    pub increment: Option<i64>,
    /// `NO MINVALUE` is `Some(None)`.
    pub min_value: Option<Option<i64>>,
    pub max_value: Option<Option<i64>>,
    pub cycle: Option<bool>,
    pub cache: Option<i64>,
    /// `OWNED BY NONE` is `Some(None)`.
    pub owned_by: Option<Option<SequenceOwner>>,
    /// `SEQUENCE NAME` of an identity column.
    pub name: Option<(Option<String>, String)>,
}

#[derive(Debug, Clone)]
pub struct SequenceOwner {
    pub schema: Option<String>,
    pub table: String,
    pub column: String,
}

#[derive(Debug, Clone)]
pub enum AlterSequenceAction {
    Set(Box<SequenceOptions>),
    Rename(String),
    SetSchema(String),
}

#[derive(Debug, Clone)]
pub enum AlterEnumAction {
    AddValue {
        value: String,
        if_not_exists: bool,
        position: Option<EnumPosition>,
    },
    RenameValue {
        from: String,
        to: String,
    },
    Rename(String),
    /// Nothing that has a meaning here, like a new owner.
    Nothing,
}

#[derive(Debug, Clone)]
pub enum EnumPosition {
    Before(String),
    After(String),
}

#[derive(Debug, Clone)]
pub struct CreateDomainStmt {
    pub schema: Option<String>,
    pub name: String,
    pub base_type: DataType,
    pub base_type_name: Option<String>,
    pub char_max_length: Option<u32>,
    pub numeric_precision: Option<u16>,
    pub numeric_scale: Option<u16>,
    pub default_expr: Option<Expr>,
    pub not_null: bool,
    pub checks: Vec<(Option<String>, Expr)>,
}

#[derive(Debug, Clone)]
pub enum AlterDomainAction {
    SetDefault(Expr),
    DropDefault,
    SetNotNull,
    DropNotNull,
    AddCheck {
        name: Option<String>,
        expr: Expr,
        not_valid: bool,
    },
    ValidateConstraint(String),
    DropConstraint {
        name: String,
        if_exists: bool,
        cascade: bool,
    },
    RenameConstraint {
        old_name: String,
        new_name: String,
    },
    RenameTo(String),
    SetSchema(String),
    /// No-op actions like `OWNER TO`.
    Nothing,
}

impl Statement {
    /// True if running this can never change data, schema, settings of others, locks or the live
    /// queries of clients. Data-modifying CTEs are only allowed at the top level of a query.
    pub fn is_read_only(&self) -> bool {
        match self {
            Self::Query(q) => {
                q.with.iter().all(|c| matches!(c.body, CteBody::Query(_)))
                    // Going through the serialized form reaches every nested expression and query,
                    // also in parts of the syntax tree that are added later.
                    && serde_json::to_value(q).is_ok_and(|q| !locks_or_calls(&q, true, &changes_state))
            }
            Self::CopyToStdout {
                source: CopySource::Query(q),
                ..
            } => Self::Query((**q).clone()).is_read_only(),
            Self::CopyToStdout { .. } => true,
            Self::Explain { inner, .. } => inner.is_read_only(),
            Self::Show { .. } | Self::Deallocate(_) | Self::DiscardPlans | Self::Empty => true,
            _ => false,
        }
    }
}

impl Query {
    /// Is `FOR UPDATE`, or a lock like it, all that keeps this from being read-only?
    pub(crate) fn only_locks_rows(&self) -> bool {
        self.with
            .iter()
            .all(|c| matches!(c.body, CteBody::Query(_)))
            && serde_json::to_value(self).is_ok_and(|q| {
                locks_or_calls(&q, true, &|_| false) && !locks_or_calls(&q, false, &changes_state)
            })
    }

    /// Schema and name of the tables, views and `WITH` queries that this names, also in subqueries,
    /// and whether it reads them `AS OF` another time.
    pub fn table_names(&self) -> Vec<(Option<String>, String, bool)> {
        // Like in `is_read_only`, this reaches every nested query.
        serde_json::to_value(self).map_or(Vec::new(), |query| table_names(&query))
    }
}

/// See [`Query::table_names`]. This is for any part of a serialized query.
fn table_names(node: &serde_json::Value) -> Vec<(Option<String>, String, bool)> {
    fn collect(node: &serde_json::Value, out: &mut Vec<(Option<String>, String, bool)>) {
        match node {
            serde_json::Value::Array(items) => items.iter().for_each(|n| collect(n, out)),
            serde_json::Value::Object(fields) => {
                if let Some(table) = fields.get("Table")
                    && let Some(name) = table["name"].as_str()
                {
                    let schema = table["schema"].as_str().map(Into::into);
                    out.push((schema, name.into(), !table["as_of"].is_null()));
                }
                fields.values().for_each(|n| collect(n, out));
            }
            _ => {}
        }
    }
    let mut names = Vec::new();
    collect(node, &mut names);
    names
}

/// The tables and views that a part of a query reads, as in [`Query::table_names`], if it locks no rows
/// and calls only functions for which it makes no difference that they run again, or never. Also looks
/// into subqueries, but not into views.
pub(crate) fn reads_if_repeatable(
    part: &impl Serialize,
) -> Option<Vec<(Option<String>, String, bool)>> {
    // A function with a schema may only have the name of one that is built in.
    let is_own = |name: &str| name.contains('.') && !name.starts_with("pg_catalog.");
    let differs = |n: &str| {
        let bare = n.rsplit('.').next().unwrap_or(n);
        is_own(n) || changes_state(n) || is_volatile_builtin(bare)
    };
    // Like in `is_read_only`, this reaches every nested query.
    let part = serde_json::to_value(part).ok()?;
    (!locks_or_calls(&part, true, &differs)).then(|| table_names(&part))
}

/// Whether a serialized query locks rows, if `locks` is true, or calls a function that `is_wanted` is
/// true for. That gets the name in lower case.
fn locks_or_calls(node: &serde_json::Value, locks: bool, is_wanted: &dyn Fn(&str) -> bool) -> bool {
    use serde_json::Value;
    match node {
        Value::Array(items) => items.iter().any(|n| locks_or_calls(n, locks, is_wanted)),
        Value::Object(fields) => fields.iter().any(|(key, value)| {
            let here = match key.as_str() {
                "locking" => locks && !value.is_null(),
                "Function" => value["name"]
                    .as_str()
                    .is_some_and(|name| is_wanted(&name.to_ascii_lowercase())),
                _ => false,
            };
            here || locks_or_calls(value, locks, is_wanted)
        }),
        _ => false,
    }
}

/// Whether a function changes shared state.
fn changes_state(name: &str) -> bool {
    let name = name.rsplit('.').next().unwrap_or_default();
    name.contains("advisory_")
        || name.starts_with("kvist_register_")
        || name.starts_with("kvist_unregister_")
        || matches!(name, "nextval" | "setval" | "set_config" | "set_limit")
        // Only the catalog could tell.
        || !is_builtin(name)
}

#[derive(Debug, Clone)]
pub struct CreateTableStmt {
    pub schema: Option<String>,
    pub name: String,
    pub if_not_exists: bool,
    pub columns: Vec<ColumnDef>,
    pub table_constraints: Vec<TableConstraint>,
    pub likes: Vec<TableLike>,
}

#[derive(Debug, Clone)]
pub struct CreateTableAsStmt {
    pub schema: Option<String>,
    pub name: String,
    pub if_not_exists: bool,
    pub columns: Vec<String>,
    pub query: Box<Query>,
    pub with_data: bool,
}

#[derive(Debug, Clone)]
pub struct CreateMaterializedViewStmt {
    pub schema: Option<String>,
    pub name: String,
    pub if_not_exists: bool,
    pub columns: Vec<String>,
    pub query: Box<Query>,
    pub with_data: bool,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub enum AlterMaterializedViewAction {
    RenameTo(String),
    RenameColumn { old: String, new: String },
    SetSchema(String),
    Nothing,
}

#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct LikeOptions {
    pub defaults: bool,
    pub constraints: bool,
    pub indexes: bool,
    pub identity: bool,
    pub generated: bool,
}

#[derive(Debug, Clone)]
pub struct TableLike {
    pub schema: Option<String>,
    pub table: String,
    pub options: LikeOptions,
    /// Number of regular `ColumnDef`s parsed before this `LIKE` clause, to preserve column order.
    pub insert_at: usize,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct ColumnDef {
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub comment: Option<String>,
    pub name: String,
    pub data_type: DataType,
    pub nullable: bool,
    pub primary_key: bool,
    pub unique: bool,
    /// `SERIAL` or identity. A stored column only has this if it was created before there were
    /// sequences: its values then come from a counter of the table.
    pub auto_increment: bool,
    pub default_expr: Option<Expr>,
    pub check_expr: Option<Expr>,
    pub references: Option<ForeignKeyRef>,
    /// Also the length of `varchar(n)`.
    #[serde(default)]
    pub numeric_precision: Option<u16>,
    #[serde(default)]
    pub numeric_scale: Option<u16>,
    #[serde(default)]
    pub type_display: Option<String>,
    /// True when `type_display` names a user-defined `DOMAIN` type.
    #[serde(default, skip_serializing_if = "std::ops::Not::not")]
    pub is_domain: bool,
    #[serde(default)]
    pub char_max_length: Option<u32>,
    /// `GENERATED ALWAYS AS (...) STORED`
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub generated_expr: Option<Expr>,
    /// Whether this is an identity column. Its default is then the next value of its sequence.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub identity: Option<Identity>,
    /// Encoded value (`encode_value` bytes as lowercase hex) for rows stored before this column
    /// was added. Untouched by later `SET DEFAULT` / `DROP DEFAULT`.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub missing: Option<String>,
    /// Pre-decoded value of [`Self::missing`], filled once on catalog load.
    #[serde(skip)]
    pub missing_value: Option<Value>,
    /// Options of the sequence to create for a new `SERIAL` or identity column.
    #[serde(skip)]
    pub sequence_options: Option<Box<SequenceOptions>>,
}

impl ColumnDef {
    /// Record the value that older short rows take for this column.
    pub fn set_missing(&mut self, value: Value) {
        self.missing = Some(crate::types::encode_missing_value(&value));
        self.missing_value = Some(value);
    }
}

/// `GENERATED ... AS IDENTITY`
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
pub enum Identity {
    Always,
    ByDefault,
}

/// `INSERT ... OVERRIDING ... VALUE`
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
pub enum Overriding {
    /// Take the given values, even for `GENERATED ALWAYS`.
    System,
    /// Ignore the given values of identity columns.
    User,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Default, Serialize, Deserialize)]
pub enum ForeignKeyAction {
    #[default]
    NoAction,
    Restrict,
    Cascade,
    SetNull,
    SetDefault,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct ForeignKeyRef {
    #[serde(default)]
    pub schema: Option<String>,
    pub table: String,
    /// `None` is the primary key of `table`.
    pub column: Option<String>,
    #[serde(default)]
    pub on_delete: ForeignKeyAction,
    #[serde(default)]
    pub on_update: ForeignKeyAction,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub enum TableConstraint {
    PrimaryKey {
        name: Option<String>,
        columns: Vec<String>,
        /// The columns of `INCLUDE`.
        #[serde(default)]
        include: Vec<String>,
        #[serde(default, skip_serializing_if = "std::ops::Not::not")]
        deferrable: bool,
        #[serde(default, skip_serializing_if = "std::ops::Not::not")]
        initially_deferred: bool,
    },
    Unique {
        name: Option<String>,
        columns: Vec<String>,
        #[serde(default)]
        include: Vec<String>,
        /// `NULLS NOT DISTINCT`
        #[serde(default, skip_serializing_if = "std::ops::Not::not")]
        nulls_not_distinct: bool,
        #[serde(default, skip_serializing_if = "std::ops::Not::not")]
        deferrable: bool,
        #[serde(default, skip_serializing_if = "std::ops::Not::not")]
        initially_deferred: bool,
    },
    ForeignKey {
        name: Option<String>,
        columns: Vec<String>,
        #[serde(default)]
        ref_schema: Option<String>,
        ref_table: String,
        ref_columns: Vec<String>,
        #[serde(default)]
        on_delete: ForeignKeyAction,
        /// The columns of `ON DELETE SET ... (columns)`. Nothing if there is no such list.
        #[serde(default, skip_serializing_if = "Vec::is_empty")]
        on_delete_columns: Vec<String>,
        #[serde(default)]
        on_update: ForeignKeyAction,
        #[serde(default, skip_serializing_if = "std::ops::Not::not")]
        not_valid: bool,
        #[serde(default, skip_serializing_if = "std::ops::Not::not")]
        deferrable: bool,
        #[serde(default, skip_serializing_if = "std::ops::Not::not")]
        initially_deferred: bool,
    },
    Check {
        name: Option<String>,
        expr: Expr,
        #[serde(default, skip_serializing_if = "std::ops::Not::not")]
        not_valid: bool,
    },
}

#[derive(Debug, Clone)]
#[allow(clippy::large_enum_variant)]
pub enum AlterTableAction {
    AddColumn {
        col: ColumnDef,
        /// Those of the column that `col` can't hold, because they have a name.
        constraints: Vec<TableConstraint>,
        if_not_exists: bool,
    },
    DropColumn {
        name: String,
        if_exists: bool,
        cascade: bool,
    },
    RenameColumn {
        old: String,
        new: String,
    },
    RenameTable(String),
    AddPrimaryKey(Vec<String>),
    AlterColumnSetNotNull(String),
    AlterColumnDropNotNull(String),
    AlterColumnSetDefault {
        name: String,
        expr: Expr,
    },
    AlterColumnDropDefault(String),
    /// `ADD GENERATED ... AS IDENTITY`
    AlterColumnAddIdentity {
        name: String,
        identity: Identity,
        options: Box<SequenceOptions>,
    },
    /// `SET GENERATED ...`, `SET <sequence option>` and `RESTART`
    AlterColumnSetIdentity {
        name: String,
        identity: Option<Identity>,
        options: Box<SequenceOptions>,
    },
    AlterColumnDropIdentity {
        name: String,
        if_exists: bool,
    },
    /// `SET EXPRESSION AS (...)`
    AlterColumnSetExpression {
        name: String,
        expr: Expr,
    },
    AlterColumnDropExpression {
        name: String,
        if_exists: bool,
    },
    /// Nothing that has a meaning here, like a new owner.
    Nothing,
    AlterColumnType {
        name: String,
        data_type: DataType,
        numeric_precision: Option<u16>,
        numeric_scale: Option<u16>,
        type_display: Option<String>,
        char_max_length: Option<u32>,
        using: Option<Expr>,
    },
    AddConstraint(TableConstraint),
    DropConstraint {
        name: String,
        if_exists: bool,
        cascade: bool,
    },
    ValidateConstraint(String),
    AlterConstraint {
        name: String,
        deferrable: bool,
        initially_deferred: bool,
    },
    RenameConstraint {
        old: String,
        new: String,
    },
    SetTriggerEnabled {
        target: TriggerTarget,
        enabled: bool,
    },
    EnableRowLevelSecurity,
    DisableRowLevelSecurity,
    ForceRowLevelSecurity,
    NoForceRowLevelSecurity,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Default, Serialize, Deserialize)]
pub enum PolicyCommand {
    #[default]
    All,
    Select,
    Insert,
    Update,
    Delete,
}

impl PolicyCommand {
    pub fn pg_name(self) -> &'static str {
        match self {
            Self::All => "ALL",
            Self::Select => "SELECT",
            Self::Insert => "INSERT",
            Self::Update => "UPDATE",
            Self::Delete => "DELETE",
        }
    }

    pub fn pg_polcmd(self) -> &'static str {
        match self {
            Self::All => "*",
            Self::Select => "r",
            Self::Insert => "a",
            Self::Update => "w",
            Self::Delete => "d",
        }
    }
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub enum PolicyRoleSpec {
    Public,
    CurrentRole,
    CurrentUser,
    SessionUser,
    Named(String),
}

#[derive(Debug, Clone)]
pub struct CreatePolicyStmt {
    pub name: String,
    pub schema: Option<String>,
    pub table: String,
    pub permissive: bool,
    pub command: PolicyCommand,
    pub roles: Vec<PolicyRoleSpec>,
    pub using_expr: Option<Expr>,
    pub with_check_expr: Option<Expr>,
}

#[derive(Debug, Clone)]
pub enum AlterPolicyAction {
    Rename(String),
    Modify {
        roles: Option<Vec<PolicyRoleSpec>>,
        using_expr: Option<Box<Expr>>,
        with_check_expr: Option<Box<Expr>>,
    },
}

#[derive(Debug, Clone)]
pub struct AlterPolicyStmt {
    pub name: String,
    pub schema: Option<String>,
    pub table: String,
    pub action: AlterPolicyAction,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct AnalyzeTarget {
    pub schema: Option<String>,
    pub table: String,
    pub columns: Vec<String>,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub enum ReindexTarget {
    Index {
        schema: Option<String>,
        name: String,
    },
    Table {
        schema: Option<String>,
        name: String,
    },
    Schema(String),
    Database(String),
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub enum TriggerTarget {
    Named(String),
    All,
    User,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
pub enum IndexMethod {
    BTree,
    Gin,
    Bm25,
    Hnsw,
    /// Over spatial types. It has no entries, and queries do not use it.
    Gist,
}

impl AlterTableAction {
    /// Whether this may read or write all rows or a whole index, so that it takes long.
    pub fn may_take_long(&self) -> bool {
        match self {
            Self::AddColumn { .. }
            | Self::DropColumn { .. }
            | Self::AddPrimaryKey(_)
            | Self::AlterColumnSetNotNull(_)
            | Self::AlterColumnSetExpression { .. }
            | Self::AlterColumnType { .. }
            | Self::AddConstraint(_)
            | Self::DropConstraint { .. }
            | Self::ValidateConstraint(_) => true,
            Self::RenameColumn { .. }
            | Self::RenameTable(_)
            | Self::AlterColumnDropNotNull(_)
            | Self::AlterColumnSetDefault { .. }
            | Self::AlterColumnDropDefault(_)
            | Self::AlterColumnAddIdentity { .. }
            | Self::AlterColumnSetIdentity { .. }
            | Self::AlterColumnDropIdentity { .. }
            | Self::AlterColumnDropExpression { .. }
            | Self::Nothing
            | Self::AlterConstraint { .. }
            | Self::RenameConstraint { .. }
            | Self::SetTriggerEnabled { .. }
            | Self::EnableRowLevelSecurity
            | Self::DisableRowLevelSecurity
            | Self::ForceRowLevelSecurity
            | Self::NoForceRowLevelSecurity => false,
        }
    }
}

impl IndexMethod {
    pub fn name(self) -> &'static str {
        match self {
            Self::BTree => "btree",
            Self::Gin => "gin",
            Self::Bm25 => "bm25",
            Self::Hnsw => "hnsw",
            Self::Gist => "gist",
        }
    }
}

#[derive(Debug, Clone)]
pub struct CreateIndexStmt {
    pub schema: Option<String>,
    pub name: String,
    pub table: String,
    pub columns: Vec<String>,
    pub expressions: Vec<Expr>,
    /// The columns of `INCLUDE`.
    pub include: Vec<String>,
    pub nulls_not_distinct: bool,
    pub where_clause: Option<Expr>,
    pub unique: bool,
    pub if_not_exists: bool,
    /// Do not make those wait who write to the table, if possible.
    pub concurrently: bool,
    pub method: IndexMethod,
    /// Distance an HNSW index is built for.
    pub metric: VectorMetric,
    /// See [`crate::catalog::IndexSchema::access_method`].
    pub access_method: Option<String>,
    /// See [`crate::catalog::IndexSchema::operator_classes`].
    pub operator_classes: Vec<String>,
}

impl CreateIndexStmt {
    /// The access method as PostgreSQL shows it.
    pub fn method_name(&self) -> &str {
        self.access_method.as_deref().unwrap_or(self.method.name())
    }
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct InsertStmt {
    #[serde(default)]
    pub with: Vec<Cte>,
    #[serde(default)]
    pub recursive: bool,
    #[serde(default)]
    pub schema: Option<String>,
    pub table: String,
    #[serde(default)]
    pub alias: Option<String>,
    pub columns: Option<Vec<String>>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub overriding: Option<Overriding>,
    pub source: InsertSource,
    pub on_conflict: Option<OnConflict>,
    pub returning: Vec<SelectItem>,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub enum InsertSource {
    Values(Vec<Vec<Expr>>),
    Query(Box<Query>),
    DefaultValues,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct OnConflict {
    #[serde(default)]
    pub constraint_name: Option<String>,
    pub target_columns: Vec<String>,
    #[serde(default)]
    pub target_where: Option<Expr>,
    pub action: OnConflictAction,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub enum OnConflictAction {
    DoNothing,
    DoUpdate {
        assignments: Vec<(String, Expr)>,
        where_clause: Option<Expr>,
    },
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct UpdateStmt {
    #[serde(default)]
    pub with: Vec<Cte>,
    #[serde(default)]
    pub recursive: bool,
    #[serde(default)]
    pub schema: Option<String>,
    pub table: String,
    pub alias: Option<String>,
    pub assignments: Vec<(String, Expr)>,
    #[serde(default)]
    pub from: Vec<TableFactor>,
    #[serde(default)]
    pub from_joins: Vec<Join>,
    pub where_clause: Option<Expr>,
    pub returning: Vec<SelectItem>,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct DeleteStmt {
    #[serde(default)]
    pub with: Vec<Cte>,
    #[serde(default)]
    pub recursive: bool,
    #[serde(default)]
    pub schema: Option<String>,
    pub table: String,
    pub alias: Option<String>,
    #[serde(default)]
    pub using: Vec<TableFactor>,
    #[serde(default)]
    pub using_joins: Vec<Join>,
    pub where_clause: Option<Expr>,
    pub returning: Vec<SelectItem>,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct MergeStmt {
    #[serde(default)]
    pub with: Vec<Cte>,
    #[serde(default)]
    pub recursive: bool,
    #[serde(default)]
    pub schema: Option<String>,
    pub table: String,
    pub alias: Option<String>,
    pub source: TableFactor,
    pub on: Expr,
    pub clauses: Vec<MergeWhenClause>,
    pub returning: Vec<SelectItem>,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
pub enum MergeMatchKind {
    Matched,
    NotMatchedByTarget,
    NotMatchedBySource,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct MergeWhenClause {
    pub match_kind: MergeMatchKind,
    pub condition: Option<Expr>,
    pub action: MergeAction,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub enum MergeAction {
    Update {
        assignments: Vec<(String, Expr)>,
    },
    Delete,
    Insert {
        columns: Option<Vec<String>>,
        overriding: Option<Overriding>,
        values: Option<Vec<Expr>>,
    },
    DoNothing,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub enum CteBody {
    Query(Box<Query>),
    Insert(Box<InsertStmt>),
    Update(Box<UpdateStmt>),
    Delete(Box<DeleteStmt>),
}

#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(try_from = "StoredCte")]
pub struct Cte {
    pub name: String,
    pub columns: Vec<String>,
    pub body: CteBody,
    /// Written as `AS MATERIALIZED`, so nothing from outside may change how it runs.
    #[serde(skip_serializing_if = "std::ops::Not::not")]
    pub materialized: bool,
}

/// A CTE in a view. Before it could write, it had a `query` in place of the `body`.
#[derive(Deserialize)]
struct StoredCte {
    name: String,
    columns: Vec<String>,
    body: Option<CteBody>,
    query: Option<Box<Query>>,
    #[serde(default)]
    materialized: bool,
}

impl TryFrom<StoredCte> for Cte {
    type Error = &'static str;

    fn try_from(cte: StoredCte) -> Result<Self, Self::Error> {
        let old = || cte.query.map(CteBody::Query);
        Ok(Self {
            body: cte.body.or_else(old).ok_or("a CTE without a body")?,
            name: cte.name,
            columns: cte.columns,
            materialized: cte.materialized,
        })
    }
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct Query {
    pub with: Vec<Cte>,
    #[serde(default)]
    pub recursive: bool,
    pub body: SetExpr,
    pub order_by: Vec<OrderByExpr>,
    pub limit: Option<Expr>,
    pub offset: Option<Expr>,
    #[serde(default)]
    pub locking: Option<LockClause>,
    #[serde(skip)]
    pub id: QueryId,
}

/// Unique per parsed query, and higher than those of queries parsed before. Copies share it.
#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub struct QueryId(u64);

impl QueryId {
    /// Sentinel used when canonicalizing ASTs for structural equality (never produced by `Default`).
    pub(crate) const ZERO: Self = Self(0);
}

impl Default for QueryId {
    fn default() -> Self {
        static NEXT: std::sync::atomic::AtomicU64 = std::sync::atomic::AtomicU64::new(1);
        Self(NEXT.fetch_add(1, std::sync::atomic::Ordering::Relaxed))
    }
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub enum SetExpr {
    Select(Box<SelectStmt>),
    Query(Box<Query>),
    Union {
        left: Box<SetExpr>,
        right: Box<SetExpr>,
        all: bool,
    },
    Intersect {
        left: Box<SetExpr>,
        right: Box<SetExpr>,
        all: bool,
    },
    Except {
        left: Box<SetExpr>,
        right: Box<SetExpr>,
        all: bool,
    },
    Values(Vec<Vec<Expr>>),
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct SelectStmt {
    pub distinct: bool,
    pub distinct_on: Vec<Expr>,
    pub projection: Vec<SelectItem>,
    pub from: Vec<TableFactor>,
    pub joins: Vec<Join>,
    pub where_clause: Option<Expr>,
    pub group_by: Vec<GroupingElement>,
    #[serde(default, skip_serializing_if = "std::ops::Not::not")]
    pub group_by_distinct: bool,
    pub having: Option<Expr>,
}

impl SelectStmt {
    /// True when `GROUP BY` uses only plain expressions (no `ROLLUP`, `CUBE`, `GROUPING SETS`,
    /// empty `()`, or `GROUP BY DISTINCT`).
    pub fn is_plain_group_by(&self) -> bool {
        !self.group_by_distinct
            && self
                .group_by
                .iter()
                .all(|g| matches!(g, GroupingElement::Expr(_)))
    }

    pub fn for_each_group_expr<'a>(&'a self, f: &mut dyn FnMut(&'a Expr)) {
        for g in &self.group_by {
            g.for_each_expr(f);
        }
    }

    pub fn for_each_group_expr_mut(&mut self, f: &mut dyn FnMut(&mut Expr)) {
        for g in &mut self.group_by {
            g.for_each_expr_mut(f);
        }
    }

    pub fn try_for_each_group_expr<E>(
        &self,
        f: &mut dyn FnMut(&Expr) -> Result<(), E>,
    ) -> Result<(), E> {
        for g in &self.group_by {
            g.try_for_each_expr(f)?;
        }
        Ok(())
    }

    pub fn try_for_each_group_expr_mut<E>(
        &mut self,
        f: &mut dyn FnMut(&mut Expr) -> Result<(), E>,
    ) -> Result<(), E> {
        for g in &mut self.group_by {
            g.try_for_each_expr_mut(f)?;
        }
        Ok(())
    }
}

/// An element of a `GROUP BY` clause.
#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(untagged)]
pub enum GroupingElement {
    /// A single grouping expression (serializes identically to legacy `Vec<Expr>`).
    Expr(Expr),
    /// A grouping set, `ROLLUP`, `CUBE`, or `GROUPING SETS` element.
    Set(GroupingSetExpr),
}

/// Structured grouping elements for `GROUP BY`.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub enum GroupingSetExpr {
    /// `()` or `(e1, e2, ...)`
    Tuple(Vec<Expr>),
    /// `ROLLUP (item1, item2, ...)` where each item is one or more expressions.
    Rollup(Vec<Vec<Expr>>),
    /// `CUBE (item1, item2, ...)` where each item is one or more expressions.
    Cube(Vec<Vec<Expr>>),
    /// `GROUPING SETS (elem1, elem2, ...)`
    GroupingSets(Vec<GroupingElement>),
}

impl GroupingElement {
    pub fn for_each_expr<'a>(&'a self, f: &mut dyn FnMut(&'a Expr)) {
        match self {
            Self::Expr(e) => f(e),
            Self::Set(GroupingSetExpr::Tuple(exprs)) => exprs.iter().for_each(&mut *f),
            Self::Set(GroupingSetExpr::Rollup(items) | GroupingSetExpr::Cube(items)) => {
                items.iter().flatten().for_each(&mut *f);
            }
            Self::Set(GroupingSetExpr::GroupingSets(elems)) => {
                elems.iter().for_each(|el| el.for_each_expr(f));
            }
        }
    }

    pub fn for_each_expr_mut(&mut self, f: &mut dyn FnMut(&mut Expr)) {
        match self {
            Self::Expr(e) => f(e),
            Self::Set(GroupingSetExpr::Tuple(exprs)) => exprs.iter_mut().for_each(&mut *f),
            Self::Set(GroupingSetExpr::Rollup(items) | GroupingSetExpr::Cube(items)) => {
                items.iter_mut().flatten().for_each(&mut *f);
            }
            Self::Set(GroupingSetExpr::GroupingSets(elems)) => {
                elems.iter_mut().for_each(|el| el.for_each_expr_mut(f));
            }
        }
    }

    pub fn try_for_each_expr<E>(&self, f: &mut dyn FnMut(&Expr) -> Result<(), E>) -> Result<(), E> {
        match self {
            Self::Expr(e) => f(e),
            Self::Set(GroupingSetExpr::Tuple(exprs)) => exprs.iter().try_for_each(&mut *f),
            Self::Set(GroupingSetExpr::Rollup(items) | GroupingSetExpr::Cube(items)) => {
                items.iter().flatten().try_for_each(&mut *f)
            }
            Self::Set(GroupingSetExpr::GroupingSets(elems)) => {
                elems.iter().try_for_each(|el| el.try_for_each_expr(f))
            }
        }
    }

    pub fn try_for_each_expr_mut<E>(
        &mut self,
        f: &mut dyn FnMut(&mut Expr) -> Result<(), E>,
    ) -> Result<(), E> {
        match self {
            Self::Expr(e) => f(e),
            Self::Set(GroupingSetExpr::Tuple(exprs)) => exprs.iter_mut().try_for_each(&mut *f),
            Self::Set(GroupingSetExpr::Rollup(items) | GroupingSetExpr::Cube(items)) => {
                items.iter_mut().flatten().try_for_each(&mut *f)
            }
            Self::Set(GroupingSetExpr::GroupingSets(elems)) => elems
                .iter_mut()
                .try_for_each(|el| el.try_for_each_expr_mut(f)),
        }
    }

    /// Collect references to all expressions inside this grouping element.
    pub fn collect_exprs<'a>(&'a self, out: &mut Vec<&'a Expr>) {
        self.for_each_expr(&mut |e| out.push(e));
    }
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub enum SelectItem {
    Wildcard,
    QualifiedWildcard(String),
    Expr { expr: Expr, alias: Option<String> },
}

impl SelectItem {
    /// Whether it stands for any number of columns.
    pub fn is_star(&self) -> bool {
        !matches!(self, Self::Expr { .. }) || self.is_row_star()
    }

    /// `(row).*`
    pub fn is_row_star(&self) -> bool {
        matches!(self, Self::Expr { expr: Expr::Field { name, .. }, .. } if name == "*")
    }
}

#[derive(Debug, Clone, Serialize, Deserialize)]
#[allow(clippy::large_enum_variant)]
pub enum TableFactor {
    Table {
        schema: Option<String>,
        name: String,
        as_of: Option<String>,
        alias: Option<String>,
    },
    Subquery {
        query: Box<Query>,
        alias: Option<String>,
        #[serde(default)]
        col_aliases: Vec<String>,
        #[serde(default)]
        lateral: bool,
    },
    GenerateSeries {
        start: Expr,
        stop: Expr,
        step: Option<Expr>,
        alias: Option<String>,
        /// Name of the column, if it is not that of the table.
        #[serde(default)]
        column: Option<String>,
        #[serde(default)]
        lateral: bool,
    },
    Unnest {
        exprs: Vec<Expr>,
        /// The only expression is a call that gives the rows, of a function that is not built in.
        #[serde(default)]
        is_call: bool,
        /// Written as `f(x)`, not as `unnest(f(x))`.
        #[serde(default, skip_serializing_if = "std::ops::Not::not")]
        without_unnest: bool,
        #[serde(default)]
        with_ordinality: bool,
        alias: Option<String>,
        #[serde(default)]
        col_aliases: Vec<String>,
        /// Typed column-definition list: `AS alias (col1 type1, col2 type2)` or `AS (col1 type1, ...)`.
        #[serde(default, skip_serializing_if = "Vec::is_empty")]
        col_defs: Vec<RowField>,
        #[serde(default)]
        lateral: bool,
    },
}

impl TableFactor {
    /// The tables of `(a JOIN b ON ...)`, whose names can be used outside of the parentheses.
    pub fn as_joins(&self) -> Option<(&[TableFactor], &[Join])> {
        let TableFactor::Subquery {
            query, alias: None, ..
        } = self
        else {
            return None;
        };
        let SetExpr::Select(sel) = &query.body else {
            return None;
        };
        let is_plain = query.with.is_empty()
            && query.order_by.is_empty()
            && query.limit.is_none()
            && query.offset.is_none()
            && query.locking.is_none()
            && !sel.joins.is_empty()
            && !sel.distinct
            && sel.where_clause.is_none()
            && sel.group_by.is_empty()
            && sel.having.is_none()
            && matches!(sel.projection[..], [SelectItem::Wildcard]);
        is_plain.then_some((&sel.from, &sel.joins))
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
pub enum JoinType {
    Inner,
    Left,
    Right,
    Full,
    Cross,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct Join {
    pub join_type: JoinType,
    pub right: TableFactor,
    pub on: Option<Expr>,
    #[serde(default)]
    pub using: Vec<String>,
    #[serde(default, skip_serializing_if = "std::ops::Not::not")]
    pub natural: bool,
}

impl Join {
    pub fn has_using(&self) -> bool {
        self.natural || !self.using.is_empty()
    }
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct OrderByExpr {
    pub expr: Expr,
    pub asc: bool,
    pub nulls_first: Option<bool>,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
pub enum BinaryOp {
    Add,
    Sub,
    Mul,
    Div,
    Mod,
    BitAnd,
    BitOr,
    Eq,
    Neq,
    Lt,
    Lte,
    Gt,
    Gte,
    And,
    Or,
    Concat,
    Like,
    ILike,
    RegexMatch,     // ~
    RegexIMatch,    // ~*
    RegexNotMatch,  // !~
    RegexNotIMatch, // !~*
    JsonGet,        // ->
    JsonGetText,    // ->>
    JsonPath,       // #>
    JsonPathText,   // #>>
    JsonContains,   // @>
    ContainedBy,    // <@
    ArrayOverlap,   // &&
    JsonKeyExists,  // ?
    JsonKeyAny,     // ?|
    JsonKeyAll,     // ?&
    VecL2,          // <->
    VecCosine,      // <=>
    VecIp,          // <#>
    /// `@@`. With a `jsonb` on its left, the right side is a `jsonpath`.
    TsMatch,
    /// `%` between texts. The parser can't tell it from `Mod`.
    Similar,
    WordSimilar,          // <%
    HasSimilarWord,       // %>
    StrictWordSimilar,    // <<%
    HasStrictSimilarWord, // %>>
    ShiftLeft,            // <<
    ShiftRight,           // >>
    BitXor,               // #
    NotLike,              // !~~
    NotILike,             // !~~*
    /// The address is in the network, or is the network.
    NetWithinEq, // <<=
    /// The network has the address, or is the same.
    NetContainsEq, // >>=
    /// Text prefix check (`^@`).
    StartsWith, // ^@
    /// The `jsonpath` finds something (`@?`).
    JsonPathExists, // @?
}

impl BinaryOp {
    pub fn symbol(self) -> &'static str {
        match self {
            Self::Add => "+",
            Self::Sub => "-",
            Self::Mul => "*",
            Self::Div => "/",
            Self::Mod => "%",
            Self::BitAnd => "&",
            Self::BitOr => "|",
            Self::Eq => "=",
            Self::Neq => "<>",
            Self::Lt => "<",
            Self::Lte => "<=",
            Self::Gt => ">",
            Self::Gte => ">=",
            Self::And => "AND",
            Self::Or => "OR",
            Self::Concat => "||",
            Self::Like => "LIKE",
            Self::ILike => "ILIKE",
            Self::RegexMatch => "~",
            Self::RegexIMatch => "~*",
            Self::RegexNotMatch => "!~",
            Self::RegexNotIMatch => "!~*",
            Self::JsonGet => "->",
            Self::JsonGetText => "->>",
            Self::JsonPath => "#>",
            Self::JsonPathText => "#>>",
            Self::JsonContains => "@>",
            Self::ContainedBy => "<@",
            Self::ArrayOverlap => "&&",
            Self::JsonKeyExists => "?",
            Self::JsonKeyAny => "?|",
            Self::JsonKeyAll => "?&",
            Self::VecL2 => "<->",
            Self::VecCosine => "<=>",
            Self::VecIp => "<#>",
            Self::TsMatch => "@@",
            Self::JsonPathExists => "@?",
            Self::Similar => "%",
            Self::WordSimilar => "<%",
            Self::HasSimilarWord => "%>",
            Self::StrictWordSimilar => "<<%",
            Self::HasStrictSimilarWord => "%>>",
            Self::ShiftLeft => "<<",
            Self::ShiftRight => ">>",
            Self::BitXor => "#",
            Self::NotLike => "!~~",
            Self::NotILike => "!~~*",
            Self::NetWithinEq => "<<=",
            Self::NetContainsEq => ">>=",
            Self::StartsWith => "^@",
        }
    }

    pub(crate) fn is_shift(self) -> bool {
        matches!(self, Self::ShiftLeft | Self::ShiftRight)
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
pub enum UnaryOp {
    Not,
    Neg,
    Plus,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct WindowSpec {
    /// The `WINDOW` that this one extends. Only set while parsing.
    #[serde(default)]
    pub name: Option<String>,
    pub partition_by: Vec<Expr>,
    pub order_by: Vec<OrderByExpr>,
    #[serde(default)]
    pub frame: Option<Box<WindowFrame>>,
}

/// `ROWS BETWEEN start AND end`, or `RANGE`, where rows that sort the same belong together.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct WindowFrame {
    pub by_rows: bool,
    /// `GROUPS`: like `RANGE`, but offsets count groups of rows that sort the same.
    #[serde(default)]
    pub by_groups: bool,
    pub start: FrameBound,
    pub end: FrameBound,
    #[serde(default)]
    pub exclude: FrameExclusion,
}

/// Rows that are left out of a window frame.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq, Serialize, Deserialize)]
pub enum FrameExclusion {
    #[default]
    NoOthers,
    CurrentRow,
    /// The current row and those that sort the same.
    Group,
    /// Those that sort the same as the current row, but not that one.
    Ties,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub enum FrameBound {
    UnboundedPreceding,
    Preceding(Box<Expr>),
    CurrentRow,
    Following(Box<Expr>),
    UnboundedFollowing,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub enum Expr {
    Literal(Value),
    Param(usize), // 1-based $1, $2 ...
    Identifier(String),
    CompoundIdent(Vec<String>),
    Binary {
        left: Box<Expr>,
        op: BinaryOp,
        right: Box<Expr>,
    },
    Unary {
        op: UnaryOp,
        expr: Box<Expr>,
    },
    IsNull {
        expr: Box<Expr>,
        negated: bool,
    },
    Between {
        expr: Box<Expr>,
        low: Box<Expr>,
        high: Box<Expr>,
        negated: bool,
    },
    InList {
        expr: Box<Expr>,
        list: Vec<Expr>,
        negated: bool,
    },
    InSubquery {
        expr: Box<Expr>,
        subquery: Box<Query>,
        negated: bool,
    },
    AnyAll {
        expr: Box<Expr>,
        op: BinaryOp,
        all: bool,
        right: Box<Expr>,
    },
    Subscript {
        expr: Box<Expr>,
        index: Box<Expr>,
    },
    /// `(expr).name`
    Field {
        expr: Box<Expr>,
        name: String,
    },
    Exists {
        subquery: Box<Query>,
        negated: bool,
    },
    Subquery(Box<Query>),
    Cast {
        expr: Box<Expr>,
        data_type: DataType,
        #[serde(default)]
        numeric_precision: Option<u16>,
        #[serde(default)]
        numeric_scale: Option<u16>,
        /// The name of a type that is not built in. The values of an enum are text. `data_type` is
        /// text as well for a composite type, until `resolve` finds out which one it is.
        #[serde(default, skip_serializing_if = "Option::is_none")]
        type_name: Option<String>,
        /// Added by `typing::resolve` (such as narrow arithmetic overflow checks), not written in SQL.
        #[serde(skip)]
        implicit: bool,
        /// Set by `typing::resolve` / `qualify_type` when `type_name` resolves to a domain so
        /// planners do not bypass domain `CHECK` / `NOT NULL` validation.
        #[serde(skip)]
        is_domain: bool,
    },
    Case {
        operand: Option<Box<Expr>>,
        when_then: Vec<(Expr, Expr)>,
        else_expr: Option<Box<Expr>>,
    },
    Function {
        name: String,
        /// Bound user function id for table rules and index matching, so new overloads cannot
        /// silently change which function a stored expression calls.
        #[serde(default, skip_serializing_if = "Option::is_none")]
        function_id: Option<u32>,
        args: Vec<Expr>,
        distinct: bool,
        over: Option<WindowSpec>,
        #[serde(default)]
        filter: Option<Box<Expr>>,
        #[serde(default)]
        order_by: Vec<OrderByExpr>,
    },
    ArrayLiteral(Vec<Expr>),
    /// `GROUPING(expr1 [, expr2, ...])` bitmask expression.
    Grouping(Vec<Expr>),
    Wildcard,
    /// `DEFAULT` as an `INSERT ... VALUES` cell. The executor treats the column as omitted.
    Default,
}

/// Explicit parameter type declared in `PREPARE name (t1, t2, ...) AS ...`.
#[derive(Debug, Clone)]
pub struct PreparedParamType {
    pub data_type: DataType,
    pub is_serial: bool,
    pub numeric_precision: Option<u16>,
    pub numeric_scale: Option<u16>,
    pub type_name: Option<String>,
    pub char_max_length: Option<u32>,
}

/// SQL-level `PREPARE name [(param_types)] AS stmt`.
#[derive(Debug, Clone)]
pub struct PrepareStmt {
    pub name: String,
    pub param_types: Vec<PreparedParamType>,
    pub stmt: Statement,
    /// Exact original SQL text of this `PREPARE` statement (for `pg_prepared_statements.statement`).
    pub sql: String,
}
