use std::collections::{BTreeSet, HashMap, HashSet};

use kvist_store::{
    PagesAhead, ReadSnapshot, SampleRangeStats, SequenceState, WriteBatch, next_prefix,
};
use serde::de::{DeserializeOwned, IgnoredAny};
use serde::{Deserialize, Deserializer, Serialize};

use crate::ast::{
    ColumnDef, Expr, ForeignKeyAction, FunctionArg, FunctionKind, FunctionOptions, FunctionReturns,
    FunctionType, IndexMethod, PolicyCommand, Query, TableConstraint, TriggerEvents, UnaryOp,
};
use crate::composite::{CompositeSchema, restore_type};
use crate::ctid::query_uses_ctid;
use crate::deparse::{format_call, format_query_expr, relation_name};
use crate::entry_search::{Entries, Names, implicit_sequence, read_tables_where};
use crate::error::{SqlError, SqlResult};
use crate::eval::pg_quote_ident;
use crate::executor::{enum_call_argument, for_each_child, row_exprs};
use crate::geo::GeometryTypeConstraint;
use crate::multimodal::VectorMetric;
use crate::numeric::PgNumeric;
use crate::parser::optional_rows::marked;
use crate::pg_catalog::{VECTOR_ARRAY_OID, VECTOR_OID, enum_array_type_oid, enum_type_oid};
use crate::plpgsql::{TriggerLevel, TriggerTime};
use crate::same_names::{Stored, settle_own, settle_query};
use crate::types::{
    Columns, DataType, Value, decode_missing_value, decode_row_into_mask, decode_row_single,
    decode_row_with_capacity, encode_sort_key, row_column_is_null, row_not_loaded,
    sort_key_value_len, split_shortened,
};

/// Highest table catalog format version this build can read.
/// - Absent / `1`: v0.3.2 and earlier.
/// - `2`: tables requiring fail-closed rejection on v0.3.2 and earlier — currently tables with
///   `ColumnDef.missing` defaults, Row-Level Security enabled/forced, or materialized views
///   (serialized with `"stored_columns"` instead of `"columns"`). `v0.3.3` reads all of these.
/// - `3`: tables requiring fail-closed rejection on v0.3.3 and earlier — currently tables with
///   domain-typed columns (`ColumnDef.is_domain`), which v0.3.3 does not recognize and would
///   otherwise open without enforcing domain `NOT NULL` or `CHECK` constraints (also serialized
///   with `"stored_columns"` instead of `"columns"` so v0.3.2 and earlier fail closed too).
pub const MAX_TABLE_FORMAT_VERSION: u32 = 3;
const TABLE_FORMAT_VERSION_V2: u32 = 2;
const TABLE_FORMAT_VERSION_V3: u32 = 3;

fn check_min_version(name: &str, min_version: Option<u32>) -> SqlResult<()> {
    check_min_version_against(name, min_version, MAX_TABLE_FORMAT_VERSION)
}

fn check_min_version_against(
    name: &str,
    min_version: Option<u32>,
    max_version: u32,
) -> SqlResult<()> {
    if let Some(v) = min_version
        && v > max_version
    {
        return Err(SqlError::feature_not_supported(format!(
            "table \"{name}\" uses catalog format version {v}, which requires a newer version of Kvist"
        )));
    }
    Ok(())
}

pub const PREFIX_CAT_TABLE: &[u8] = b"\x01cat/tbl/";
pub const PREFIX_CAT_VIEW: &[u8] = b"\x01cat/view/";
pub const PREFIX_CAT_ENUM: &[u8] = b"\x01cat/enum/";
pub const PREFIX_CAT_COMPOSITE: &[u8] = b"\x01cat/composite/";
pub const PREFIX_CAT_DOMAIN: &[u8] = b"\x01cat/domain/";
pub const PREFIX_CAT_FUNCTION: &[u8] = b"\x01cat/func/";
pub const PREFIX_CAT_SCHEMA: &[u8] = b"\x01cat/schema/";
pub const PREFIX_CAT_DB: &[u8] = b"\x01cat/db/";
pub const PREFIX_CAT_META: &[u8] = b"\x01cat/meta/";
pub const PREFIX_CAT_SEQUENCE: &[u8] = b"\x01cat/sequence/";
/// Per-table column statistics populated by `ANALYZE` (never mutated on OLTP DML).
pub const PREFIX_CAT_STAT: &[u8] = b"\x01cat/stat/";
/// States of sequences, which change without any regard for transactions.
pub const PREFIX_CAT_SEQ: &[u8] = kvist_store::SEQUENCE_KEY_PREFIX;
pub const PREFIX_ROW: u8 = 0x02;
pub const PREFIX_IDX: u8 = 0x03;
pub const PREFIX_FTS: u8 = 0x04;
pub const PREFIX_VEC: u8 = 0x05;
/// Namespace prefix byte for non-default databases (`[0x10, db_name_lower..., 0x00, inner_key...]`).
pub const PREFIX_DB_NS: u8 = kvist_store::DATABASE_KEY_PREFIX;

pub fn default_public_schema() -> String {
    "public".to_string()
}

fn default_true() -> bool {
    true
}

fn is_true(v: &bool) -> bool {
    *v
}

fn all_true(v: &[bool]) -> bool {
    v.iter().all(|&b| b)
}

pub fn is_default_database(db: &str) -> bool {
    let lower = db.to_ascii_lowercase();
    lower.is_empty() || lower == "postgres" || lower == "template1"
}

/// Key namespace prefix for database isolation. Default database `"postgres"` uses empty prefix
/// so existing stores and OLTP fast paths stay 100% zero-overhead and backwards compatible.
pub fn db_namespace_prefix(database: &str) -> Vec<u8> {
    if is_default_database(database) {
        return Vec::new();
    }
    let lower = database.to_ascii_lowercase();
    let mut out = Vec::with_capacity(2 + lower.len());
    out.push(PREFIX_DB_NS);
    out.extend_from_slice(lower.as_bytes());
    out.push(0x00);
    out
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct DatabaseMeta {
    pub id: u32,
    pub name: String,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct SchemaMeta {
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub comment: Option<String>,
    pub id: u32,
    pub name: String,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct IndexSchema {
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub comment: Option<String>,
    pub id: u32,
    pub name: String,
    pub columns: Vec<usize>,
    pub unique: bool,
    pub method: IndexMethod,
    #[serde(default)]
    pub expressions: Vec<Expr>,
    /// The type of each of `expressions`, which its values have in a B-Tree index. `None` if it is not
    /// known, or if the values can change on their own. Nothing for indexes of older versions. The
    /// planner does not look anything up in these.
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub expression_types: Vec<Option<DataType>>,
    #[serde(default)]
    pub where_clause: Option<Expr>,
    /// Whether queries may find rows by a partial index. Older versions compared some values in
    /// another way, for example NaN, so an index from then can lack rows that meet `where_clause`.
    #[serde(default, skip_serializing_if = "std::ops::Not::not")]
    pub finds_rows: bool,
    /// Distance an HNSW index is built for. Indexes from before this field are all L2.
    #[serde(default, skip_serializing_if = "VectorMetric::is_default")]
    pub metric: VectorMetric,
    /// Whether this is a GIN index over an expression that gives a `tsvector`. Older versions
    /// accepted any expression, but left the index empty.
    #[serde(default, skip_serializing_if = "std::ops::Not::not")]
    pub text_expression: bool,
    /// The access method of the `CREATE INDEX`, if `method` stands in for it, like GIN for `rum`.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub access_method: Option<String>,
    /// Operator class of each column or expression of a GIN index, empty for those without one.
    /// Nothing if there are none at all.
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub operator_classes: Vec<String>,
    /// Positions of the columns or expressions of a GIN index whose trigrams it holds.
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub trigram_keys: Vec<u8>,
    /// The columns of `INCLUDE`. They are not part of the key. Every index entry leads to its whole
    /// row, so nothing more is stored for them.
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub include_columns: Vec<String>,
    /// Whether a unique index treats `NULL`s as equal: `NULLS NOT DISTINCT`.
    #[serde(default, skip_serializing_if = "std::ops::Not::not")]
    pub nulls_not_distinct: bool,
    /// Whether this unique index backs a `DEFERRABLE` constraint.
    #[serde(default, skip_serializing_if = "std::ops::Not::not")]
    pub deferrable: bool,
    /// Whether this deferrable constraint is `INITIALLY DEFERRED`.
    #[serde(default, skip_serializing_if = "std::ops::Not::not")]
    pub initially_deferred: bool,
}

/// Is this an operator class of `pg_trgm`?
pub(crate) fn is_trigram_class(class: &str) -> bool {
    matches!(class, "gin_trgm_ops" | "gist_trgm_ops")
}

impl IndexSchema {
    /// The index that enforces a unique constraint.
    pub(crate) fn of_constraint(id: u32, constraint: &NewUnique) -> Self {
        Self {
            comment: None,
            id,
            name: constraint.name.clone(),
            columns: constraint.columns.clone(),
            unique: true,
            method: IndexMethod::BTree,
            expressions: Vec::new(),
            expression_types: Vec::new(),
            where_clause: None,
            metric: VectorMetric::default(),
            finds_rows: false,
            text_expression: false,
            access_method: None,
            operator_classes: Vec::new(),
            trigram_keys: Vec::new(),
            include_columns: constraint.include.clone(),
            nulls_not_distinct: constraint.nulls_not_distinct,
            deferrable: constraint.deferrable,
            initially_deferred: constraint.initially_deferred,
        }
    }

    /// The backing unique B-Tree index of a `DEFERRABLE` primary key constraint.
    pub(crate) fn of_primary_key(
        id: u32,
        name: String,
        columns: Vec<usize>,
        include_columns: Vec<String>,
        initially_deferred: bool,
    ) -> Self {
        Self {
            comment: None,
            id,
            name,
            columns,
            unique: true,
            method: IndexMethod::BTree,
            expressions: Vec::new(),
            expression_types: Vec::new(),
            where_clause: None,
            metric: VectorMetric::default(),
            finds_rows: false,
            text_expression: false,
            access_method: None,
            operator_classes: Vec::new(),
            trigram_keys: Vec::new(),
            include_columns,
            nulls_not_distinct: false,
            deferrable: true,
            initially_deferred,
        }
    }

    pub fn includes(&self, column: &str) -> bool {
        is_included(&self.include_columns, column)
    }

    /// The access method as PostgreSQL shows it.
    pub fn method_name(&self) -> &str {
        self.access_method.as_deref().unwrap_or(self.method.name())
    }

    /// Is there a trigram class for the first column or expression? Then the index holds neither
    /// lexemes nor JSON.
    pub fn starts_with_trigrams(&self) -> bool {
        self.operator_classes
            .first()
            .is_some_and(|c| is_trigram_class(c))
    }

    pub fn is_expression_index(&self) -> bool {
        !self.expressions.is_empty()
    }

    /// A unique constraint over plain columns that covers every row.
    pub fn is_unique_key(&self) -> bool {
        self.unique
            && self.method == IndexMethod::BTree
            && self.expressions.is_empty()
            && self.where_clause.is_none()
    }

    /// A unique non-partial B-Tree index over plain columns or expressions.
    pub fn is_unique_btree(&self) -> bool {
        self.unique && self.method == IndexMethod::BTree && self.where_clause.is_none()
    }

    /// Does a value for the first key find at most one row?
    pub(crate) fn finds_one_row(&self) -> bool {
        self.unique && self.key_len() == 1
    }

    /// The type of the first value in every entry of a B-Tree index of `table`.
    pub(crate) fn leading_type<'a>(&'a self, table: &'a TableSchema) -> Option<&'a DataType> {
        self.key_type(table, 0)
    }

    /// The type of the value at `position` in every entry of a B-Tree index of `table`.
    pub(crate) fn key_type<'a>(
        &'a self,
        table: &'a TableSchema,
        position: usize,
    ) -> Option<&'a DataType> {
        match self.is_expression_index() {
            true => self.expression_types.get(position)?.as_ref(),
            false => Some(&table.columns[*self.columns.get(position)?].data_type),
        }
    }

    /// Can an index lookup by the first `columns` find a row twice? When a `-0.0` was replaced, older
    /// versions left its entry behind.
    pub(crate) fn may_repeat_rows(&self, table: &TableSchema, columns: usize) -> bool {
        fn has_floats(data_type: &DataType) -> bool {
            match data_type {
                DataType::Float4 | DataType::Float8 => true,
                DataType::Array(element) => has_floats(element),
                _ => false,
            }
        }
        let has_floats = |&c: &usize| has_floats(&table.columns[c].data_type);
        match self.is_expression_index() {
            true => columns < self.key_len(),
            false => self.columns.iter().skip(columns).any(has_floats),
        }
    }

    /// Number of values at the start of every entry of a B-Tree index.
    pub fn key_len(&self) -> usize {
        match self.expressions.len() {
            0 => self.columns.len(),
            n => n,
        }
    }
}

#[derive(Debug, Clone, Deserialize)]
pub struct TableSchema {
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub comment: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub pk_comment: Option<String>,
    pub id: u32,
    /// Empty while reading an entry from before there were schemas: see [`read_table`].
    #[serde(default)]
    pub schema: String,
    pub name: String,
    #[serde(alias = "stored_columns")]
    pub columns: Vec<ColumnDef>,
    /// Column indices forming the PRIMARY KEY. If empty, an implicit hidden rowid (`u64`) is used.
    pub primary_key: Vec<usize>,
    #[serde(default)]
    pub pk_name: Option<String>,
    /// The columns that the primary key has in `INCLUDE`.
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub pk_include: Vec<String>,
    /// Whether the primary key constraint is `DEFERRABLE`.
    #[serde(default, skip_serializing_if = "std::ops::Not::not")]
    pub pk_deferrable: bool,
    /// Whether the deferrable primary key constraint is `INITIALLY DEFERRED`.
    #[serde(default, skip_serializing_if = "std::ops::Not::not")]
    pub pk_initially_deferred: bool,
    /// Id of the backing unique B-Tree index in `indexes` when `pk_deferrable` is true.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub pk_index_id: Option<u32>,
    pub unique_constraints: Vec<Vec<usize>>,
    #[serde(default)]
    pub unique_names: Vec<String>,
    pub foreign_keys: Vec<ForeignKeyConstraint>,
    pub check_constraints: Vec<Expr>,
    #[serde(default)]
    pub check_names: Vec<String>,
    /// Parallel to `check_constraints`: whether each check constraint has been validated.
    /// Omitted when all are `true`; older catalogs without this field default to `true`.
    #[serde(default, skip_serializing_if = "all_true")]
    pub check_validated: Vec<bool>,
    pub indexes: Vec<IndexSchema>,
    /// Sorted by name, which is the order they fire in.
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub triggers: Vec<TriggerSchema>,
    /// Whether PostgreSQL Row-Level Security (`ENABLE ROW LEVEL SECURITY`) is enabled.
    #[serde(default, skip_serializing_if = "std::ops::Not::not")]
    pub row_security_enabled: bool,
    /// Whether `FORCE ROW LEVEL SECURITY` is enabled (applies RLS to table owner too).
    #[serde(default, skip_serializing_if = "std::ops::Not::not")]
    pub row_security_forced: bool,
    /// Row-level security policies on this table, sorted by name.
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub policies: Vec<PolicySchema>,
    /// Whether the times in expressions have an offset: see [`crate::stored_times`].
    #[serde(default)]
    pub has_offsets: bool,
    /// Minimum catalog format version required to read this table. Omitted for v1 tables.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub min_version: Option<u32>,
    /// Defining SELECT query SQL for a materialized view (`None` for ordinary tables).
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub matview_query: Option<String>,
    /// Whether a materialized view is currently populated (`WITH DATA` vs `WITH NO DATA`).
    #[serde(default, skip_serializing_if = "std::ops::Not::not")]
    pub matview_populated: bool,
    /// The tables, views, materialized views, and sequences that `matview_query` reads.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub matview_reads: Option<Vec<ViewSource>>,
}

impl Serialize for TableSchema {
    fn serialize<S: serde::Serializer>(&self, serializer: S) -> Result<S::Ok, S::Error> {
        #[derive(Serialize)]
        struct TableSchemaRef<'a> {
            #[serde(skip_serializing_if = "Option::is_none")]
            comment: Option<&'a str>,
            #[serde(skip_serializing_if = "Option::is_none")]
            pk_comment: Option<&'a str>,
            id: u32,
            schema: &'a str,
            name: &'a str,
            #[serde(skip_serializing_if = "Option::is_none")]
            columns: Option<&'a [ColumnDef]>,
            #[serde(skip_serializing_if = "Option::is_none")]
            stored_columns: Option<&'a [ColumnDef]>,
            primary_key: &'a [usize],
            pk_name: &'a Option<String>,
            #[serde(skip_serializing_if = "<[String]>::is_empty")]
            pk_include: &'a [String],
            #[serde(skip_serializing_if = "std::ops::Not::not")]
            pk_deferrable: bool,
            #[serde(skip_serializing_if = "std::ops::Not::not")]
            pk_initially_deferred: bool,
            #[serde(skip_serializing_if = "Option::is_none")]
            pk_index_id: Option<u32>,
            unique_constraints: &'a [Vec<usize>],
            unique_names: &'a [String],
            foreign_keys: &'a [ForeignKeyConstraint],
            check_constraints: &'a [Expr],
            check_names: &'a [String],
            #[serde(skip_serializing_if = "all_true")]
            check_validated: &'a [bool],
            indexes: &'a [IndexSchema],
            #[serde(skip_serializing_if = "<[TriggerSchema]>::is_empty")]
            triggers: &'a [TriggerSchema],
            #[serde(skip_serializing_if = "std::ops::Not::not")]
            row_security_enabled: bool,
            #[serde(skip_serializing_if = "std::ops::Not::not")]
            row_security_forced: bool,
            #[serde(skip_serializing_if = "<[PolicySchema]>::is_empty")]
            policies: &'a [PolicySchema],
            has_offsets: bool,
            #[serde(skip_serializing_if = "Option::is_none")]
            min_version: Option<u32>,
            #[serde(skip_serializing_if = "Option::is_none")]
            matview_query: Option<&'a str>,
            #[serde(skip_serializing_if = "std::ops::Not::not")]
            matview_populated: bool,
            #[serde(skip_serializing_if = "Option::is_none")]
            matview_reads: Option<&'a [ViewSource]>,
        }

        let Self {
            comment,
            pk_comment,
            id,
            schema,
            name,
            columns,
            primary_key,
            pk_name,
            pk_include,
            pk_deferrable,
            pk_initially_deferred,
            pk_index_id,
            unique_constraints,
            unique_names,
            foreign_keys,
            check_constraints,
            check_names,
            check_validated,
            indexes,
            triggers,
            row_security_enabled,
            row_security_forced,
            policies,
            has_offsets,
            min_version: _,
            matview_query,
            matview_populated,
            matview_reads,
        } = self;
        let min_version = self.effective_min_version();
        let (columns_field, stored_columns_field) = match min_version.is_some() {
            true => (None, Some(columns.as_slice())),
            false => (Some(columns.as_slice()), None),
        };
        TableSchemaRef {
            comment: comment.as_deref(),
            pk_comment: pk_comment.as_deref(),
            id: *id,
            schema,
            name,
            columns: columns_field,
            stored_columns: stored_columns_field,
            primary_key,
            pk_name,
            pk_include,
            pk_deferrable: *pk_deferrable,
            pk_initially_deferred: *pk_initially_deferred,
            pk_index_id: *pk_index_id,
            unique_constraints,
            unique_names,
            foreign_keys,
            check_constraints,
            check_names,
            check_validated,
            indexes,
            triggers,
            row_security_enabled: *row_security_enabled,
            row_security_forced: *row_security_forced,
            policies,
            has_offsets: *has_offsets,
            min_version,
            matview_query: matview_query.as_deref(),
            matview_populated: *matview_populated,
            matview_reads: matview_reads.as_deref(),
        }
        .serialize(serializer)
    }
}

/// A row-level security policy on a table.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct PolicySchema {
    pub id: u32,
    pub name: String,
    #[serde(default = "default_true")]
    pub permissive: bool,
    #[serde(default)]
    pub command: PolicyCommand,
    /// Role names to which the policy applies (`"public"` means all roles).
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub roles: Vec<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub using_expr: Option<Expr>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub with_check_expr: Option<Expr>,
}

impl PolicySchema {
    /// Format as a `CREATE POLICY ...` SQL statement (without trailing semicolon).
    pub fn to_create_sql(&self, schema: &str, table: &str) -> String {
        let mut sql = format!(
            "CREATE POLICY {} ON {} AS {} FOR {}",
            pg_quote_ident(&self.name),
            relation_name(Some(schema), table),
            if self.permissive {
                "PERMISSIVE"
            } else {
                "RESTRICTIVE"
            },
            self.command.pg_name(),
        );
        let roles: Vec<String> = if self.roles.is_empty() {
            vec!["PUBLIC".into()]
        } else {
            self.roles
                .iter()
                .map(|r| {
                    if r.eq_ignore_ascii_case("public") {
                        "PUBLIC".into()
                    } else {
                        pg_quote_ident(r)
                    }
                })
                .collect()
        };
        sql.push_str(&format!(" TO {}", roles.join(", ")));
        if let Some(u) = &self.using_expr {
            sql.push_str(&format!(" USING ({})", format_expr_sql(u)));
        }
        if let Some(wc) = &self.with_check_expr {
            sql.push_str(&format!(" WITH CHECK ({})", format_expr_sql(wc)));
        }
        sql
    }
}

/// A trigger of a table or view.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct TriggerSchema {
    pub id: u32,
    pub name: String,
    pub time: TriggerTime,
    pub level: TriggerLevel,
    pub events: TriggerEvents,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub old_table: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub new_table: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub condition: Option<Expr>,
    /// The function has no arguments, so its name is enough to find it.
    pub function_schema: String,
    pub function: String,
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub args: Vec<String>,
    #[serde(default = "default_true", skip_serializing_if = "is_true")]
    pub enabled: bool,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct ForeignKeyConstraint {
    #[serde(default)]
    pub name: Option<String>,
    pub columns: Vec<usize>,
    #[serde(default = "default_public_schema")]
    pub ref_schema: String,
    pub ref_table: String,
    pub ref_columns: Vec<String>,
    #[serde(default)]
    pub on_delete: ForeignKeyAction,
    /// Those of `columns` that `ON DELETE SET NULL` or `SET DEFAULT` changes. Nothing if that is all
    /// of them.
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub on_delete_columns: Vec<usize>,
    #[serde(default)]
    pub on_update: ForeignKeyAction,
    #[serde(default = "default_true", skip_serializing_if = "is_true")]
    pub validated: bool,
    #[serde(default, skip_serializing_if = "std::ops::Not::not")]
    pub deferrable: bool,
    #[serde(default, skip_serializing_if = "std::ops::Not::not")]
    pub initially_deferred: bool,
}

impl ForeignKeyConstraint {
    /// The columns that `ON DELETE SET NULL` or `SET DEFAULT` changes.
    pub fn set_on_delete(&self) -> &[usize] {
        match self.on_delete_columns.is_empty() {
            true => &self.columns,
            false => &self.on_delete_columns,
        }
    }

    /// `table` is the one that has this constraint.
    pub fn constraint_name(&self, table: &str) -> String {
        (self.name.clone()).unwrap_or_else(|| format!("{table}_{}_fkey", self.ref_table))
    }
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct ViewSchema {
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub comment: Option<String>,
    #[serde(default, skip_serializing_if = "std::collections::BTreeMap::is_empty")]
    pub column_comments: std::collections::BTreeMap<usize, String>,
    #[serde(default = "default_public_schema")]
    pub schema: String,
    pub name: String,
    /// See [`ViewSchema::reads`].
    pub query: Query,
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub triggers: Vec<TriggerSchema>,
    /// The tables and views that `query` names. Its names are bound to them: they include the schema
    /// or the table, and no `*` is left. `None` if an older version made the view, whose query is as
    /// it was written.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub reads: Option<Vec<ViewSource>>,
    /// Whether the times in `query` have an offset. Without one, they are in UTC.
    #[serde(default)]
    pub has_offsets: bool,
}

/// A table or view that a view reads.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct ViewSource {
    pub schema: String,
    pub name: String,
    /// The columns that the view uses.
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub columns: Vec<String>,
}

impl ViewSource {
    pub fn is(&self, schema: &str, name: &str) -> bool {
        self.schema.eq_ignore_ascii_case(schema) && self.name.eq_ignore_ascii_case(name)
    }

    pub fn has_column(&self, column: &str) -> bool {
        self.columns.iter().any(|c| c.eq_ignore_ascii_case(column))
    }
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct EnumSchema {
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub comment: Option<String>,
    #[serde(default = "default_public_schema")]
    pub schema: String,
    pub name: String,
    pub variants: Vec<String>,
    /// How often a label got another name. Transactions that wrote rows with the old one notice.
    #[serde(default)]
    pub renames: u32,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct DomainConstraint {
    pub name: String,
    pub expr: Expr,
    #[serde(default = "default_true", skip_serializing_if = "is_true")]
    pub validated: bool,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct DomainSchema {
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub comment: Option<String>,
    #[serde(default)]
    pub id: u32,
    #[serde(default = "default_public_schema")]
    pub schema: String,
    pub name: String,
    /// Resolved underlying storage DataType (following any parent domain chain).
    pub base_type: DataType,
    /// Immediate base type name when created over another domain, enum, or composite.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub base_type_name: Option<String>,
    /// True when the domain was declared as an array of `base_type_name` (e.g. `parent_domain[]`).
    #[serde(default, skip_serializing_if = "std::ops::Not::not")]
    pub base_is_array: bool,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub char_max_length: Option<u32>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub numeric_precision: Option<u16>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub numeric_scale: Option<u16>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub default_expr: Option<Expr>,
    #[serde(default, skip_serializing_if = "std::ops::Not::not")]
    pub not_null: bool,
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub constraints: Vec<DomainConstraint>,
}

impl DomainSchema {
    /// Canonical type name stored in `ColumnDef::type_display` / `Expr::Cast::type_name`
    /// (`name` in `public`, `schema.name` elsewhere).
    pub fn column_type_name(&self) -> String {
        if self.schema.eq_ignore_ascii_case("public") {
            self.name.clone()
        } else {
            format!("{}.{}", self.schema, self.name)
        }
    }

    /// Display name for error messages (`name` in `public`, `schema.name` elsewhere, quoted as needed).
    pub fn shown_name(&self) -> String {
        let name = pg_quote_ident(&self.name);
        if self.schema.eq_ignore_ascii_case("public") {
            name
        } else {
            format!("{}.{name}", pg_quote_ident(&self.schema))
        }
    }
}

/// A function that was made with `CREATE FUNCTION`, or a procedure.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct FunctionSchema {
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub comment: Option<String>,
    pub id: u32,
    #[serde(default)]
    pub kind: FunctionKind,
    #[serde(default = "default_public_schema")]
    pub schema: String,
    pub name: String,
    #[serde(default)]
    pub args: Vec<FunctionArg>,
    pub returns: FunctionReturns,
    /// `sql` or `plpgsql`
    pub language: String,
    pub body: String,
    #[serde(default)]
    pub options: FunctionOptions,
}

impl FunctionSchema {
    pub fn inputs(&self) -> impl Iterator<Item = &FunctionArg> {
        self.args.iter().filter(|a| a.is_input())
    }

    /// The arguments that a call has a place for. Unlike with functions, a `CALL` also names the
    /// `OUT` arguments.
    pub fn call_args(&self) -> impl Iterator<Item = &FunctionArg> {
        let is_procedure = self.kind == FunctionKind::Procedure;
        self.args
            .iter()
            .filter(move |a| is_procedure || a.is_input())
    }

    /// Those of the arguments and of the result.
    pub fn types(&self) -> impl Iterator<Item = &FunctionType> {
        (self.args.iter().map(|a| &a.ty)).chain([self.returns.ty()])
    }

    pub fn types_mut(&mut self) -> impl Iterator<Item = &mut FunctionType> {
        let (FunctionReturns::One(returns) | FunctionReturns::SetOf(returns)) = &mut self.returns;
        (self.args.iter_mut().map(|a| &mut a.ty)).chain([returns])
    }

    pub fn returns_set(&self) -> bool {
        matches!(self.returns, FunctionReturns::SetOf(_))
    }

    pub fn is_trigger(&self) -> bool {
        self.returns.ty().is("trigger")
    }

    /// `name(int4, text)`, as in error messages.
    pub fn signature(&self) -> String {
        let types: Vec<String> = self.inputs().map(|a| function_type_name(&a.ty)).collect();
        format!("{}({})", self.name, types.join(", "))
    }

    /// The same as other objects name it when they depend on it, without spaces.
    pub fn reference(&self) -> String {
        self.signature().replace(", ", ",")
    }

    /// Functions with the same name differ in the types of their arguments.
    pub fn key(&self) -> Vec<u8> {
        let types: Vec<String> = self.inputs().map(|a| function_type_name(&a.ty)).collect();
        let mut key = Self::key_prefix(&self.schema, &self.name);
        key.extend_from_slice(types.join(",").as_bytes());
        key.push(0);
        key
    }

    /// What the keys of all functions with this name start with.
    pub(crate) fn key_prefix(schema: &str, name: &str) -> Vec<u8> {
        [
            PREFIX_CAT_FUNCTION,
            schema.as_bytes(),
            b"\0",
            name.as_bytes(),
            b"\0",
        ]
        .concat()
    }
}

/// The name of a type in SQL.
pub fn function_type_name(ty: &FunctionType) -> String {
    match &ty.name {
        Some(name) if matches!(ty.data_type, DataType::Array(_)) => format!("{name}[]"),
        Some(name) => name.clone(),
        None => ty.data_type.pg_display_name(),
    }
}

/// A sequence. Its position is not part of this, as that is not subject to transactions.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct SequenceSchema {
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub comment: Option<String>,
    /// Shares its numbers with tables and indexes.
    pub id: u32,
    pub schema: String,
    pub name: String,
    /// `Int2`, `Int4` or `Int8`.
    pub data_type: DataType,
    pub start: i64,
    pub increment: i64,
    pub min_value: i64,
    pub max_value: i64,
    pub cycle: bool,
    pub cache: i64,
    /// Table and column that this is dropped with.
    #[serde(default)]
    pub owner: Option<(u32, String)>,
    /// Tells the key of its state. `RESTART` takes a new one, so that it can be rolled back.
    pub state_id: u32,
    /// The second part of that key. Those that replace an implicit one keep its state, so that
    /// branches which have not replaced it yet can be merged.
    #[serde(default)]
    pub state_column: u32,
    /// The first value of that state.
    pub first: i64,
    /// Whether `first` was handed out before.
    #[serde(default)]
    pub first_is_called: bool,
    /// The column that a sequence without a catalog entry of its own belongs to. Tables made
    /// before there were sequences count this way.
    #[serde(skip)]
    pub implicit: Option<usize>,
}

impl SequenceSchema {
    pub fn catalog_key(&self) -> Vec<u8> {
        sequence_catalog_key(&self.schema, &self.name)
    }

    pub fn state_key(&self) -> Vec<u8> {
        seq_key(self.state_id, self.state_column)
    }

    pub fn initial_state(&self) -> SequenceState {
        SequenceState::new(self.first, self.first_is_called, self.increment < 0)
    }

    /// The name with its schema, quoted where necessary.
    pub fn qualified_name(&self) -> String {
        let quote = crate::eval::pg_quote_ident;
        format!("{}.{}", quote(&self.schema), quote(&self.name))
    }

    /// Smallest and largest value of a type.
    pub fn bounds_of(data_type: &DataType) -> (i64, i64) {
        match data_type {
            DataType::Int2 => (i16::MIN.into(), i16::MAX.into()),
            DataType::Int4 => (i32::MIN.into(), i32::MAX.into()),
            _ => (i64::MIN, i64::MAX),
        }
    }

    /// The one of a `SERIAL` column made before there were sequences.
    pub(crate) fn implicit(table: &TableSchema, column: usize) -> Self {
        let col = &table.columns[column];
        Self {
            comment: None,
            // Above all others.
            id: 0x4000_0000 + table.id * 0x100 + column as u32,
            schema: table.schema.clone(),
            name: format!("{}_{}_seq", table.name, col.name),
            data_type: col.data_type.clone(),
            start: 1,
            increment: 1,
            min_value: 1,
            max_value: Self::bounds_of(&col.data_type).1,
            cycle: false,
            cache: 1,
            owner: Some((table.id, col.name.clone())),
            state_id: table.id,
            state_column: column as u32,
            first: 1,
            first_is_called: false,
            implicit: Some(column),
        }
    }
}

pub fn sequence_catalog_key(schema: &str, name: &str) -> Vec<u8> {
    let mut k = PREFIX_CAT_SEQUENCE.to_vec();
    k.extend_from_slice(schema.to_ascii_lowercase().as_bytes());
    k.push(b'.');
    k.extend_from_slice(name.to_ascii_lowercase().as_bytes());
    k
}

pub(crate) fn implicit_sequences(table: &TableSchema) -> impl Iterator<Item = SequenceSchema> + '_ {
    (table.columns.iter().enumerate())
        .filter(|(_, c)| c.auto_increment)
        .map(|(i, _)| SequenceSchema::implicit(table, i))
}

pub fn load_sequence<V: KvView + ?Sized>(
    view: &V,
    schema: &str,
    name: &str,
) -> SqlResult<Option<SequenceSchema>> {
    if let Some(raw) = view.kv_get(&sequence_catalog_key(schema, name))? {
        return Ok(Some(from_json(&raw)?));
    }
    if !may_be_implicit(name) {
        return Ok(None);
    }
    implicit_sequence(&view.kv_scan_prefix(PREFIX_CAT_TABLE)?, schema, name)
}

/// See [`SequenceSchema::implicit`].
fn may_be_implicit(name: &str) -> bool {
    name.to_ascii_lowercase().ends_with("_seq")
}

/// The tables that have an index with this name, by id. Two schemas can use the same one.
pub(crate) fn tables_with_index(view: &dyn KvView, name: &str) -> SqlResult<Vec<TableSchema>> {
    read_tables_with_index(&view.kv_scan_prefix(PREFIX_CAT_TABLE)?, name)
}

fn read_tables_with_index(tables: &Entries, name: &str) -> SqlResult<Vec<TableSchema>> {
    let names = Names::new("\"name\":", [name])?;
    let mut found = read_tables_where(tables, |raw| names.are_in(raw))?;
    found.retain(|t| has_index(&t.indexes, name));
    Ok(found)
}

/// The same, but the primary key counts as an index, too. Most of them have none in `indexes`.
pub(crate) fn tables_with_index_or_key(
    view: &dyn KvView,
    name: &str,
) -> SqlResult<Vec<TableSchema>> {
    // Without a name of its own, the key of `t` is `t_pkey`.
    let table = (name.len().checked_sub("_pkey".len()))
        .filter(|&i| name.is_char_boundary(i) && name[i..].eq_ignore_ascii_case("_pkey"))
        .map(|i| &name[..i]);
    let names = Names::new("\"name\":", [name].into_iter().chain(table))?;
    let keys = Names::new("\"pk_name\":", [name])?;
    let tables = view.kv_scan_prefix(PREFIX_CAT_TABLE)?;
    let mut found = read_tables_where(&tables, |raw| names.are_in(raw) || keys.are_in(raw))?;
    found.retain(|t| has_index(&t.indexes, name) || t.is_primary_key_named(name));
    Ok(found)
}

/// What has this name in a schema. Tables, views, sequences, indexes and composite types share their
/// names.
pub(crate) fn relation_kind(
    view: &dyn KvView,
    schema: &str,
    name: &str,
) -> SqlResult<Option<&'static str>> {
    if let Some(raw) = view.kv_get(&table_catalog_key_in_schema(schema, name))? {
        let head = TableHead::read(&raw)?;
        return Ok(Some(if head.is_matview() {
            "materialized view"
        } else {
            "table"
        }));
    }
    for (kind, key) in [
        ("view", view_catalog_key_in_schema(schema, name)),
        ("sequence", sequence_catalog_key(schema, name)),
    ] {
        if view.kv_get(&key)?.is_some() {
            return Ok(Some(kind));
        }
    }
    let tables = view.kv_scan_prefix(PREFIX_CAT_TABLE)?;
    if may_be_implicit(name) && implicit_sequence(&tables, schema, name)?.is_some() {
        return Ok(Some("sequence"));
    }
    let mut with_index = read_tables_with_index(&tables, name)?.into_iter();
    let is_index = with_index.any(|t| t.schema.eq_ignore_ascii_case(schema));
    if is_index {
        return Ok(Some("index"));
    }
    let is_type = view.kv_get(&composite_catalog_key(schema, name))?.is_some();
    Ok(is_type.then_some("type"))
}

/// All sequences by schema and name.
pub fn list_sequences<V: KvView + ?Sized>(view: &V) -> SqlResult<Vec<SequenceSchema>> {
    let implicit = list_tables(view)?;
    list_sequences_with(view, implicit.iter().flat_map(implicit_sequences))
}

/// The same, given those of `SERIAL` columns made before there were sequences.
pub(crate) fn list_sequences_with<V: KvView + ?Sized>(
    view: &V,
    implicit: impl IntoIterator<Item = SequenceSchema>,
) -> SqlResult<Vec<SequenceSchema>> {
    let mut all = (view.kv_scan_prefix(PREFIX_CAT_SEQUENCE)?.iter())
        .map(|(_, raw)| from_json(raw))
        .collect::<SqlResult<Vec<SequenceSchema>>>()?;
    all.extend(implicit);
    all.sort_by(|a, b| (&a.schema, &a.name).cmp(&(&b.schema, &b.name)));
    Ok(all)
}

impl ForeignKeyConstraint {
    pub fn references(&self, t: &TableSchema) -> bool {
        t.is_named(&self.ref_schema, &self.ref_table)
    }
}

impl TableSchema {
    /// Whether a GIN index holds the lexemes of `tsvector` values.
    pub fn is_text_index(&self, idx: &IndexSchema) -> bool {
        let first = idx.columns.first();
        idx.method == IndexMethod::Gin
            && !idx.starts_with_trigrams()
            && (idx.text_expression
                || first.is_some_and(|&c| self.columns[c].data_type == DataType::TsVector))
    }

    /// Do values of some columns have to be checked or computed, besides their constraints? Or does
    /// a trigger want to know about them?
    pub fn has_row_rules(&self) -> bool {
        !self.triggers.is_empty()
            || (self.columns.iter()).any(|c| c.generated_expr.is_some() || c.type_display.is_some())
    }

    pub fn col_index(&self, name: &str) -> Option<usize> {
        self.columns
            .iter()
            .position(|c| c.name.eq_ignore_ascii_case(name))
    }

    pub fn from_create(
        id: u32,
        name: String,
        columns: Vec<ColumnDef>,
        table_constraints: Vec<TableConstraint>,
    ) -> SqlResult<Self> {
        Self::from_create_in_schema(id, "public".into(), name, columns, table_constraints)
    }

    pub fn from_create_in_schema(
        id: u32,
        schema: String,
        name: String,
        mut columns: Vec<ColumnDef>,
        table_constraints: Vec<TableConstraint>,
    ) -> SqlResult<Self> {
        // Reject system column names and duplicate column names
        for i in 0..columns.len() {
            crate::ctid::reject_system_column_name(&columns[i].name)?;
            for j in (i + 1)..columns.len() {
                if columns[i].name.eq_ignore_ascii_case(&columns[j].name) {
                    return Err(SqlError::duplicate_column(&columns[j].name));
                }
            }
        }

        let mut primary_key = Vec::new();
        let mut pk_name: Option<String> = None;
        let mut pk_include = Vec::new();
        let mut pk_deferrable = false;
        let mut pk_initially_deferred = false;
        let mut parts = NewConstraints::new(&name);
        for (idx, col) in columns.iter().enumerate() {
            if col.primary_key {
                primary_key.push(idx);
            }
            parts.add_column(idx, col)?;
        }
        for tc in table_constraints {
            if let TableConstraint::PrimaryKey {
                name: cname,
                columns: cols,
                include,
                deferrable,
                initially_deferred,
            } = &tc
            {
                pk_name.clone_from(cname);
                primary_key = column_positions(&columns, cols, undefined_key_column)?;
                pk_include =
                    included_columns(&columns, &primary_key, include, undefined_key_column)?;
                pk_deferrable = *deferrable;
                pk_initially_deferred = *initially_deferred;
                for &idx in &primary_key {
                    columns[idx].nullable = false;
                    columns[idx].primary_key = true;
                }
            }
            parts.add_table_constraint(&columns, tc)?;
        }

        // Auto-create B-Tree indexes for a deferrable PRIMARY KEY and every UNIQUE constraint.
        let mut indexes: Vec<IndexSchema> = Vec::new();
        let mut next_idx_id = 1u32;
        let pk_index_id = if pk_deferrable && !primary_key.is_empty() {
            let idx_name = pk_name.clone().unwrap_or_else(|| format!("{name}_pkey"));
            let id = next_idx_id;
            next_idx_id += 1;
            indexes.push(IndexSchema::of_primary_key(
                id,
                idx_name,
                primary_key.clone(),
                pk_include.clone(),
                pk_initially_deferred,
            ));
            Some(id)
        } else {
            None
        };
        for constraint in &parts.unique {
            if has_index(&indexes, &constraint.name) {
                return Err(SqlError::duplicate_table(&constraint.name));
            }
            let id = next_idx_id;
            next_idx_id += 1;
            indexes.push(IndexSchema::of_constraint(id, constraint));
        }

        Ok(Self {
            comment: None,
            pk_comment: None,
            id,
            schema,
            name,
            columns,
            primary_key,
            pk_name,
            pk_include,
            pk_deferrable,
            pk_initially_deferred,
            pk_index_id,
            unique_names: parts.unique.iter().map(|u| u.name.clone()).collect(),
            unique_constraints: parts.unique.into_iter().map(|u| u.columns).collect(),
            foreign_keys: parts.foreign_keys,
            check_names: parts.checks.iter().map(|c| c.name.clone()).collect(),
            check_validated: parts.checks.iter().map(|c| c.validated).collect(),
            check_constraints: parts.checks.into_iter().map(|c| c.expr).collect(),
            indexes,
            triggers: Vec::new(),
            row_security_enabled: false,
            row_security_forced: false,
            policies: Vec::new(),
            has_offsets: true,
            min_version: None,
            matview_query: None,
            matview_populated: false,
            matview_reads: None,
        })
    }

    pub fn is_matview(&self) -> bool {
        self.matview_query.is_some()
    }

    pub fn is_unpopulated_matview(&self) -> bool {
        self.matview_query.is_some() && !self.matview_populated
    }

    /// Whether any column stores a catalog default value for older short rows.
    pub fn has_missing_defaults(&self) -> bool {
        self.columns.iter().any(|c| c.missing.is_some())
    }

    /// Whether any column uses a user-defined `DOMAIN` type.
    pub fn has_domain_columns(&self) -> bool {
        self.columns.iter().any(|c| c.is_domain)
    }

    /// Minimum catalog format version required by the features currently present on this table:
    /// - `Some(3)`: domain-typed columns (`ColumnDef.is_domain`), so v0.3.3 and earlier fail
    ///   closed instead of silently skipping domain `NOT NULL` / `CHECK` enforcement.
    /// - `Some(2)`: catalog-stored `missing` defaults, Row-Level Security enabled/forced, or
    ///   materialized views, so v0.3.2 and earlier fail closed while v0.3.3 reads them safely.
    /// - `None`: plain v1 table format (`"columns"`, no `"min_version"`).
    pub fn required_format_version(&self) -> Option<u32> {
        if self.has_domain_columns() {
            Some(TABLE_FORMAT_VERSION_V3)
        } else if self.has_missing_defaults()
            || self.row_security_enabled
            || self.row_security_forced
            || self.is_matview()
        {
            Some(TABLE_FORMAT_VERSION_V2)
        } else {
            None
        }
    }

    /// Effective `min_version` to persist: the version required by current features, while always
    /// preserving any higher future `min_version > MAX_TABLE_FORMAT_VERSION`.
    fn effective_min_version(&self) -> Option<u32> {
        let future = self.min_version.filter(|&v| v > MAX_TABLE_FORMAT_VERSION);
        match (self.required_format_version(), future) {
            (Some(req), Some(fut)) => Some(req.max(fut)),
            (Some(req), None) => Some(req),
            (None, Some(fut)) => Some(fut),
            (None, None) => None,
        }
    }

    /// Clear all catalog-stored missing defaults after every row has been rewritten at full width.
    pub fn clear_missing_defaults(&mut self) {
        for c in &mut self.columns {
            c.missing = None;
            c.missing_value = None;
        }
        self.min_version = self.effective_min_version();
    }

    /// Whether rows are keyed directly by `primary_key` in KV (false when keyless or deferrable PK).
    pub fn has_pk_row_key(&self) -> bool {
        !self.primary_key.is_empty() && !self.pk_deferrable
    }

    /// Whether rows are stored under implicit hidden rowids.
    pub fn has_implicit_rowid(&self) -> bool {
        !self.has_pk_row_key()
    }

    pub fn catalog_key(&self) -> Vec<u8> {
        table_catalog_key_in_schema(&self.schema, &self.name)
    }

    /// The values of a row of this table.
    pub fn decode_row(&self, raw: &[u8]) -> SqlResult<Vec<Value>> {
        RowDecoder::new(self).decode(raw)
    }

    pub fn is_named(&self, schema: &str, name: &str) -> bool {
        self.schema.eq_ignore_ascii_case(schema) && self.name.eq_ignore_ascii_case(name)
    }

    /// Give every unique and check constraint an explicit name. Tables created by older versions
    /// have none.
    pub(crate) fn fill_names(&mut self) {
        self.unique_names = (0..self.unique_constraints.len())
            .map(|i| self.unique_constraint_name(i))
            .collect();
        self.check_names = (0..self.check_constraints.len())
            .map(|i| self.check_constraint_name(i))
            .collect();
        self.check_validated
            .resize(self.check_constraints.len(), true);
    }

    pub(crate) fn constraint_names(&self) -> Vec<String> {
        let mut out: Vec<String> = self.indexes.iter().map(|i| i.name.clone()).collect();
        if !self.primary_key.is_empty() {
            out.push(self.primary_key_constraint_name());
        }
        out.extend((0..self.unique_constraints.len()).map(|i| self.unique_constraint_name(i)));
        out.extend((0..self.check_constraints.len()).map(|i| self.check_constraint_name(i)));
        out.extend(self.foreign_keys.iter().filter_map(|fk| fk.name.clone()));
        out
    }

    pub fn next_index_id(&self) -> u32 {
        self.indexes.iter().map(|i| i.id).max().unwrap_or(0) + 1
    }

    pub fn primary_key_constraint_name(&self) -> String {
        self.pk_name
            .clone()
            .unwrap_or_else(|| format!("{}_pkey", self.name))
    }

    pub(crate) fn is_primary_key_named(&self, name: &str) -> bool {
        !self.primary_key.is_empty()
            && (self.primary_key_constraint_name()).eq_ignore_ascii_case(name)
    }

    pub fn unique_constraint_name(&self, idx: usize) -> String {
        self.unique_names.get(idx).cloned().unwrap_or_else(|| {
            let cols = self
                .unique_constraints
                .get(idx)
                .map(|c| {
                    c.iter()
                        .filter_map(|&ci| self.columns.get(ci).map(|col| col.name.as_str()))
                        .collect::<Vec<_>>()
                        .join("_")
                })
                .unwrap_or_default();
            format!("{}_{}_key", self.name, cols)
        })
    }

    pub fn check_constraint_name(&self, idx: usize) -> String {
        self.check_names
            .get(idx)
            .cloned()
            .unwrap_or_else(|| format!("{}_check{}", self.name, idx + 1))
    }

    pub fn check_is_validated(&self, idx: usize) -> bool {
        self.check_validated.get(idx).copied().unwrap_or(true)
    }
}

/// `missing` is the error for a name that is none of `columns`.
pub(crate) fn column_positions(
    columns: &[ColumnDef],
    names: &[String],
    missing: impl Fn(&str) -> SqlError,
) -> SqlResult<Vec<usize>> {
    names
        .iter()
        .map(|n| {
            (columns.iter())
                .position(|c| c.name.eq_ignore_ascii_case(n))
                .ok_or_else(|| missing(n))
        })
        .collect()
}

fn is_included(include: &[String], column: &str) -> bool {
    include.iter().any(|c| c.eq_ignore_ascii_case(column))
}

/// The columns of an `INCLUDE`, by the names they have in the table. PostgreSQL also takes those that
/// are in the `key` already, which is most likely a mistake.
pub(crate) fn included_columns(
    columns: &[ColumnDef],
    key: &[usize],
    names: &[String],
    missing: impl Fn(&str) -> SqlError,
) -> SqlResult<Vec<String>> {
    (column_positions(columns, names, missing)?.into_iter())
        .map(|c| match key.contains(&c) {
            true => Err(SqlError::Pg {
                code: "42701",
                message: format!(
                    "included column \"{}\" is already a key column of the index",
                    columns[c].name
                ),
            }),
            false => Ok(columns[c].name.clone()),
        })
        .collect()
}

/// For a key made of a column that does not exist.
pub(crate) fn undefined_key_column(name: &str) -> SqlError {
    SqlError::Pg {
        code: "42703",
        message: format!("column \"{name}\" named in key does not exist"),
    }
}

pub(crate) fn has_index(indexes: &[IndexSchema], name: &str) -> bool {
    indexes.iter().any(|i| i.name.eq_ignore_ascii_case(name))
}

/// A unique constraint to add to a table.
pub(crate) struct NewUnique {
    pub name: String,
    pub columns: Vec<usize>,
    pub include: Vec<String>,
    pub nulls_not_distinct: bool,
    pub deferrable: bool,
    pub initially_deferred: bool,
}

/// A check constraint to add to a table.
pub(crate) struct NewCheck {
    pub name: String,
    pub expr: Expr,
    pub validated: bool,
}

/// Constraints to add to a table, with columns given by position. All of them get a name.
#[derive(Default)]
pub(crate) struct NewConstraints {
    table: String,
    /// Names already used by the table.
    taken: Vec<String>,
    pub unique: Vec<NewUnique>,
    pub foreign_keys: Vec<ForeignKeyConstraint>,
    pub checks: Vec<NewCheck>,
}

impl NewConstraints {
    pub fn new(table: &str) -> Self {
        Self {
            table: table.to_string(),
            ..Self::default()
        }
    }

    pub fn for_table(t: &TableSchema) -> Self {
        let mut new = Self::new(&t.name);
        new.taken = t.constraint_names();
        new
    }

    /// The given name, or else `{table}_{suffix}`, with a number if that is taken.
    fn name(&mut self, given: Option<String>, suffix: &str) -> SqlResult<String> {
        let taken = |n: &str| self.taken.iter().any(|t| t.eq_ignore_ascii_case(n));
        let name = match given {
            Some(n) if taken(&n) => {
                return Err(SqlError::duplicate_constraint(&n, &self.table));
            }
            Some(n) => n,
            None => {
                let base = format!("{}_{suffix}", self.table);
                let mut name = base.clone();
                let mut n = 0;
                while taken(&name) {
                    n += 1;
                    name = format!("{base}{n}");
                }
                name
            }
        };
        self.taken.push(name.clone());
        Ok(name)
    }

    /// Constraints written directly after a column definition.
    pub fn add_column(&mut self, idx: usize, col: &ColumnDef) -> SqlResult<()> {
        if col.unique {
            let name = self.name(None, &format!("{}_key", col.name))?;
            self.unique.push(NewUnique {
                name,
                columns: vec![idx],
                include: Vec::new(),
                nulls_not_distinct: false,
                deferrable: false,
                initially_deferred: false,
            });
        }
        if let Some(fk) = &col.references {
            let name = self.name(None, &format!("{}_fkey", col.name))?;
            self.foreign_keys.push(ForeignKeyConstraint {
                name: Some(name),
                columns: vec![idx],
                // Empty string means unqualified and will be resolved via `search_path`.
                ref_schema: fk.schema.clone().unwrap_or_default(),
                ref_table: fk.table.clone(),
                ref_columns: fk.column.iter().cloned().collect(),
                on_delete: fk.on_delete,
                on_delete_columns: Vec::new(),
                on_update: fk.on_update,
                validated: true,
                deferrable: false,
                initially_deferred: false,
            });
        }
        if let Some(check) = &col.check_expr {
            let name = self.name(None, &format!("{}_check", col.name))?;
            self.checks.push(NewCheck {
                name,
                expr: check.clone(),
                validated: true,
            });
        }
        Ok(())
    }

    /// Primary keys are up to the caller.
    pub fn add_table_constraint(
        &mut self,
        columns: &[ColumnDef],
        tc: TableConstraint,
    ) -> SqlResult<()> {
        match tc {
            TableConstraint::PrimaryKey { .. } => {}
            TableConstraint::Unique {
                name,
                columns: cols,
                include,
                nulls_not_distinct,
                deferrable,
                initially_deferred,
            } => {
                let all = [cols.as_slice(), &include].concat().join("_");
                let name = self.name(name, &format!("{all}_key"))?;
                let positions = column_positions(columns, &cols, undefined_key_column)?;
                let include =
                    included_columns(columns, &positions, &include, undefined_key_column)?;
                self.unique.push(NewUnique {
                    name,
                    columns: positions,
                    include,
                    nulls_not_distinct,
                    deferrable,
                    initially_deferred,
                });
            }
            TableConstraint::ForeignKey {
                name,
                columns: cols,
                ref_schema,
                ref_table,
                ref_columns,
                on_delete,
                on_delete_columns,
                on_update,
                not_valid,
                deferrable,
                initially_deferred,
            } => {
                let name = self.name(name, &format!("{}_fkey", cols.join("_")))?;
                let positions = |names| {
                    column_positions(columns, names, |name| SqlError::Pg {
                        code: "42703",
                        message: format!(
                            "column \"{name}\" referenced in foreign key constraint does not exist"
                        ),
                    })
                };
                let key = positions(&cols)?;
                let mut set_on_delete = Vec::new();
                for c in positions(&on_delete_columns)? {
                    if !key.contains(&c) {
                        return Err(SqlError::Pg {
                            code: "42P10",
                            message: format!(
                                "column \"{}\" referenced in ON DELETE SET action must be part of foreign key",
                                columns[c].name
                            ),
                        });
                    }
                    if !set_on_delete.contains(&c) {
                        set_on_delete.push(c);
                    }
                }
                self.foreign_keys.push(ForeignKeyConstraint {
                    name: Some(name),
                    columns: key,
                    // Empty string means unqualified and will be resolved via `search_path`.
                    ref_schema: ref_schema.unwrap_or_default(),
                    ref_table,
                    ref_columns,
                    on_delete,
                    on_delete_columns: set_on_delete,
                    on_update,
                    validated: !not_valid,
                    deferrable,
                    initially_deferred,
                });
            }
            TableConstraint::Check {
                name,
                expr,
                not_valid,
            } => {
                let mut used = BTreeSet::new();
                collect_column_names(&expr, &mut used);
                // Named after the column, if there is only one.
                let suffix = match (used.pop_first(), used.is_empty()) {
                    (Some(column), true) => format!("{column}_check"),
                    _ => "check".to_string(),
                };
                let name = self.name(name, &suffix)?;
                self.checks.push(NewCheck {
                    name,
                    expr,
                    validated: !not_valid,
                });
            }
        }
        Ok(())
    }
}

/// The names of all columns that `expr` reads, outside of subqueries.
pub(crate) fn collect_column_names(expr: &Expr, names: &mut BTreeSet<String>) {
    match expr {
        Expr::Identifier(name) => {
            names.insert(name.clone());
        }
        Expr::CompoundIdent(parts) => names.extend(parts.last().cloned()),
        _ => for_each_child(expr, &mut |e| collect_column_names(e, names)),
    }
}

/// Key helpers for KvistStore namespaces (all versioned & branchable together!).
pub fn table_catalog_key(name: &str) -> Vec<u8> {
    table_catalog_key_in_schema("public", name)
}

pub fn table_catalog_key_in_schema(schema: &str, name: &str) -> Vec<u8> {
    let mut k = PREFIX_CAT_TABLE.to_vec();
    let sch = schema.to_ascii_lowercase();
    if !sch.is_empty() && sch != "public" {
        k.extend_from_slice(sch.as_bytes());
        k.push(b'.');
    }
    k.extend_from_slice(name.to_ascii_lowercase().as_bytes());
    k
}

pub fn view_catalog_key(name: &str) -> Vec<u8> {
    view_catalog_key_in_schema("public", name)
}

pub fn view_catalog_key_in_schema(schema: &str, name: &str) -> Vec<u8> {
    let mut k = PREFIX_CAT_VIEW.to_vec();
    let sch = schema.to_ascii_lowercase();
    if !sch.is_empty() && sch != "public" {
        k.extend_from_slice(sch.as_bytes());
        k.push(b'.');
    }
    k.extend_from_slice(name.to_ascii_lowercase().as_bytes());
    k
}

pub fn enum_catalog_key(name: &str) -> Vec<u8> {
    enum_catalog_key_in_schema("public", name)
}

pub fn enum_catalog_key_in_schema(schema: &str, name: &str) -> Vec<u8> {
    let mut k = PREFIX_CAT_ENUM.to_vec();
    let sch = schema.to_ascii_lowercase();
    if !sch.is_empty() && sch != "public" {
        k.extend_from_slice(sch.as_bytes());
        k.push(b'.');
    }
    k.extend_from_slice(name.to_ascii_lowercase().as_bytes());
    k
}

pub fn schema_catalog_key(name: &str) -> Vec<u8> {
    let mut k = PREFIX_CAT_SCHEMA.to_vec();
    k.extend_from_slice(name.to_ascii_lowercase().as_bytes());
    k
}

pub fn db_catalog_key(name: &str) -> Vec<u8> {
    let mut k = PREFIX_CAT_DB.to_vec();
    k.extend_from_slice(name.to_ascii_lowercase().as_bytes());
    k
}

pub fn next_table_id_key() -> Vec<u8> {
    let mut k = PREFIX_CAT_META.to_vec();
    k.extend_from_slice(b"next_table_id");
    k
}

pub fn next_schema_id_key() -> Vec<u8> {
    let mut k = PREFIX_CAT_META.to_vec();
    k.extend_from_slice(b"next_schema_id");
    k
}

pub fn next_db_id_key() -> Vec<u8> {
    let mut k = PREFIX_CAT_META.to_vec();
    k.extend_from_slice(b"next_db_id");
    k
}

pub fn seq_key(table_id: u32, col_tag: u32) -> Vec<u8> {
    let mut k = PREFIX_CAT_SEQ.to_vec();
    k.extend_from_slice(&table_id.to_be_bytes());
    k.extend_from_slice(&col_tag.to_be_bytes());
    k
}

/// Catalog key for persisted per-table statistics (`\x01cat/stat/<table_id_be>`).
pub fn table_stats_key(table_id: u32) -> Vec<u8> {
    let mut k = Vec::with_capacity(PREFIX_CAT_STAT.len() + 4);
    k.extend_from_slice(PREFIX_CAT_STAT);
    k.extend_from_slice(&table_id.to_be_bytes());
    k
}

/// Whether `key` (already stripped of any database namespace) is a table-statistics key.
pub fn is_stats_key(key: &[u8]) -> bool {
    key.starts_with(PREFIX_CAT_STAT)
}

/// The first part of a key from [`seq_key`].
pub fn sequence_state_id(key: &[u8]) -> Option<u32> {
    let rest = key.strip_prefix(PREFIX_CAT_SEQ)?;
    rest.first_chunk().map(|id| u32::from_be_bytes(*id))
}

/// Length of a [`row_prefix`].
pub(crate) const ROW_PREFIX_LEN: usize = 5;
/// Length of an [`index_prefix`].
pub(crate) const INDEX_PREFIX_LEN: usize = 9;

pub fn row_prefix(table_id: u32) -> Vec<u8> {
    let mut k = Vec::with_capacity(ROW_PREFIX_LEN);
    k.push(PREFIX_ROW);
    k.extend_from_slice(&table_id.to_be_bytes());
    k
}

pub fn encode_row_key(table_id: u32, pk_values: &[Value]) -> Vec<u8> {
    let mut k = row_prefix(table_id);
    encode_sort_key(pk_values, &mut k);
    k
}

/// Zero-allocation stack-encoded row key for single-column integer primary keys (14 bytes!).
#[inline]
pub fn encode_row_key_i64_stack(table_id: u32, pk: i64) -> [u8; 14] {
    let mut k = [0u8; 14];
    k[0] = PREFIX_ROW;
    k[1..5].copy_from_slice(&table_id.to_be_bytes());
    k[5] = 0x02;
    let u = (pk as u64) ^ (1u64 << 63);
    k[6..14].copy_from_slice(&u.to_be_bytes());
    k
}

/// Zero-allocation stack-encoded row key for single-column UUID primary keys (22 bytes).
#[inline]
pub fn encode_row_key_uuid_stack(table_id: u32, pk: uuid::Uuid) -> [u8; 22] {
    let mut k = [0u8; 22];
    k[0] = PREFIX_ROW;
    k[1..5].copy_from_slice(&table_id.to_be_bytes());
    k[5] = 0x06;
    k[6..22].copy_from_slice(pk.as_bytes());
    k
}

/// Stack-backed row-key builder matching [`encode_row_key`] byte-for-byte without heap
/// allocation for keys up to 96 bytes.
pub struct RowKeyBuf {
    stack: [u8; 96],
    len: usize,
    heap: Vec<u8>,
}

impl RowKeyBuf {
    #[inline]
    pub fn new(table_id: u32) -> Self {
        let mut stack = [0u8; 96];
        stack[0] = PREFIX_ROW;
        stack[1..5].copy_from_slice(&table_id.to_be_bytes());
        Self {
            stack,
            len: 5,
            heap: Vec::new(),
        }
    }

    #[inline]
    fn push_bytes(&mut self, bytes: &[u8]) {
        if self.heap.is_empty() && self.len + bytes.len() <= self.stack.len() {
            self.stack[self.len..self.len + bytes.len()].copy_from_slice(bytes);
            self.len += bytes.len();
        } else {
            if self.heap.is_empty() {
                self.heap.reserve(self.len + bytes.len());
                self.heap.extend_from_slice(&self.stack[..self.len]);
            }
            self.heap.extend_from_slice(bytes);
        }
    }

    #[inline]
    pub fn push_i64(&mut self, v: i64) {
        let mut buf = [0u8; 9];
        buf[0] = 0x02;
        let u = (v as u64) ^ (1u64 << 63);
        buf[1..9].copy_from_slice(&u.to_be_bytes());
        self.push_bytes(&buf);
    }

    #[inline]
    pub fn push_uuid(&mut self, v: uuid::Uuid) {
        let mut buf = [0u8; 17];
        buf[0] = 0x06;
        buf[1..17].copy_from_slice(v.as_bytes());
        self.push_bytes(&buf);
    }

    #[inline]
    pub fn push_text(&mut self, s: &str) {
        self.push_bytes(&[0x04]);
        let bytes = s.as_bytes();
        if !bytes.contains(&0x00) {
            self.push_bytes(bytes);
        } else {
            for &b in bytes {
                if b == 0x00 {
                    self.push_bytes(&[0x00, 0xFF]);
                } else {
                    self.push_bytes(&[b]);
                }
            }
        }
        self.push_bytes(&[0x00, 0x00]);
    }

    #[inline]
    pub fn as_slice(&self) -> &[u8] {
        if self.heap.is_empty() {
            &self.stack[..self.len]
        } else {
            &self.heap
        }
    }
}

pub fn encode_implicit_row_key(table_id: u32, rowid: u64) -> Vec<u8> {
    encode_row_key(table_id, &[Value::Int64(rowid as i64)])
}

pub fn index_prefix(table_id: u32, index_id: u32) -> Vec<u8> {
    let mut k = Vec::with_capacity(INDEX_PREFIX_LEN);
    k.push(PREFIX_IDX);
    k.extend_from_slice(&table_id.to_be_bytes());
    k.extend_from_slice(&index_id.to_be_bytes());
    k
}

pub fn encode_index_lookup_prefix(table_id: u32, index_id: u32, idx_values: &[Value]) -> Vec<u8> {
    let mut k = index_prefix(table_id, index_id);
    encode_sort_key(idx_values, &mut k);
    k
}

pub fn encode_index_key(
    table_id: u32,
    index_id: u32,
    idx_values: &[Value],
    row_key: &[u8],
) -> Vec<u8> {
    let mut k = encode_index_lookup_prefix(table_id, index_id, idx_values);
    k.extend_from_slice(row_key);
    k
}

/// Split the row key off a B-Tree index entry (`prefix | value per column | row key`).
pub fn index_entry_row_key(entry: &[u8], columns: usize) -> SqlResult<&[u8]> {
    let mut rest = entry.get(9..).unwrap_or_default();
    for _ in 0..columns {
        let len =
            sort_key_value_len(rest).ok_or_else(|| SqlError::internal("corrupt index entry"))?;
        rest = &rest[len..];
    }
    Ok(rest)
}

/// Counters and states of sequences. Concurrent writers never conflict on them: the larger value
/// or later state wins.
pub fn is_counter_key(key: &[u8]) -> bool {
    // This is asked for every key that is written: do not build the other key for each.
    key.starts_with(PREFIX_CAT_SEQ)
        || key.starts_with(PREFIX_CAT_META) && key == next_table_id_key()
}

/// Table id embedded in a row key.
pub fn row_key_table_id(key: &[u8]) -> Option<u32> {
    if key.first() != Some(&PREFIX_ROW) {
        return None;
    }
    Some(u32::from_be_bytes(key.get(1..5)?.try_into().ok()?))
}

/// Callback invoked for each sampled `(key, value)` row during [`KvView::kv_sample_range`].
pub type SampleRowVisitor<'a> = dyn FnMut(&[u8], &[u8]) -> SqlResult<bool> + 'a;

/// Abstract read/write overlay so both autocommit and explicit MVCC transactions share one code path.
pub trait KvView {
    fn kv_get(&self, key: &[u8]) -> SqlResult<Option<Vec<u8>>>;
    /// Zero-copy point lookup passing the raw value slice to `f` when supported.
    /// Returns `Ok(true)` if the key existed and `f` ran, or `Ok(false)` if absent.
    fn kv_get_with(
        &self,
        key: &[u8],
        f: &mut dyn FnMut(&[u8]) -> SqlResult<()>,
    ) -> SqlResult<bool> {
        match self.kv_get(key)? {
            Some(v) => {
                f(&v)?;
                Ok(true)
            }
            None => Ok(false),
        }
    }
    fn kv_scan_prefix(&self, prefix: &[u8]) -> SqlResult<Vec<(Vec<u8>, Vec<u8>)>>;
    fn kv_range(
        &self,
        start: Option<&[u8]>,
        end: Option<&[u8]>,
    ) -> SqlResult<Vec<(Vec<u8>, Vec<u8>)>>;
    fn kv_range_limit(
        &self,
        start: Option<&[u8]>,
        end: Option<&[u8]>,
        limit: Option<usize>,
    ) -> SqlResult<Vec<(Vec<u8>, Vec<u8>)>> {
        let mut res = self.kv_range(start, end)?;
        if let Some(l) = limit {
            res.truncate(l);
        }
        Ok(res)
    }
    /// The last `limit` entries of `[start, end)`, in descending key order.
    fn kv_range_rev_limit(
        &self,
        start: Option<&[u8]>,
        end: Option<&[u8]>,
        limit: usize,
    ) -> SqlResult<Vec<(Vec<u8>, Vec<u8>)>> {
        let mut res = self.kv_range(start, end)?;
        res.reverse();
        res.truncate(limit);
        Ok(res)
    }
    /// Number of entries in `[start, end)`: exact for small ranges, a cheap estimate for large ones.
    fn kv_estimate_range(&self, start: Option<&[u8]>, end: Option<&[u8]>) -> SqlResult<u64> {
        Ok(self.kv_range(start, end)?.len() as u64)
    }
    /// Roughly how many entries `[start, end)` holds, from a few pages, without what
    /// [`Self::kv_pending_writes`] counts. Only for choosing a plan: this is never a tracked read.
    fn kv_rough_size(&self, start: Option<&[u8]>, end: Option<&[u8]>) -> SqlResult<u64>;

    /// Scan-resistant B+Tree range sampler for `ANALYZE` (reads pages via `get_no_promote`).
    ///
    /// Returns `Ok(Some(stats))` when backed directly by a CoW B+Tree snapshot (zero overlay),
    /// invoking `f(key, value)` in ascending key order for each sampled entry.
    /// Returns `Ok(None)` when an uncommitted transaction overlay or read-set tracker requires
    /// falling back to an exact overlay-aware scan.
    fn kv_sample_range(
        &self,
        _start: Option<&[u8]>,
        _end: Option<&[u8]>,
        _target_samples: usize,
        _seed: u64,
        _f: &mut SampleRowVisitor<'_>,
    ) -> SqlResult<Option<SampleRangeStats>> {
        Ok(None)
    }

    /// How many keys in `[start, end)` have uncommitted writes. Stops at `far`, and returns how many
    /// there are in all of the store then. Like `kv_rough_size`, this is only for choosing a plan.
    fn kv_pending_writes(&self, _: Option<&[u8]>, _: Option<&[u8]>, _far: usize) -> usize {
        0
    }

    /// Does it matter to others what is read? Then reading fewer keys is worth more than time.
    fn tracks_reads(&self) -> bool {
        false
    }

    /// The first of these keys is read next, and then the others. Their pages can be on their way
    /// until then. This is never a tracked read, and only changes how long the others take.
    fn kv_read_ahead(&self, _keys: Vec<&[u8]>) -> PagesAhead {
        PagesAhead::default()
    }

    /// Like `kv_get` for the key of a row, but columns that are not in `columns` may be left out.
    fn kv_get_columns(&self, key: &[u8], columns: &Columns<'_>) -> SqlResult<Option<Vec<u8>>> {
        let _ = columns;
        self.kv_get(key)
    }
    /// Like `kv_range_limit` for rows, but columns that are not in `columns` may be left out.
    fn kv_range_columns(
        &self,
        start: Option<&[u8]>,
        end: Option<&[u8]>,
        limit: Option<usize>,
        columns: &Columns<'_>,
    ) -> SqlResult<Vec<(Vec<u8>, Vec<u8>)>> {
        let _ = columns;
        self.kv_range_limit(start, end, limit)
    }
    /// Like `kv_range_rev_limit` for rows, but columns that are not in `columns` may be left out.
    fn kv_range_rev_columns(
        &self,
        start: Option<&[u8]>,
        end: Option<&[u8]>,
        limit: usize,
        columns: &Columns<'_>,
    ) -> SqlResult<Vec<(Vec<u8>, Vec<u8>)>> {
        let _ = columns;
        self.kv_range_rev_limit(start, end, limit)
    }
}

impl KvView for ReadSnapshot {
    fn kv_get(&self, key: &[u8]) -> SqlResult<Option<Vec<u8>>> {
        Ok(self.get(key)?)
    }

    fn kv_get_with(
        &self,
        key: &[u8],
        f: &mut dyn FnMut(&[u8]) -> SqlResult<()>,
    ) -> SqlResult<bool> {
        match self.get_with(key, f)? {
            Some(res) => res.map(|()| true),
            None => Ok(false),
        }
    }

    fn kv_scan_prefix(&self, prefix: &[u8]) -> SqlResult<Vec<(Vec<u8>, Vec<u8>)>> {
        Ok(self.scan_prefix(prefix)?)
    }

    fn kv_range(
        &self,
        start: Option<&[u8]>,
        end: Option<&[u8]>,
    ) -> SqlResult<Vec<(Vec<u8>, Vec<u8>)>> {
        Ok(self.range(start, end)?)
    }

    fn kv_range_limit(
        &self,
        start: Option<&[u8]>,
        end: Option<&[u8]>,
        limit: Option<usize>,
    ) -> SqlResult<Vec<(Vec<u8>, Vec<u8>)>> {
        Ok(self.range_limit(start, end, limit)?)
    }

    fn kv_range_rev_limit(
        &self,
        start: Option<&[u8]>,
        end: Option<&[u8]>,
        limit: usize,
    ) -> SqlResult<Vec<(Vec<u8>, Vec<u8>)>> {
        Ok(self.range_rev_limit(start, end, limit)?)
    }

    fn kv_estimate_range(&self, start: Option<&[u8]>, end: Option<&[u8]>) -> SqlResult<u64> {
        Ok(self.estimate_range(start, end)?)
    }

    fn kv_rough_size(&self, start: Option<&[u8]>, end: Option<&[u8]>) -> SqlResult<u64> {
        Ok(self.rough_range_size(start, end)?)
    }

    fn kv_sample_range(
        &self,
        start: Option<&[u8]>,
        end: Option<&[u8]>,
        target_samples: usize,
        seed: u64,
        f: &mut SampleRowVisitor<'_>,
    ) -> SqlResult<Option<SampleRangeStats>> {
        match self.sample_range(start, end, target_samples, seed, f) {
            Ok(stats) => Ok(Some(stats)),
            Err(Ok(store_err)) => Err(store_err.into()),
            Err(Err(sql_err)) => Err(sql_err),
        }
    }

    fn kv_read_ahead(&self, keys: Vec<&[u8]>) -> PagesAhead {
        self.read_ahead(keys)
    }

    fn kv_get_columns(&self, key: &[u8], columns: &Columns<'_>) -> SqlResult<Option<Vec<u8>>> {
        Ok(self.get_shortened(key, &|row| columns.shorten(row))?)
    }

    fn kv_range_columns(
        &self,
        start: Option<&[u8]>,
        end: Option<&[u8]>,
        limit: Option<usize>,
        columns: &Columns<'_>,
    ) -> SqlResult<Vec<(Vec<u8>, Vec<u8>)>> {
        Ok(self.range_shortened(start, end, limit, &|row| columns.shorten(row))?)
    }

    fn kv_range_rev_columns(
        &self,
        start: Option<&[u8]>,
        end: Option<&[u8]>,
        limit: usize,
        columns: &Columns<'_>,
    ) -> SqlResult<Vec<(Vec<u8>, Vec<u8>)>> {
        Ok(self.range_rev_shortened(start, end, limit, &|row| columns.shorten(row))?)
    }
}

/// Database-scoped `KvView` transparently prefixing every key with `db_prefix`.
pub struct DbScopedView<'a, V: KvView + ?Sized> {
    pub inner: &'a V,
    pub prefix: &'a [u8],
}

impl<'a, V: KvView + ?Sized> DbScopedView<'a, V> {
    /// A range of this database as one of the whole store.
    fn scope_range(&self, start: Option<&[u8]>, end: Option<&[u8]>) -> (Vec<u8>, Option<Vec<u8>>) {
        (
            start.map_or_else(|| self.prefix.to_vec(), |k| self.scope_key(k)),
            end.map_or_else(|| next_prefix(self.prefix), |k| Some(self.scope_key(k))),
        )
    }

    fn scope_key(&self, key: &[u8]) -> Vec<u8> {
        if self.prefix.is_empty() {
            return key.to_vec();
        }
        let mut out = Vec::with_capacity(self.prefix.len() + key.len());
        out.extend_from_slice(self.prefix);
        out.extend_from_slice(key);
        out
    }

    fn unscope_entries(&self, entries: Vec<(Vec<u8>, Vec<u8>)>) -> Vec<(Vec<u8>, Vec<u8>)> {
        if self.prefix.is_empty() {
            return entries;
        }
        let plen = self.prefix.len();
        entries
            .into_iter()
            .filter_map(|(k, v)| {
                if k.starts_with(self.prefix) {
                    Some((k[plen..].to_vec(), v))
                } else {
                    None
                }
            })
            .collect()
    }
}

impl<V: KvView + ?Sized> KvView for DbScopedView<'_, V> {
    fn kv_get(&self, key: &[u8]) -> SqlResult<Option<Vec<u8>>> {
        if self.prefix.is_empty() {
            self.inner.kv_get(key)
        } else {
            self.inner.kv_get(&self.scope_key(key))
        }
    }

    fn kv_get_with(
        &self,
        key: &[u8],
        f: &mut dyn FnMut(&[u8]) -> SqlResult<()>,
    ) -> SqlResult<bool> {
        if self.prefix.is_empty() {
            self.inner.kv_get_with(key, f)
        } else {
            self.inner.kv_get_with(&self.scope_key(key), f)
        }
    }

    fn kv_scan_prefix(&self, prefix: &[u8]) -> SqlResult<Vec<(Vec<u8>, Vec<u8>)>> {
        #[cfg(test)]
        if prefix == PREFIX_CAT_TABLE || prefix == PREFIX_CAT_SEQUENCE {
            crate::catalog_index::CAT_PREFIX_SCANS.with(|c| c.set(c.get() + 1));
        }
        if self.prefix.is_empty() {
            self.inner.kv_scan_prefix(prefix)
        } else {
            let scoped = self.scope_key(prefix);
            let entries = self.inner.kv_scan_prefix(&scoped)?;
            Ok(self.unscope_entries(entries))
        }
    }

    fn kv_range(
        &self,
        start: Option<&[u8]>,
        end: Option<&[u8]>,
    ) -> SqlResult<Vec<(Vec<u8>, Vec<u8>)>> {
        if self.prefix.is_empty() {
            self.inner.kv_range(start, end)
        } else {
            let (s, e) = self.scope_range(start, end);
            let entries = self.inner.kv_range(Some(&s), e.as_deref())?;
            Ok(self.unscope_entries(entries))
        }
    }

    fn kv_range_limit(
        &self,
        start: Option<&[u8]>,
        end: Option<&[u8]>,
        limit: Option<usize>,
    ) -> SqlResult<Vec<(Vec<u8>, Vec<u8>)>> {
        if self.prefix.is_empty() {
            self.inner.kv_range_limit(start, end, limit)
        } else {
            let (s, e) = self.scope_range(start, end);
            let entries = self.inner.kv_range_limit(Some(&s), e.as_deref(), limit)?;
            Ok(self.unscope_entries(entries))
        }
    }

    fn kv_range_rev_limit(
        &self,
        start: Option<&[u8]>,
        end: Option<&[u8]>,
        limit: usize,
    ) -> SqlResult<Vec<(Vec<u8>, Vec<u8>)>> {
        if self.prefix.is_empty() {
            return self.inner.kv_range_rev_limit(start, end, limit);
        }
        let s = self.scope_key(start.unwrap_or_default());
        let e = match end {
            Some(k) => Some(self.scope_key(k)),
            None => next_prefix(self.prefix),
        };
        let entries = (self.inner).kv_range_rev_limit(Some(&s), e.as_deref(), limit)?;
        Ok(self.unscope_entries(entries))
    }

    fn kv_estimate_range(&self, start: Option<&[u8]>, end: Option<&[u8]>) -> SqlResult<u64> {
        if self.prefix.is_empty() {
            return self.inner.kv_estimate_range(start, end);
        }
        let (s, e) = self.scope_range(start, end);
        self.inner.kv_estimate_range(Some(&s), e.as_deref())
    }

    fn kv_rough_size(&self, start: Option<&[u8]>, end: Option<&[u8]>) -> SqlResult<u64> {
        if self.prefix.is_empty() {
            return self.inner.kv_rough_size(start, end);
        }
        let (s, e) = self.scope_range(start, end);
        self.inner.kv_rough_size(Some(&s), e.as_deref())
    }

    fn kv_sample_range(
        &self,
        start: Option<&[u8]>,
        end: Option<&[u8]>,
        target_samples: usize,
        seed: u64,
        f: &mut SampleRowVisitor<'_>,
    ) -> SqlResult<Option<SampleRangeStats>> {
        if self.prefix.is_empty() {
            return self
                .inner
                .kv_sample_range(start, end, target_samples, seed, f);
        }
        let (s, e) = self.scope_range(start, end);
        let plen = self.prefix.len();
        let mut unscoped = |k: &[u8], v: &[u8]| -> SqlResult<bool> {
            if k.starts_with(self.prefix) {
                f(&k[plen..], v)
            } else {
                Ok(true)
            }
        };
        self.inner
            .kv_sample_range(Some(&s), e.as_deref(), target_samples, seed, &mut unscoped)
    }

    fn kv_pending_writes(&self, start: Option<&[u8]>, end: Option<&[u8]>, far: usize) -> usize {
        if self.prefix.is_empty() {
            return self.inner.kv_pending_writes(start, end, far);
        }
        let (s, e) = self.scope_range(start, end);
        self.inner.kv_pending_writes(Some(&s), e.as_deref(), far)
    }

    fn tracks_reads(&self) -> bool {
        self.inner.tracks_reads()
    }

    fn kv_read_ahead(&self, keys: Vec<&[u8]>) -> PagesAhead {
        if self.prefix.is_empty() {
            return self.inner.kv_read_ahead(keys);
        }
        let keys: Vec<_> = keys.into_iter().map(|key| self.scope_key(key)).collect();
        (self.inner).kv_read_ahead(keys.iter().map(Vec::as_slice).collect())
    }

    fn kv_get_columns(&self, key: &[u8], columns: &Columns<'_>) -> SqlResult<Option<Vec<u8>>> {
        self.inner.kv_get_columns(&self.scope_key(key), columns)
    }

    fn kv_range_columns(
        &self,
        start: Option<&[u8]>,
        end: Option<&[u8]>,
        limit: Option<usize>,
        columns: &Columns<'_>,
    ) -> SqlResult<Vec<(Vec<u8>, Vec<u8>)>> {
        let (s, e) = self.scope_range(start, end);
        let entries = (self.inner).kv_range_columns(Some(&s), e.as_deref(), limit, columns)?;
        Ok(self.unscope_entries(entries))
    }

    fn kv_range_rev_columns(
        &self,
        start: Option<&[u8]>,
        end: Option<&[u8]>,
        limit: usize,
        columns: &Columns<'_>,
    ) -> SqlResult<Vec<(Vec<u8>, Vec<u8>)>> {
        let (s, e) = self.scope_range(start, end);
        let entries = (self.inner).kv_range_rev_columns(Some(&s), e.as_deref(), limit, columns)?;
        Ok(self.unscope_entries(entries))
    }
}

/// Apply database namespace prefix to every op in a `WriteBatch` before committing to `KvistStore`.
pub fn scope_write_batch(batch: WriteBatch, db_prefix: &[u8]) -> WriteBatch {
    batch.with_key_prefix(db_prefix)
}

/// How deeply objects and arrays may be nested in the JSON of an entry. The parser allows a tree
/// of 1000 levels, which mostly take two objects each. Only function calls and queries take arrays
/// too, and need the most stack to evaluate.
const MAX_JSON_OBJECTS: usize = 2_300;
const MAX_JSON_ARRAYS: usize = 400;
/// The stack to read or change one of them, and the arrays around it.
const STACK_PER_OBJECT: usize = if cfg!(debug_assertions) {
    64 << 10
} else {
    16 << 10
};
/// Enough to change an entry as JSON.
pub(crate) const JSON_STACK: usize = MAX_JSON_OBJECTS * STACK_PER_OBJECT;

/// Read an entry of the catalog.
pub(crate) fn from_json<T: DeserializeOwned + Send>(raw: &[u8]) -> SqlResult<T> {
    let first = serde_json::from_slice(raw);
    // The parser of `serde_json` goes down 128 levels, but a long `a OR b OR ...` has more.
    let may_read_deeper = match &first {
        Err(e) if e.is_syntax() => {
            let (objects, arrays) = json_depth(raw);
            objects + arrays >= 128 && check_depth(raw).is_ok()
        }
        _ => false,
    };
    if !may_read_deeper {
        return first.map_err(|e| SqlError::internal(e.to_string()));
    }
    with_stack(JSON_STACK, || {
        let mut json = serde_json::Deserializer::from_slice(raw);
        json.disable_recursion_limit();
        let value = T::deserialize(&mut json).and_then(|value| json.end().map(|()| value));
        value.map_err(|e| SqlError::internal(e.to_string()))
    })?
}

/// Run `f` with a stack of its own, for recursion that needs more than a thread may have left.
pub(crate) fn with_stack<T: Send>(bytes: usize, f: impl FnOnce() -> T + Send) -> SqlResult<T> {
    std::thread::scope(|s| {
        let thread = std::thread::Builder::new().stack_size(bytes);
        let thread = thread
            .spawn_scoped(s, f)
            .map_err(|e| SqlError::internal(format!("cannot start a thread: {e}")))?;
        Ok(thread
            .join()
            .unwrap_or_else(|panic| std::panic::resume_unwind(panic)))
    })
}

/// Write an entry of the catalog, unless [`from_json`] could not read it again.
pub(crate) fn to_json(entry: &impl Serialize) -> SqlResult<Vec<u8>> {
    let raw = serde_json::to_vec(entry).map_err(|e| SqlError::internal(e.to_string()))?;
    check_depth(&raw)?;
    Ok(raw)
}

fn check_depth(raw: &[u8]) -> SqlResult<()> {
    let (objects, arrays) = json_depth(raw);
    if objects > MAX_JSON_OBJECTS || arrays > MAX_JSON_ARRAYS {
        return Err(SqlError::too_complex());
    }
    Ok(())
}

/// The most objects in each other, and the most arrays.
fn json_depth(raw: &[u8]) -> (usize, usize) {
    let (mut objects, mut arrays) = (0usize, 0usize);
    let (mut most_objects, mut most_arrays) = (0, 0);
    let (mut in_string, mut escaped) = (false, false);
    for &b in raw {
        match b {
            _ if escaped => escaped = false,
            b'\\' => escaped = in_string,
            b'"' => in_string = !in_string,
            _ if in_string => {}
            b'{' => {
                objects += 1;
                most_objects = most_objects.max(objects);
            }
            b'[' => {
                arrays += 1;
                most_arrays = most_arrays.max(arrays);
            }
            b'}' => objects = objects.saturating_sub(1),
            b']' => arrays = arrays.saturating_sub(1),
            _ => {}
        }
    }
    (most_objects, most_arrays)
}

#[cfg(test)]
thread_local! {
    /// How many tables [`read_table`] has decoded, for tests.
    pub(crate) static DECODED_TABLES: std::cell::Cell<usize> = const { std::cell::Cell::new(0) };
    /// The same for the views of [`list_views`].
    pub(crate) static DECODED_VIEWS: std::cell::Cell<usize> = const { std::cell::Cell::new(0) };
}

/// Read a table of the catalog.
pub(crate) fn read_table(raw: &[u8]) -> SqlResult<TableSchema> {
    #[cfg(test)]
    DECODED_TABLES.set(DECODED_TABLES.get() + 1);
    let mut table: TableSchema = from_json(raw)?;
    check_min_version(&table.name, table.min_version)?;
    if table.schema.is_empty() {
        table.schema = default_public_schema();
        for col in &mut table.columns {
            use_first_storage_type(&mut col.data_type);
        }
        move_keys_of_dropped_columns(&mut table);
    }
    for col in &mut table.columns {
        if let Some(hex) = &col.missing {
            let mut val = decode_missing_value(hex)?;
            if is_timestamp_type(&col.data_type) {
                drop_time_zone(&mut val);
            }
            if col.data_type == DataType::Numeric {
                to_numeric(&mut val);
            }
            if col.data_type.composite().is_some() {
                restore_type(&mut val, &col.data_type);
            }
            col.missing_value = Some(val);
        }
    }
    // Older versions stored names with a schema as they were written.
    let name = table.name.clone();
    for e in row_exprs(&mut table) {
        // One that is not of this table fails where it is used.
        let _ = settle_own(e, None, None, &name);
    }
    for fk in &mut table.foreign_keys {
        if fk.ref_schema.is_empty() {
            fk.ref_schema = table.schema.clone();
        }
    }
    if !table.has_offsets {
        crate::stored_times::pin_first_times(&mut table)?;
        table.has_offsets = true;
    }
    let keys = (table.unique_constraints.iter())
        .chain(table.indexes.iter().map(|i| &i.columns))
        .chain(table.foreign_keys.iter().map(|fk| &fk.columns))
        .chain([&table.primary_key]);
    if keys.flatten().any(|&c| c >= table.columns.len()) {
        return Err(SqlError::internal(format!(
            "corrupt catalog entry: table \"{}\" has a key on a column that does not exist",
            table.name
        )));
    }
    Ok(table)
}

/// In the versions without schemas, `DROP COLUMN` only corrected the primary key. Other keys may be
/// on the wrong column, or on none. Drop those of which the column or the entries are not certain.
fn move_keys_of_dropped_columns(table: &mut TableSchema) {
    let columns = &table.columns;
    let exist = |key: &[usize]| key.iter().all(|&c| c < columns.len());
    // Where the unique constraints are now.
    let mut moved: Vec<(Vec<usize>, Option<Vec<usize>>)> = Vec::new();
    table.indexes.retain_mut(|idx| {
        let named = (idx.name.strip_prefix(table.name.as_str()))
            .and_then(|n| n.strip_prefix('_')?.strip_suffix("_key"))
            .and_then(|n| columns_of_key(columns, n, &idx.columns));
        let new = match named {
            Some(named) if named == idx.columns => return true,
            None if exist(&idx.columns) => return true,
            // Those versions could not write to such a table, so the entries are right.
            Some(named) if !exist(&idx.columns) => Some(named),
            _ => None,
        };
        let old = std::mem::replace(&mut idx.columns, new.clone().unwrap_or_default());
        moved.push((old, new.clone()));
        new.is_some()
    });
    table.unique_constraints.retain_mut(|key| {
        match moved.iter().find(|(old, _)| old == key) {
            Some((_, new)) => key.clone_from(new.as_ref().unwrap_or(&Vec::new())),
            None if !exist(key) => key.clear(),
            None => {}
        }
        !key.is_empty()
    });
    table.foreign_keys.retain_mut(|fk| {
        let is_on = |c: &ColumnDef| {
            (c.references.as_ref()).is_some_and(|r| r.table.eq_ignore_ascii_case(&fk.ref_table))
        };
        // A constraint of a table may have more columns, and does not tell which.
        if !exist(&fk.columns) {
            let found = columns.iter().position(is_on);
            fk.columns = found
                .filter(|_| fk.columns.len() == 1)
                .into_iter()
                .collect();
        }
        !fk.columns.is_empty()
    });
}

/// The columns that a unique constraint got its name from, such as `a_b`. `key` is where they were.
fn columns_of_key(columns: &[ColumnDef], mut name: &str, key: &[usize]) -> Option<Vec<usize>> {
    let names: Option<Vec<_>> = (key.iter())
        .map(|&c| Some(columns.get(c)?.name.as_str()))
        .collect();
    if names.is_some_and(|names| names.join("_") == name) {
        return Some(key.to_vec());
    }
    let (_, first) = key.split_last()?;
    let mut found = Vec::with_capacity(key.len());
    for _ in first {
        let rest = |c: &ColumnDef| name.strip_prefix(c.name.as_str())?.strip_prefix('_');
        let (c, _) = (columns.iter().enumerate())
            .filter(|(_, c)| rest(c).is_some())
            .max_by_key(|(_, c)| c.name.len())?;
        name = rest(&columns[c])?;
        found.push(c);
    }
    found.push(columns.iter().position(|c| c.name == name)?);
    Some(found)
}

/// The versions without schemas took `NUMERIC` and `INTERVAL`, but stored floats and text, also in
/// the keys of rows and indexes. Columns of floats can be `NUMERIC`: they are read as numbers, and
/// [`crate::old_keys`] finds their keys. This does not work for intervals, or in arrays.
fn use_first_storage_type(data_type: &mut DataType) {
    match data_type {
        DataType::Interval => *data_type = DataType::Text,
        DataType::Array(element) if **element == DataType::Numeric => **element = DataType::Float8,
        DataType::Array(element) => use_first_storage_type(element),
        _ => {}
    }
}

fn is_timestamp_type(data_type: &DataType) -> bool {
    match data_type {
        DataType::Array(element) => is_timestamp_type(element),
        other => *other == DataType::Timestamp,
    }
}

/// Reads rows of a table that any version wrote, filling missing trailing columns with their
/// catalog default (or `NULL`).
#[derive(Debug, Clone)]
pub struct RowDecoder {
    columns: usize,
    /// Older versions stored `timestamp` as `timestamptz`.
    timestamps: Vec<usize>,
    /// The first version stored `numeric` as `float8`.
    numbers: Vec<usize>,
    /// Columns with rows as values, whose types are not stored with them.
    composites: Vec<(usize, DataType)>,
    /// Values for missing trailing columns. Empty when all missing columns are `NULL`.
    missing: Vec<Value>,
    /// Fast guard for single-column decode when no type fixups are needed.
    needs_fix: bool,
}

impl RowDecoder {
    pub fn new(table: &TableSchema) -> Self {
        let types = || table.columns.iter().map(|c| &c.data_type).enumerate();
        let timestamps: Vec<usize> = types()
            .filter(|(_, t)| is_timestamp_type(t))
            .map(|(i, _)| i)
            .collect();
        let numbers: Vec<usize> = types()
            .filter(|(_, t)| **t == DataType::Numeric)
            .map(|(i, _)| i)
            .collect();
        let composites: Vec<(usize, DataType)> = types()
            .filter(|(_, t)| t.composite().is_some())
            .map(|(i, t)| (i, t.clone()))
            .collect();
        let has_missing = table
            .columns
            .iter()
            .any(|c| c.missing_value.is_some() || c.missing.is_some());
        let missing = if has_missing {
            table
                .columns
                .iter()
                .map(|c| {
                    if let Some(v) = &c.missing_value {
                        v.clone()
                    } else if let Some(hex) = &c.missing {
                        decode_missing_value(hex).unwrap_or(Value::Null)
                    } else {
                        Value::Null
                    }
                })
                .collect()
        } else {
            Vec::new()
        };
        let needs_fix = !timestamps.is_empty() || !numbers.is_empty() || !composites.is_empty();
        Self {
            columns: table.columns.len(),
            timestamps,
            numbers,
            composites,
            missing,
            needs_fix,
        }
    }

    #[inline]
    fn missing_at(&self, column: usize) -> Value {
        match self.missing.get(column) {
            Some(v) => v.clone(),
            None => Value::Null,
        }
    }

    /// Leaves floats in `numeric` columns as they are. Keys of the first version are for those.
    pub fn with_old_numbers(mut self) -> Self {
        self.numbers.clear();
        self.needs_fix = !self.timestamps.is_empty() || !self.composites.is_empty();
        self
    }

    pub fn decode(&self, raw: &[u8]) -> SqlResult<Vec<Value>> {
        self.check_width(raw)?;
        let mut row = decode_row_with_capacity(raw, self.columns, &self.missing)
            .or_else(|e| self.decode_fast_insert(raw).ok_or(e))?;
        if row.len() < self.columns {
            if self.missing.is_empty() {
                row.resize(self.columns, Value::Null);
            } else {
                let start = row.len();
                row.extend(self.missing[start..self.columns].iter().cloned());
            }
        }
        if self.needs_fix {
            self.fix_numbers(&mut row);
            self.fix(&mut row);
        }
        Ok(row)
    }

    /// Returns how many of the columns the row has. Older rows may omit trailing columns, which
    /// then take their catalog `missing` value (or `NULL`).
    #[inline]
    fn check_width(&self, raw: &[u8]) -> SqlResult<usize> {
        let count = (split_shortened(raw).0.first_chunk()).map(|n| u16::from_le_bytes(*n) as usize);
        (count.filter(|&n| n <= self.columns))
            .ok_or_else(|| SqlError::internal("a row does not have the columns of its table"))
    }

    /// A row in which `now()` has the tag of a `tsvector` in a `timestamp` column. Only one way to
    /// insert did that, and just for rows of integers and times.
    #[cold]
    fn decode_fast_insert(&self, raw: &[u8]) -> Option<Vec<Value>> {
        let (raw, None) = split_shortened(raw) else {
            return None;
        };
        let (_, mut raw) = raw.split_at_checked(2)?;
        let mut row = Vec::with_capacity(self.columns);
        while let Some(&tag) = raw.split_off_first() {
            if tag == 0 {
                row.push(Value::Null);
                continue;
            }
            let n = i64::from_le_bytes(*raw.split_off(..8)?.first_chunk()?);
            row.push(match tag {
                2 => Value::Int64(n),
                7 => Value::Timestamp(n),
                14 if self.timestamps.contains(&row.len()) => Value::LocalTimestamp(n),
                _ => return None,
            });
        }
        (row.len() <= self.columns).then_some(row)
    }

    /// See [`decode_row_into_mask`].
    #[inline]
    pub fn decode_into_mask(
        &self,
        raw: &[u8],
        mask: &[bool],
        max_col: usize,
        out: &mut [Value],
    ) -> SqlResult<()> {
        let width = self.check_width(raw)?;
        let has_floats = match decode_row_into_mask(raw, mask, max_col, out, &self.missing) {
            Ok(has_floats) => has_floats,
            Err(e) => {
                let row = self.decode_fast_insert(raw).ok_or(e)?;
                for ((to, value), _) in out.iter_mut().zip(row).zip(mask).filter(|(_, m)| **m) {
                    *to = value;
                }
                false
            }
        };
        // `out` may still hold another row.
        if width < max_col {
            if self.missing.is_empty() {
                for c in width..max_col {
                    if mask[c] {
                        out[c] = Value::Null;
                    }
                }
            } else {
                for c in width..max_col {
                    if mask[c] {
                        out[c] = self.missing[c].clone();
                    }
                }
            }
        }
        if has_floats {
            self.fix_numbers(out);
        }
        if self.needs_fix {
            self.fix(out);
        }
        Ok(())
    }

    /// Like [`Self::decode`], with [`Value::NotLoaded`] for the columns that are not wanted.
    pub fn decode_columns(&self, raw: &[u8], columns: &Columns<'_>) -> SqlResult<Vec<Value>> {
        let mut out = row_not_loaded(columns.table_id, self.columns);
        self.decode_into_mask(raw, &columns.wanted, columns.end, &mut out)?;
        Ok(out)
    }

    /// See [`decode_row_single`].
    #[inline]
    pub fn decode_single(&self, raw: &[u8], column: usize) -> SqlResult<Value> {
        let width = self.check_width(raw)?;
        if column >= width {
            return Ok(self.missing_at(column));
        }
        let mut value = decode_row_single(raw, column, &self.missing).or_else(|e| {
            let row = self.decode_fast_insert(raw);
            row.and_then(|r| r.into_iter().nth(column)).ok_or(e)
        })?;
        if self.needs_fix {
            if self.timestamps.contains(&column) {
                drop_time_zone(&mut value);
            }
            if self.numbers.contains(&column) {
                to_numeric(&mut value);
            }
            if let Some((_, ty)) = self.composites.iter().find(|(c, _)| *c == column) {
                restore_type(&mut value, ty);
            }
        }
        Ok(value)
    }

    /// Whether `column` in `raw` is NULL, without decoding any value.
    #[inline]
    pub fn is_null(&self, raw: &[u8], column: usize) -> SqlResult<bool> {
        let width = self.check_width(raw)?;
        if column >= width {
            return Ok(self.missing_at(column).is_null());
        }
        row_column_is_null(raw, column, &self.missing).or_else(|e| {
            let row = self.decode_fast_insert(raw).ok_or(e)?;
            Ok(row.get(column).is_none_or(Value::is_null))
        })
    }

    fn fix_numbers(&self, row: &mut [Value]) {
        for &c in &self.numbers {
            if let Some(v) = row.get_mut(c) {
                to_numeric(v);
            }
        }
    }

    fn fix(&self, row: &mut [Value]) {
        for &c in &self.timestamps {
            if let Some(v) = row.get_mut(c) {
                drop_time_zone(v);
            }
        }
        for (c, ty) in &self.composites {
            if let Some(v) = row.get_mut(*c) {
                restore_type(v, ty);
            }
        }
    }
}

#[inline]
fn to_numeric(value: &mut Value) {
    if let Value::Float64(f) = value {
        *value = numeric_of(*f);
    }
}

#[cold]
#[inline(never)]
fn numeric_of(f: f64) -> Value {
    PgNumeric::from_f64(f).map_or(Value::Float64(f), Value::Numeric)
}

fn drop_time_zone(value: &mut Value) {
    match value {
        Value::Timestamp(us) => *value = Value::LocalTimestamp(*us),
        Value::Array(items) => items.iter_mut().for_each(drop_time_zone),
        _ => {}
    }
}

/// Read a view of the catalog.
pub(crate) fn read_view(raw: &[u8]) -> SqlResult<ViewSchema> {
    let mut view: ViewSchema = from_json(raw)?;
    if view.reads.is_none() && query_uses_ctid(&view.query).has_open_names {
        // If it is not certain what they mean, reading the view fails.
        let mut query = view.query.clone();
        if settle_query(&mut query, &Stored).is_ok() {
            view.query = query;
        }
    }
    Ok(view)
}

pub fn load_view<V: KvView + ?Sized>(view: &V, name: &str) -> SqlResult<Option<ViewSchema>> {
    load_view_in_schema(view, "public", name)
}

#[cfg(test)]
thread_local!(pub(crate) static VIEW_LOADS: std::cell::Cell<u32> = const { std::cell::Cell::new(0) });

pub fn load_view_in_schema<V: KvView + ?Sized>(
    view: &V,
    schema: &str,
    name: &str,
) -> SqlResult<Option<ViewSchema>> {
    let key = view_catalog_key_in_schema(schema, name);
    let Some(bytes) = view.kv_get(&key)? else {
        return Ok(None);
    };
    #[cfg(test)]
    VIEW_LOADS.set(VIEW_LOADS.get() + 1);
    Ok(Some(read_view(&bytes)?))
}

pub fn list_views<V: KvView + ?Sized>(view: &V) -> SqlResult<Vec<ViewSchema>> {
    let entries = view.kv_scan_prefix(PREFIX_CAT_VIEW)?;
    #[cfg(test)]
    DECODED_VIEWS.set(DECODED_VIEWS.get() + entries.len());
    let mut out = Vec::with_capacity(entries.len());
    for (_, bytes) in entries {
        out.push(read_view(&bytes)?);
    }
    Ok(out)
}

pub fn list_enums<V: KvView + ?Sized>(view: &V) -> SqlResult<Vec<EnumSchema>> {
    let entries = view.kv_scan_prefix(PREFIX_CAT_ENUM)?;
    let mut out = Vec::with_capacity(entries.len());
    for (_, bytes) in entries {
        let es: EnumSchema = from_json(&bytes)?;
        out.push(es);
    }
    Ok(out)
}

pub fn composite_catalog_key(schema: &str, name: &str) -> Vec<u8> {
    let mut key = PREFIX_CAT_COMPOSITE.to_vec();
    key.extend_from_slice(format!("{schema}.{name}").to_ascii_lowercase().as_bytes());
    key
}

pub fn load_composite<V: KvView + ?Sized>(
    view: &V,
    schema: &str,
    name: &str,
) -> SqlResult<Option<CompositeSchema>> {
    let raw = view.kv_get(&composite_catalog_key(schema, name))?;
    raw.map(|raw| from_json(&raw)).transpose()
}

pub fn list_composites<V: KvView + ?Sized>(view: &V) -> SqlResult<Vec<CompositeSchema>> {
    let entries = view.kv_scan_prefix(PREFIX_CAT_COMPOSITE)?;
    entries.iter().map(|(_, bytes)| from_json(bytes)).collect()
}

pub fn domain_catalog_key(schema: &str, name: &str) -> Vec<u8> {
    let mut key = PREFIX_CAT_DOMAIN.to_vec();
    key.extend_from_slice(format!("{schema}.{name}").to_ascii_lowercase().as_bytes());
    key
}

pub fn load_domain<V: KvView + ?Sized>(
    view: &V,
    schema: &str,
    name: &str,
) -> SqlResult<Option<DomainSchema>> {
    let raw = view.kv_get(&domain_catalog_key(schema, name))?;
    raw.map(|raw| from_json(&raw)).transpose()
}

pub fn list_domains<V: KvView + ?Sized>(view: &V) -> SqlResult<Vec<DomainSchema>> {
    let entries = view.kv_scan_prefix(PREFIX_CAT_DOMAIN)?;
    let mut out: Vec<DomainSchema> = entries
        .iter()
        .map(|(_, bytes)| from_json(bytes))
        .collect::<SqlResult<_>>()?;
    out.sort_by_key(|d| d.id);
    Ok(out)
}

pub fn list_functions<V: KvView + ?Sized>(view: &V) -> SqlResult<Vec<FunctionSchema>> {
    let entries = view.kv_scan_prefix(PREFIX_CAT_FUNCTION)?;
    entries.iter().map(|(_, bytes)| from_json(bytes)).collect()
}

pub fn load_enum_in_schema<V: KvView + ?Sized>(
    view: &V,
    schema: &str,
    name: &str,
) -> SqlResult<Option<EnumSchema>> {
    let key = enum_catalog_key_in_schema(schema, name);
    let Some(bytes) = view.kv_get(&key)? else {
        return Ok(None);
    };
    let es: EnumSchema = from_json(&bytes)?;
    Ok(Some(es))
}

pub fn list_schemas<V: KvView + ?Sized>(view: &V) -> SqlResult<Vec<SchemaMeta>> {
    let entries = view.kv_scan_prefix(PREFIX_CAT_SCHEMA)?;
    let mut out = Vec::with_capacity(entries.len());
    for (_, bytes) in entries {
        let sm: SchemaMeta = from_json(&bytes)?;
        out.push(sm);
    }
    out.sort_by_key(|s| s.id);
    Ok(out)
}

pub fn load_schema<V: KvView + ?Sized>(view: &V, name: &str) -> SqlResult<Option<SchemaMeta>> {
    if name.eq_ignore_ascii_case("public") {
        return Ok(Some(SchemaMeta {
            comment: None,
            id: 2200,
            name: "public".into(),
        }));
    }
    let key = schema_catalog_key(name);
    let Some(bytes) = view.kv_get(&key)? else {
        return Ok(None);
    };
    let sm: SchemaMeta = from_json(&bytes)?;
    Ok(Some(sm))
}

pub fn schema_oid<V: KvView + ?Sized>(view: &V, name: &str) -> i64 {
    match name.to_ascii_lowercase().as_str() {
        "pg_catalog" => 11,
        "public" => 2200,
        "information_schema" => 13000,
        other => load_schema(view, other)
            .ok()
            .flatten()
            .map(|s| 16000 + s.id as i64)
            .unwrap_or(2200),
    }
}

pub fn list_databases<V: KvView + ?Sized>(root_view: &V) -> SqlResult<Vec<DatabaseMeta>> {
    let entries = root_view.kv_scan_prefix(PREFIX_CAT_DB)?;
    let mut out = Vec::with_capacity(entries.len());
    for (_, bytes) in entries {
        let dm: DatabaseMeta = from_json(&bytes)?;
        out.push(dm);
    }
    out.sort_by_key(|d| d.id);
    Ok(out)
}

pub fn load_database<V: KvView + ?Sized>(
    root_view: &V,
    name: &str,
) -> SqlResult<Option<DatabaseMeta>> {
    if is_default_database(name) {
        return Ok(Some(DatabaseMeta {
            id: 1,
            name: if name.is_empty() {
                "postgres".into()
            } else {
                name.to_ascii_lowercase()
            },
        }));
    }
    let key = db_catalog_key(name);
    let Some(bytes) = root_view.kv_get(&key)? else {
        return Ok(None);
    };
    let dm: DatabaseMeta = from_json(&bytes)?;
    Ok(Some(dm))
}

pub fn load_table<V: KvView + ?Sized>(view: &V, name: &str) -> SqlResult<Option<TableSchema>> {
    load_table_in_schema(view, "public", name)
}

pub fn load_table_in_schema<V: KvView + ?Sized>(
    view: &V,
    schema: &str,
    name: &str,
) -> SqlResult<Option<TableSchema>> {
    let key = table_catalog_key_in_schema(schema, name);
    let Some(bytes) = view.kv_get(&key)? else {
        return Ok(None);
    };
    Ok(Some(read_table(&bytes)?))
}

/// Strip an optional `[PREFIX_DB_NS, db_name..., 0x00]` namespace prefix from a physical key.
#[inline]
pub fn strip_db_namespace(key: &[u8]) -> &[u8] {
    kvist_store::strip_database_prefix(key)
}

/// Split a physical key into its database prefix and the key inside that database.
pub(crate) fn split_db_namespace(key: &[u8]) -> (&[u8], &[u8]) {
    key.split_at(key.len() - strip_db_namespace(key).len())
}

pub fn resolve_table_in_search_path<V: KvView + ?Sized>(
    view: &V,
    schema: Option<&str>,
    name: &str,
    search_path: &[String],
) -> SqlResult<Option<TableSchema>> {
    if let Some(s) = schema {
        return load_table_in_schema(view, s, name);
    }
    for sp in search_path {
        // A view in an earlier schema shadows a table of the same name in a later schema.
        if load_view_in_schema(view, sp, name)?.is_some() {
            return Ok(None);
        }
        if let Some(tbl) = load_table_in_schema(view, sp, name)? {
            return Ok(Some(tbl));
        }
    }
    Ok(None)
}

pub fn list_tables<V: KvView + ?Sized>(view: &V) -> SqlResult<Vec<TableSchema>> {
    let entries = view.kv_scan_prefix(PREFIX_CAT_TABLE)?;
    let mut out = Vec::with_capacity(entries.len());
    for (_, bytes) in entries {
        out.push(read_table(&bytes)?);
    }
    out.sort_by_key(|t| t.id);
    Ok(out)
}

/// What the catalog tables need to know about every table: all but the details of its columns, which
/// take the longest to decode.
#[derive(Debug, Deserialize)]
pub(crate) struct TableHead {
    pub id: u32,
    /// Empty while reading an entry from before there were schemas: see [`read_table`].
    #[serde(default)]
    pub schema: String,
    pub name: String,
    #[serde(alias = "stored_columns")]
    pub columns: Vec<ColumnHead>,
    #[serde(deserialize_with = "count")]
    pub primary_key: usize,
    #[serde(default)]
    pub pk_name: Option<String>,
    #[serde(default, deserialize_with = "count")]
    pub pk_include: usize,
    #[serde(deserialize_with = "count")]
    pub unique_constraints: usize,
    pub foreign_keys: Vec<Reference>,
    #[serde(deserialize_with = "count")]
    pub check_constraints: usize,
    /// Without the one of a deferrable primary key, which the catalog shows as that of the key.
    pub indexes: Vec<IndexHead>,
    #[serde(default)]
    pk_index_id: Option<u32>,
    #[serde(default, deserialize_with = "count")]
    pub triggers: usize,
    #[serde(default)]
    min_version: Option<u32>,
    #[serde(default)]
    pub row_security_enabled: bool,
    #[serde(default)]
    pub row_security_forced: bool,
    #[serde(default, deserialize_with = "count")]
    pub policies: usize,
    #[serde(default)]
    pub matview_query: Option<String>,
    #[serde(default)]
    pub matview_populated: bool,
}

#[derive(Debug, Deserialize)]
pub(crate) struct ColumnHead {
    pub auto_increment: bool,
}

#[derive(Debug, Deserialize)]
pub(crate) struct Reference {
    #[serde(default = "default_public_schema")]
    pub ref_schema: String,
    pub ref_table: String,
}

#[derive(Debug, Deserialize)]
pub(crate) struct IndexHead {
    pub id: u32,
    pub name: String,
    #[serde(deserialize_with = "count")]
    columns: usize,
    method: IndexMethod,
    #[serde(default, deserialize_with = "count")]
    expressions: usize,
    #[serde(default)]
    access_method: Option<String>,
    #[serde(default)]
    pub operator_classes: Vec<String>,
    #[serde(default, deserialize_with = "count")]
    include_columns: usize,
}

impl IndexHead {
    /// The number of its columns, with those of `INCLUDE`.
    pub fn all_columns(&self) -> usize {
        self.include_columns
            + match self.expressions {
                0 => self.columns,
                n => n,
            }
    }

    pub fn method_name(&self) -> &str {
        self.access_method.as_deref().unwrap_or(self.method.name())
    }
}

/// The length of a list, without decoding what is in it.
fn count<'de, D: Deserializer<'de>>(list: D) -> Result<usize, D::Error> {
    Vec::<IgnoredAny>::deserialize(list).map(|items| items.len())
}

impl TableHead {
    fn read(raw: &[u8]) -> SqlResult<Self> {
        let mut head: Self = from_json(raw)?;
        check_min_version(&head.name, head.min_version)?;
        if head.schema.is_empty() {
            head = Self::of(&read_table(raw)?);
        }
        for fk in &mut head.foreign_keys {
            if fk.ref_schema.is_empty() {
                fk.ref_schema.clone_from(&head.schema);
            }
        }
        if let Some(id) = head.pk_index_id {
            head.indexes.retain(|i| i.id != id);
        }
        Ok(head)
    }

    fn of(t: &TableSchema) -> Self {
        let index = |i: &IndexSchema| IndexHead {
            id: i.id,
            name: i.name.clone(),
            columns: i.columns.len(),
            method: i.method,
            expressions: i.expressions.len(),
            access_method: i.access_method.clone(),
            operator_classes: i.operator_classes.clone(),
            include_columns: i.include_columns.len(),
        };
        let reference = |fk: &ForeignKeyConstraint| Reference {
            ref_schema: fk.ref_schema.clone(),
            ref_table: fk.ref_table.clone(),
        };
        Self {
            id: t.id,
            schema: t.schema.clone(),
            name: t.name.clone(),
            columns: (t.columns.iter())
                .map(|c| ColumnHead {
                    auto_increment: c.auto_increment,
                })
                .collect(),
            primary_key: t.primary_key.len(),
            pk_name: t.pk_name.clone(),
            pk_include: t.pk_include.len(),
            unique_constraints: t.unique_constraints.len(),
            foreign_keys: t.foreign_keys.iter().map(reference).collect(),
            check_constraints: t.check_constraints.len(),
            indexes: t.indexes.iter().map(index).collect(),
            triggers: t.triggers.len(),
            row_security_enabled: t.row_security_enabled,
            row_security_forced: t.row_security_forced,
            policies: t.policies.len(),
            pk_index_id: t.pk_index_id,
            min_version: t.min_version,
            matview_query: t.matview_query.clone(),
            matview_populated: t.matview_populated,
        }
    }

    pub fn is_matview(&self) -> bool {
        self.matview_query.is_some()
    }

    pub fn primary_key_name(&self) -> Option<String> {
        let name = || (self.pk_name.clone()).unwrap_or_else(|| format!("{}_pkey", self.name));
        (self.primary_key > 0).then(name)
    }

    pub fn constraints(&self) -> usize {
        usize::from(self.primary_key > 0)
            + self.unique_constraints
            + self.foreign_keys.len()
            + self.check_constraints
    }
}

/// The heads of all tables by id, and the sequences of `SERIAL` columns made before there were
/// sequences.
pub(crate) fn list_table_heads(
    view: &dyn KvView,
) -> SqlResult<(Vec<TableHead>, Vec<SequenceSchema>)> {
    let entries = view.kv_scan_prefix(PREFIX_CAT_TABLE)?;
    let mut heads = Vec::with_capacity(entries.len());
    let mut sequences = Vec::new();
    for (_, raw) in entries {
        let head = TableHead::read(&raw)?;
        if head.columns.iter().any(|c| c.auto_increment) {
            sequences.extend(implicit_sequences(&read_table(&raw)?));
        }
        heads.push(head);
    }
    heads.sort_by_key(|t| t.id);
    Ok((heads, sequences))
}

/// Lowercase schema and name of a table.
type TableName = (String, String);

/// Which tables of a database have foreign keys to which.
#[derive(Default)]
pub(crate) struct References {
    /// Id, schema and name of the tables referencing a table.
    children: HashMap<TableName, Vec<(u32, String, String)>>,
    with_triggers: HashSet<TableName>,
}

impl References {
    /// This decodes only the foreign keys of the tables.
    pub fn load(view: &dyn KvView) -> SqlResult<Self> {
        #[derive(Deserialize)]
        struct Table {
            id: u32,
            #[serde(default = "default_public_schema")]
            schema: String,
            name: String,
            foreign_keys: Vec<Reference>,
            #[serde(default)]
            triggers: Vec<IgnoredAny>,
        }
        #[derive(Deserialize)]
        struct Reference {
            #[serde(default = "default_public_schema")]
            ref_schema: String,
            ref_table: String,
        }
        let mut refs = Self::default();
        for (_, bytes) in view.kv_scan_prefix(PREFIX_CAT_TABLE)? {
            let t: Table = from_json(&bytes)?;
            if !t.triggers.is_empty() {
                refs.with_triggers.insert(Self::key(&t.schema, &t.name));
            }
            for fk in &t.foreign_keys {
                let ref_schema = if fk.ref_schema.is_empty() {
                    t.schema.as_str()
                } else {
                    fk.ref_schema.as_str()
                };
                let parent = Self::key(ref_schema, &fk.ref_table);
                let children = refs.children.entry(parent).or_default();
                children.push((t.id, t.schema.clone(), t.name.clone()));
            }
        }
        for children in refs.children.values_mut() {
            children.sort();
            children.dedup();
        }
        Ok(refs)
    }

    fn key(schema: &str, name: &str) -> TableName {
        (schema.to_ascii_lowercase(), name.to_ascii_lowercase())
    }

    /// Id, schema and name of the tables with a foreign key to `parent`, by id.
    pub fn children(&self, parent: &TableSchema) -> &[(u32, String, String)] {
        let key = Self::key(&parent.schema, &parent.name);
        self.children.get(&key).map_or(&[], Vec::as_slice)
    }

    /// Whether changes to `parent` can cascade to a table with triggers.
    pub fn reaches_triggers(&self, parent: &TableSchema) -> bool {
        if self.with_triggers.is_empty() {
            return false;
        }
        let mut pending = vec![Self::key(&parent.schema, &parent.name)];
        let mut seen = HashSet::new();
        while let Some(table) = pending.pop() {
            for (_, schema, name) in self.children.get(&table).into_iter().flatten() {
                let child = Self::key(schema, name);
                if self.with_triggers.contains(&child) {
                    return true;
                }
                if seen.insert(child.clone()) {
                    pending.push(child);
                }
            }
        }
        false
    }
}

/// Finds table names by id without decoding the schema of every table.
///
/// Remembers only the catalog key each table was last seen at. The name itself is always read from
/// the given view, and only counts if the schema stored there has the wanted id. So an outdated
/// key costs a scan but never gives a wrong name, and no change to tables or branches has to be
/// tracked here.
#[derive(Debug, Default)]
pub struct TableNameLookup {
    /// Per database prefix, by table id.
    keys: HashMap<Vec<u8>, HashMap<u32, Vec<u8>>>,
}

/// The part of a stored [`TableSchema`] that [`TableNameLookup`] needs.
#[derive(Deserialize)]
struct TableIdent {
    id: u32,
    name: String,
}

impl TableNameLookup {
    /// The names of those tables in `ids` that exist in `view`, in no particular order.
    pub fn names<V: KvView + ?Sized>(
        &mut self,
        view: &V,
        db_prefix: &[u8],
        ids: &HashSet<u32>,
    ) -> SqlResult<Vec<String>> {
        let ident = |bytes: &[u8]| -> SqlResult<TableIdent> {
            serde_json::from_slice(bytes).map_err(|e| SqlError::internal(e.to_string()))
        };
        let view = DbScopedView {
            inner: view,
            prefix: db_prefix,
        };
        let keys = self.keys.entry(db_prefix.to_vec()).or_default();
        let mut names = Vec::with_capacity(ids.len());
        for id in ids {
            let Some(key) = keys.get(id) else { break };
            match view.kv_get(key)?.as_deref().map(ident).transpose()? {
                Some(t) if t.id == *id => names.push(t.name),
                _ => break,
            }
        }
        if names.len() == ids.len() {
            return Ok(names);
        }
        // New, renamed or dropped tables: look at all of them once.
        names.clear();
        keys.clear();
        for (key, bytes) in view.kv_scan_prefix(PREFIX_CAT_TABLE)? {
            let t = ident(&bytes)?;
            if ids.contains(&t.id) {
                names.push(t.name);
            }
            keys.insert(t.id, key);
        }
        Ok(names)
    }
}

pub fn save_table_to_batch(batch: &mut WriteBatch, schema: &TableSchema) -> SqlResult<()> {
    batch.put(schema.catalog_key(), to_json(schema)?);
    Ok(())
}

pub fn encode_u64(v: u64) -> Vec<u8> {
    v.to_le_bytes().to_vec()
}

pub fn decode_u64(b: &[u8]) -> u64 {
    if b.len() >= 8 {
        u64::from_le_bytes(b[0..8].try_into().unwrap())
    } else {
        0
    }
}

/// Format an AST `Expr` back into PostgreSQL SQL syntax (used by `pg_attrdef`, `pg_get_expr`,
/// `pg_get_indexdef`, and `pg_get_constraintdef`).
pub fn format_expr_sql(expr: &Expr) -> String {
    match expr {
        Expr::Literal(v) => match v {
            Value::Null => "NULL".into(),
            Value::Bool(b) => if *b { "true" } else { "false" }.into(),
            Value::Int64(i) => i.to_string(),
            Value::Float64(f) => format!("{f}"),
            Value::Numeric(n) => n.to_pg_text(),
            Value::Text(s) => format!("'{}'", s.replace('\'', "''")),
            Value::Interval(iv) => format!("'{}'::interval", iv.to_pg_text()),
            Value::TsVector(_)
            | Value::TsQuery(_)
            | Value::Spatial(_)
            | Value::Time(_)
            | Value::Timetz(_)
            | Value::Inet(_) => format!(
                "'{}'::{}",
                v.to_pg_text().replace('\'', "''"),
                v.data_type().pg_name()
            ),
            Value::Row(row) if row.row_type().is_record() => {
                let fields = row.values().iter().cloned().map(Expr::Literal);
                let fields: Vec<String> = fields.map(|e| format_expr_sql(&e)).collect();
                format!("ROW({})", fields.join(", "))
            }
            Value::Row(_) => format!(
                "'{}'::{}",
                v.to_pg_text().replace('\'', "''"),
                v.data_type().pg_display_name()
            ),
            other => format!("'{}'", other.to_pg_text().replace('\'', "''")),
        },
        Expr::Param(n) => format!("${n}"),
        Expr::Identifier(id) => pg_quote_ident(id),
        Expr::CompoundIdent(parts) => {
            let quote = |part: &String| match part.as_str() {
                "*" => "*".into(),
                part => pg_quote_ident(part),
            };
            parts.iter().map(quote).collect::<Vec<_>>().join(".")
        }
        Expr::Unary { op, expr } => {
            let s = format_expr_sql(expr);
            match op {
                UnaryOp::Not => format!("(NOT {s})"),
                UnaryOp::Neg => format!("(-{s})"),
                UnaryOp::Plus => s,
            }
        }
        Expr::Binary { left, op, right } => {
            format!(
                "({} {} {})",
                format_expr_sql(left),
                op.symbol(),
                format_expr_sql(right)
            )
        }
        Expr::IsNull { expr, negated } => {
            if *negated {
                format!("({} IS NOT NULL)", format_expr_sql(expr))
            } else {
                format!("({} IS NULL)", format_expr_sql(expr))
            }
        }
        Expr::Between {
            expr,
            low,
            high,
            negated,
        } => {
            let not = if *negated { "NOT " } else { "" };
            format!(
                "({} {}BETWEEN {} AND {})",
                format_expr_sql(expr),
                not,
                format_expr_sql(low),
                format_expr_sql(high)
            )
        }
        Expr::InList {
            expr,
            list,
            negated,
        } => {
            let not = if *negated { "NOT " } else { "" };
            let items: Vec<String> = list.iter().map(format_expr_sql).collect();
            format!(
                "({} {}IN ({}))",
                format_expr_sql(expr),
                not,
                items.join(", ")
            )
        }
        Expr::Cast {
            expr,
            data_type,
            numeric_precision,
            numeric_scale,
            type_name,
            ..
        } => {
            let precision = numeric_precision.map(u32::from);
            let dt = format_type_sql(data_type, precision, *numeric_scale, type_name.as_deref());
            match &**expr {
                Expr::Literal(Value::Text(_) | Value::Null) => {
                    format!("{}::{dt}", format_expr_sql(expr))
                }
                Expr::ArrayLiteral(items) if items.is_empty() => format!("ARRAY[]::{dt}"),
                expr => format!("({})::{dt}", format_expr_sql(expr)),
            }
        }
        e if let Some(value) = enum_call_argument(e) => format_expr_sql(value),
        Expr::Function {
            name,
            args,
            distinct,
            over,
            filter,
            order_by,
            ..
        } => {
            // These are not functions to PostgreSQL.
            let is_keyword = ["coalesce", "greatest", "least", "nullif"]
                .iter()
                .any(|k| name.eq_ignore_ascii_case(k));
            let name = match is_keyword {
                true => name.to_ascii_uppercase(),
                false => name.clone(),
            };
            let filter = filter.as_deref();
            format_call(&name, args, *distinct, order_by, filter, over.as_ref())
        }
        Expr::ArrayLiteral(items) => {
            let a: Vec<String> = items.iter().map(format_expr_sql).collect();
            format!("ARRAY[{}]", a.join(", "))
        }
        Expr::Subscript { expr, index } => {
            let is_simple = matches!(
                **expr,
                Expr::Identifier(_)
                    | Expr::CompoundIdent(_)
                    | Expr::Param(_)
                    | Expr::Subscript { .. }
            );
            let (array, index) = (format_expr_sql(expr), format_expr_sql(index));
            match is_simple {
                true => format!("{array}[{index}]"),
                false => format!("({array})[{index}]"),
            }
        }
        Expr::Field { expr, name } => {
            format!("({}).{}", format_expr_sql(expr), pg_quote_ident(name))
        }
        Expr::Case {
            else_expr: Some(row),
            ..
        } if marked(expr).is_some() => format_expr_sql(row),
        Expr::Case {
            operand,
            when_then,
            else_expr,
        } => {
            let mut s = String::from("CASE");
            if let Some(op) = operand {
                s.push(' ');
                s.push_str(&format_expr_sql(op));
            }
            for (w, t) in when_then {
                s.push_str(&format!(
                    " WHEN {} THEN {}",
                    format_expr_sql(w),
                    format_expr_sql(t)
                ));
            }
            if let Some(e) = else_expr {
                s.push_str(&format!(" ELSE {}", format_expr_sql(e)));
            }
            s.push_str(" END");
            s
        }
        Expr::Wildcard => "*".into(),
        // `DEFAULT` is only for `INSERT`.
        e => format_query_expr(e).unwrap_or_else(|| "...".into()),
    }
}

/// A type with its modifiers. `precision` is also the length of `varchar(n)`, and `name` that of a type
/// that is not built in.
pub(crate) fn format_type_sql(
    data_type: &DataType,
    precision: Option<u32>,
    scale: Option<u16>,
    name: Option<&str>,
) -> String {
    match (data_type, precision, scale) {
        (DataType::Array(item), ..) => {
            format!("{}[]", format_type_sql(item, precision, scale, name))
        }
        _ if let Some(name) = name => match name.split_once('.') {
            Some((schema, name)) => relation_name(Some(schema), name),
            None => relation_name(None, name),
        },
        (DataType::Numeric, Some(p), Some(s)) => format!("numeric({p},{s})"),
        (DataType::Numeric, Some(p), None) => format!("numeric({p})"),
        (DataType::Text, Some(n), _) => format!("character varying({n})"),
        (DataType::Spatial(t), ..) => t.to_string(),
        _ => data_type.pg_display_name(),
    }
}

/// Format a PostgreSQL `typmod` for `NUMERIC(p, s)` matching Postgres's `((p << 16) | s) + 4`.
pub fn encode_numeric_typmod(precision: Option<u16>, scale: Option<u16>) -> i32 {
    match precision {
        Some(p) => {
            let s = scale.unwrap_or(0) as i32;
            (((p as i32) << 16) | (s & 0xFFFF)) + 4
        }
        None => -1,
    }
}

/// Decode PostgreSQL `format_type(type_oid, typmod)` string.
pub fn format_pg_type(type_oid: i32, typmod: i32, enums: &[EnumSchema]) -> String {
    let enum_at = |first: i64| {
        let e = enums.get(usize::try_from(i64::from(type_oid) - first).ok()?)?;
        Some(relation_name(Some(&e.schema), &e.name))
    };
    if let Some(name) = enum_at(enum_type_oid(0)) {
        return name;
    }
    if let Some(name) = enum_at(enum_array_type_oid(0)) {
        return format!("{name}[]");
    }
    let vector = match typmod {
        1.. => format!("vector({typmod})"),
        _ => "vector".into(),
    };
    match i64::from(type_oid) {
        VECTOR_OID => return vector,
        VECTOR_ARRAY_OID => return format!("{vector}[]"),
        _ => {}
    }
    match type_oid {
        16 => "boolean".into(),
        17 => "bytea".into(),
        18 => "\"char\"".into(),
        19 => "name".into(),
        20 => "bigint".into(),
        21 => "smallint".into(),
        22 => "int2vector".into(),
        23 => "integer".into(),
        25 => "text".into(),
        26 => "oid".into(),
        28 => "xid".into(),
        30 => "oidvector".into(),
        114 => "json".into(),
        650 => "cidr".into(),
        651 => "cidr[]".into(),
        700 => "real".into(),
        701 => "double precision".into(),
        869 => "inet".into(),
        1041 => "inet[]".into(),
        2249 => "record".into(),
        2276 => "\"any\"".into(),
        2277 => "anyarray".into(),
        2278 => "void".into(),
        2279 => "trigger".into(),
        2283 => "anyelement".into(),
        2776 => "anynonarray".into(),
        3500 => "anyenum".into(),
        1000 => "boolean[]".into(),
        1001 => "bytea[]".into(),
        1005 => "smallint[]".into(),
        1007 => "integer[]".into(),
        1009 => "text[]".into(),
        199 => "json[]".into(),
        1002 => "\"char\"[]".into(),
        1003 => "name[]".into(),
        1014 => format!("{}[]", format_pg_type(1042, typmod, enums)),
        1015 => format!("{}[]", format_pg_type(1043, typmod, enums)),
        1028 => "oid[]".into(),
        1011 => "xid[]".into(),
        1183 => "time without time zone[]".into(),
        1270 => "time with time zone[]".into(),
        1016 => "bigint[]".into(),
        1021 => "real[]".into(),
        1022 => "double precision[]".into(),
        1042 => {
            if typmod > 4 {
                format!("character({})", typmod - 4)
            } else {
                "character".into()
            }
        }
        1043 => {
            if typmod > 4 {
                format!("character varying({})", typmod - 4)
            } else {
                "character varying".into()
            }
        }
        1082 => "date".into(),
        1083 => "time without time zone".into(),
        1114 => "timestamp without time zone".into(),
        1115 => "timestamp without time zone[]".into(),
        1182 => "date[]".into(),
        1184 => "timestamp with time zone".into(),
        1185 => "timestamp with time zone[]".into(),
        1186 => "interval".into(),
        1187 => "interval[]".into(),
        1231 => format!("{}[]", format_pg_type(1700, typmod, enums)),
        1266 => "time with time zone".into(),
        1700 => {
            if typmod > 4 {
                let raw = typmod - 4;
                let p = (raw >> 16) & 0xFFFF;
                let s = (raw & 0xFFFF) as i16;
                if s != 0 {
                    format!("numeric({p},{s})")
                } else {
                    format!("numeric({p})")
                }
            } else {
                "numeric".into()
            }
        }
        24 => "regproc".into(),
        1008 => "regproc[]".into(),
        2202 => "regprocedure".into(),
        2203 => "regoper".into(),
        2204 => "regoperator".into(),
        2205 => "regclass".into(),
        2206 => "regtype".into(),
        2207 => "regprocedure[]".into(),
        2208 => "regoper[]".into(),
        2209 => "regoperator[]".into(),
        2210 => "regclass[]".into(),
        2211 => "regtype[]".into(),
        3734 => "regconfig".into(),
        3735 => "regconfig[]".into(),
        3769 => "regdictionary".into(),
        3770 => "regdictionary[]".into(),
        4089 => "regnamespace".into(),
        4090 => "regnamespace[]".into(),
        4096 => "regrole".into(),
        4097 => "regrole[]".into(),
        4191 => "regcollation".into(),
        4192 => "regcollation[]".into(),
        2950 => "uuid".into(),
        2951 => "uuid[]".into(),
        3802 => "jsonb".into(),
        3807 => "jsonb[]".into(),
        4072 => "jsonpath".into(),
        4073 => "jsonpath[]".into(),
        _ => match DataType::from_pg_oid(type_oid) {
            DataType::Spatial(t) => GeometryTypeConstraint::from_typmod(t.kind, typmod).to_string(),
            DataType::Array(item) if let DataType::Spatial(t) = *item => {
                format!("{}[]", GeometryTypeConstraint::from_typmod(t.kind, typmod))
            }
            t => t.pg_display_name(),
        },
    }
}

/// Column metadata returned in query results & PG RowDescription.
#[derive(Debug, Clone, PartialEq)]
pub struct ColumnInfo {
    pub name: String,
    pub data_type: DataType,
    /// The OID of an enum or `varchar`, whose values are the same as those of `data_type`. Only in
    /// what [`crate::Session::describe`] returns.
    pub own_oid: Option<i32>,
}

/// The name of a type as columns and functions have it: without `public`.
pub(crate) fn type_name_in(schema: &str, name: &str) -> String {
    match schema.eq_ignore_ascii_case("public") {
        true => name.to_string(),
        false => format!("{schema}.{name}"),
    }
}

#[cfg(test)]
mod tests {
    use std::cell::RefCell;
    use std::collections::BTreeMap;

    use super::*;
    use crate::ast::Statement;
    use crate::eval::{RowEnv, eval_expr};
    use crate::parser::parse_sql;

    /// Counts lookups and scans.
    #[derive(Default)]
    struct Counting {
        data: BTreeMap<Vec<u8>, Vec<u8>>,
        calls: RefCell<(usize, usize)>,
    }

    impl KvView for Counting {
        fn kv_get(&self, key: &[u8]) -> SqlResult<Option<Vec<u8>>> {
            self.calls.borrow_mut().0 += 1;
            Ok(self.data.get(key).cloned())
        }

        fn kv_scan_prefix(&self, prefix: &[u8]) -> SqlResult<Vec<(Vec<u8>, Vec<u8>)>> {
            self.calls.borrow_mut().1 += 1;
            let all = self.data.iter().filter(|(k, _)| k.starts_with(prefix));
            Ok(all.map(|(k, v)| (k.clone(), v.clone())).collect())
        }

        fn kv_range(
            &self,
            _: Option<&[u8]>,
            _: Option<&[u8]>,
        ) -> SqlResult<Vec<(Vec<u8>, Vec<u8>)>> {
            unreachable!()
        }

        fn kv_rough_size(&self, _: Option<&[u8]>, _: Option<&[u8]>) -> SqlResult<u64> {
            unreachable!()
        }
    }

    impl Counting {
        fn put(&mut self, db_prefix: &[u8], id: u32, name: &str) {
            let schema = TableSchema::from_create(id, name.to_string(), Vec::new(), Vec::new());
            let schema = schema.unwrap();
            let key = [db_prefix, &schema.catalog_key()].concat();
            self.data.insert(key, serde_json::to_vec(&schema).unwrap());
        }

        /// The names, and how many lookups and scans finding them took.
        fn names(
            &self,
            lookup: &mut TableNameLookup,
            db_prefix: &[u8],
            ids: &[u32],
        ) -> (Vec<String>, (usize, usize)) {
            let ids = ids.iter().copied().collect();
            let mut names = lookup.names(self, db_prefix, &ids).unwrap();
            names.sort();
            (names, self.calls.take())
        }
    }

    #[test]
    fn table_names_are_found_without_reading_the_whole_catalog() {
        let mut view = Counting::default();
        for id in 1..=1000 {
            view.put(b"", id, &format!("t{id}"));
        }
        let mut lookup = TableNameLookup::default();
        let mut names = |view: &Counting, ids: &[u32]| view.names(&mut lookup, b"", ids);
        assert_eq!(names(&view, &[7]), (vec!["t7".into()], (0, 1)));
        assert_eq!(names(&view, &[7]), (vec!["t7".into()], (1, 0)));
        let two = vec!["t1000".into(), "t8".into()];
        assert_eq!(names(&view, &[8, 1000]), (two, (2, 0)));
    }

    #[test]
    fn table_names_are_never_outdated() {
        let shop = db_namespace_prefix("shop");
        let mut old = Counting::default();
        old.put(b"", 1, "a");
        old.put(b"", 2, "b");
        old.put(&shop, 1, "shop_a");
        // The names are swapped, and `c` replaced a table of the same name.
        old.put(b"", 3, "c");
        let mut new = Counting::default();
        new.put(b"", 2, "a");
        new.put(b"", 1, "b");
        new.put(b"", 4, "c");

        let mut lookup = TableNameLookup::default();
        // Any order of views is fine, like when branches are reset or deleted.
        for _ in 0..3 {
            let names = |view: &Counting, lookup: &mut _, ids: &[u32]| view.names(lookup, b"", ids);
            assert_eq!(names(&old, &mut lookup, &[1]).0, ["a"]);
            assert_eq!(old.names(&mut lookup, &shop, &[1]).0, ["shop_a"]);
            assert_eq!(names(&old, &mut lookup, &[1, 3]).0, ["a", "c"]);
            assert_eq!(names(&new, &mut lookup, &[1]).0, ["b"]);
            assert_eq!(names(&new, &mut lookup, &[3]).0, [""; 0]);
            assert_eq!(names(&new, &mut lookup, &[1, 2, 3, 4]).0, ["a", "b", "c"]);
            assert_eq!(new.names(&mut lookup, &shop, &[1]).0, [""; 0]);
        }
    }

    /// `expr` with itself in place of its `42`, as deep as an entry may be, or `more` than that.
    fn nested(expr: &str, more: usize) -> Vec<u8> {
        let query = parse_sql(&format!("SELECT {expr}")).unwrap().remove(0);
        let Statement::Query(query) = query else {
            panic!("{expr}")
        };
        let json = serde_json::to_string(&query).unwrap();
        // The projection holds the expression, and that holds the innermost literal.
        let start = json.find("\"expr\":").unwrap() + "\"expr\":".len();
        let end = json.rfind(",\"alias\"").unwrap();
        let hole = r#"{"Literal":{"Int64":42}}"#;
        let (before, after) = json[start..end].split_once(hole).unwrap();
        let (objects, arrays) = json_depth(before.as_bytes());
        let by_arrays = (MAX_JSON_ARRAYS - 5).checked_div(arrays);
        let times = ((MAX_JSON_OBJECTS - 5) / objects).min(by_arrays.unwrap_or(usize::MAX)) + more;
        [&before.repeat(times), hole, &after.repeat(times)]
            .concat()
            .into_bytes()
    }

    #[test]
    fn columns_of_a_unique_constraint_are_found_by_its_name() {
        let sql = "CREATE TABLE t (a INT, a_b INT, b INT, b_c INT)";
        let Statement::CreateTable(create) = parse_sql(sql).unwrap().remove(0) else {
            panic!()
        };
        let find = |name: &str, key: &[usize]| columns_of_key(&create.columns, name, key);
        assert_eq!(find("b", &[9]), Some(vec![2]));
        assert_eq!(find("a_b", &[9]), Some(vec![1]));
        assert_eq!(find("b_a", &[3, 9]), Some(vec![2, 0]));
        assert_eq!(find("b_c_a", &[9, 1]), Some(vec![3, 0]));
        // More than one key has this name. It is the one that it was, if that is possible.
        assert_eq!(find("a_b_c", &[0, 3]), Some(vec![0, 3]));
        assert_eq!(find("d", &[9]), None);
        assert_eq!(find("a_d", &[0, 9]), None);
        assert_eq!(find("", &[]), Some(vec![]));
    }

    #[test]
    fn the_deepest_entries_can_be_read() {
        for expr in [
            "42 + 1",
            "42 = 1 OR true",
            "42::text::int",
            "42 IS NULL",
            "abs(42)",
            "CASE WHEN true THEN 42 ELSE 0 END",
            "(SELECT 42)",
            "1 IN (SELECT 1 FROM (SELECT 42 AS x) t)",
            "(WITH a AS (SELECT 42) SELECT 1)",
            "ARRAY[42]",
        ] {
            let raw = nested(expr, 0);
            // Other threads have to evaluate it. Only release builds need this little stack.
            let stack = if cfg!(debug_assertions) { 128 } else { 2 } << 20;
            let res = with_stack(stack, || {
                let read = from_json::<Expr>(&raw)?;
                let _ = eval_expr(&read, &RowEnv::empty(&[], ""));
                assert_eq!(to_json(&read)?, raw);
                Ok::<_, SqlError>(())
            });
            assert!(matches!(res, Ok(Ok(()))), "{expr}: {res:?}");

            let raw = nested(expr, 10);
            assert!(from_json::<Expr>(&raw).is_err(), "{expr}");
            let saved = with_stack(JSON_STACK, || {
                let mut json = serde_json::Deserializer::from_slice(&raw);
                json.disable_recursion_limit();
                to_json(&Expr::deserialize(&mut json).unwrap()).map(drop)
            });
            let refused = SqlError::too_complex().to_string();
            assert_eq!(saved.unwrap().unwrap_err().to_string(), refused, "{expr}");
        }
    }

    #[test]
    fn stored_columns_barrier_and_min_version_checks() {
        let Statement::CreateTable(create) =
            parse_sql("CREATE TABLE items (id INT PRIMARY KEY, active BOOL)")
                .unwrap()
                .remove(0)
        else {
            panic!()
        };
        let mut table =
            TableSchema::from_create(1, "items".into(), create.columns, create.table_constraints)
                .unwrap();

        // Normal tables serialize `"columns"` and omit `"stored_columns"` / `"min_version"`.
        let plain = String::from_utf8(to_json(&table).unwrap()).unwrap();
        assert!(plain.contains("\"columns\":"));
        assert!(!plain.contains("\"stored_columns\":"));
        assert!(!plain.contains("\"min_version\":"));

        // Tables with a `missing` value serialize `"stored_columns"` (omitting `"columns"`)
        // and `"min_version":2` so versions before PR A reject them cleanly.
        table.columns[1].set_missing(Value::Bool(true));
        let with_missing = to_json(&table).unwrap();
        let text = String::from_utf8(with_missing.clone()).unwrap();
        assert!(text.contains("\"stored_columns\":"));
        assert!(!text.contains("\"columns\":"));
        assert!(text.contains("\"min_version\":2"));

        // Both `read_table` and `TableHead::read` accept `"stored_columns"` and pre-decode `missing`.
        let loaded = read_table(&with_missing).unwrap();
        assert_eq!(loaded.columns[1].missing_value, Some(Value::Bool(true)));
        let head = TableHead::read(&with_missing).unwrap();
        assert_eq!(head.columns.len(), 2);

        // Clearing missing defaults restores `"columns"` and omits `"min_version"`.
        table.clear_missing_defaults();
        let cleared = String::from_utf8(to_json(&table).unwrap()).unwrap();
        assert!(cleared.contains("\"columns\":"));
        assert!(!cleared.contains("\"stored_columns\":"));
        assert!(!cleared.contains("\"min_version\":"));

        // Future `min_version` fails with a clear error in both `read_table` and `TableHead::read`.
        table.min_version = Some(MAX_TABLE_FORMAT_VERSION + 1);
        let future = to_json(&table).unwrap();
        let err = read_table(&future).unwrap_err();
        assert_eq!(err.sqlstate(), "0A000");
        assert!(
            err.to_string()
                .contains("requires a newer version of Kvist"),
            "unexpected error: {err}"
        );
        let head_err = TableHead::read(&future).unwrap_err();
        assert_eq!(head_err.sqlstate(), "0A000");
        assert!(
            head_err
                .to_string()
                .contains("requires a newer version of Kvist"),
            "unexpected head error: {head_err}"
        );
    }

    #[test]
    fn rls_downgrade_fail_closed_barrier() {
        /// Mirrors Kvist v0.3.2's `TableSchema`: requires `"columns"` and ignores unknown fields.
        #[derive(Debug, Deserialize)]
        #[allow(dead_code)]
        struct LegacyV032TableSchema {
            id: u32,
            name: String,
            columns: Vec<ColumnDef>,
        }

        let Statement::CreateTable(create) =
            parse_sql("CREATE TABLE secrets (id INT PRIMARY KEY, body TEXT)")
                .unwrap()
                .remove(0)
        else {
            panic!()
        };
        let mut table = TableSchema::from_create(
            1,
            "secrets".into(),
            create.columns,
            create.table_constraints,
        )
        .unwrap();

        // 1. Non-RLS table stays v1 (`"columns"`, no `"stored_columns"`, no `"min_version"`).
        let plain = to_json(&table).unwrap();
        let plain_val: serde_json::Value = serde_json::from_slice(&plain).unwrap();
        assert!(plain_val.get("columns").is_some());
        assert!(plain_val.get("stored_columns").is_none());
        assert!(plain_val.get("min_version").is_none());
        serde_json::from_slice::<LegacyV032TableSchema>(&plain)
            .expect("v0.3.2 should read non-RLS table");

        // 2. ENABLE ROW LEVEL SECURITY emits `"stored_columns"` + `"min_version": 2` and omits
        //    `"columns"`, so v0.3.2 fails closed instead of silently bypassing RLS.
        table.row_security_enabled = true;
        let enabled = to_json(&table).unwrap();
        let enabled_val: serde_json::Value = serde_json::from_slice(&enabled).unwrap();
        assert!(enabled_val.get("columns").is_none());
        assert!(enabled_val.get("stored_columns").is_some());
        assert_eq!(enabled_val.get("min_version"), Some(&serde_json::json!(2)));
        assert!(
            serde_json::from_slice::<LegacyV032TableSchema>(&enabled).is_err(),
            "v0.3.2 must fail closed on RLS-enabled table"
        );
        let mut loaded = read_table(&enabled).unwrap();
        assert!(loaded.row_security_enabled);
        assert_eq!(loaded.min_version, Some(2));
        let head = TableHead::read(&enabled).unwrap();
        assert!(head.row_security_enabled);
        assert_eq!(head.columns.len(), 2);

        // 3. FORCE ROW LEVEL SECURITY alone also requires v2 fail-closed format.
        loaded.row_security_enabled = false;
        loaded.row_security_forced = true;
        let forced = to_json(&loaded).unwrap();
        let forced_val: serde_json::Value = serde_json::from_slice(&forced).unwrap();
        assert!(forced_val.get("columns").is_none());
        assert!(forced_val.get("stored_columns").is_some());
        assert_eq!(forced_val.get("min_version"), Some(&serde_json::json!(2)));
        assert!(
            serde_json::from_slice::<LegacyV032TableSchema>(&forced).is_err(),
            "v0.3.2 must fail closed on FORCE RLS table"
        );
        let mut reloaded_forced = read_table(&forced).unwrap();
        assert!(!reloaded_forced.row_security_enabled);
        assert!(reloaded_forced.row_security_forced);
        assert_eq!(reloaded_forced.min_version, Some(2));

        // 4. Disabling both RLS flags clears the v2 `min_version` and restores v1 `"columns"`.
        reloaded_forced.row_security_forced = false;
        let disabled = to_json(&reloaded_forced).unwrap();
        let disabled_val: serde_json::Value = serde_json::from_slice(&disabled).unwrap();
        assert!(disabled_val.get("columns").is_some());
        assert!(disabled_val.get("stored_columns").is_none());
        assert!(disabled_val.get("min_version").is_none());
        serde_json::from_slice::<LegacyV032TableSchema>(&disabled)
            .expect("v0.3.2 should read table once RLS is disabled");
        let reloaded_plain = read_table(&disabled).unwrap();
        assert_eq!(reloaded_plain.min_version, None);

        // 5. Overlap with missing defaults: clearing missing defaults while RLS is enabled keeps
        //    v2, and disabling RLS while missing defaults remain also keeps v2 until cleared.
        let mut both = reloaded_plain;
        both.columns[1].set_missing(Value::Text("x".into()));
        both.row_security_enabled = true;
        let mut both = read_table(&to_json(&both).unwrap()).unwrap();
        both.row_security_enabled = false;
        let still_missing =
            serde_json::from_slice::<serde_json::Value>(&to_json(&both).unwrap()).unwrap();
        assert!(still_missing.get("columns").is_none());
        assert!(still_missing.get("stored_columns").is_some());
        assert_eq!(
            still_missing.get("min_version"),
            Some(&serde_json::json!(2))
        );

        both.row_security_enabled = true;
        both.clear_missing_defaults();
        assert_eq!(both.min_version, Some(2));
        let still_rls =
            serde_json::from_slice::<serde_json::Value>(&to_json(&both).unwrap()).unwrap();
        assert!(still_rls.get("columns").is_none());
        assert!(still_rls.get("stored_columns").is_some());
        assert_eq!(still_rls.get("min_version"), Some(&serde_json::json!(2)));

        // 6. Disabling RLS or clearing missing defaults must NOT clear a future
        //    `min_version > MAX_TABLE_FORMAT_VERSION`, and serialization must still omit
        //    `"columns"` so v0.3.2 fails closed on future versions.
        both.row_security_enabled = false;
        both.min_version = Some(MAX_TABLE_FORMAT_VERSION + 1);
        both.clear_missing_defaults();
        assert_eq!(both.min_version, Some(MAX_TABLE_FORMAT_VERSION + 1));
        let future = to_json(&both).unwrap();
        let future_val: serde_json::Value = serde_json::from_slice(&future).unwrap();
        assert!(future_val.get("columns").is_none());
        assert!(future_val.get("stored_columns").is_some());
        assert_eq!(
            future_val.get("min_version"),
            Some(&serde_json::json!(MAX_TABLE_FORMAT_VERSION + 1))
        );
        assert!(
            serde_json::from_slice::<LegacyV032TableSchema>(&future).is_err(),
            "v0.3.2 must fail closed on future min_version tables"
        );
        assert_eq!(read_table(&future).unwrap_err().sqlstate(), "0A000");

        // 7. Materialized views (both unpopulated and populated) also emit `"stored_columns"` +
        //    `"min_version": 2` so v0.3.2 fails closed instead of opening them as writable tables.
        let mut mv = both;
        mv.min_version = None;
        mv.matview_query = Some("SELECT 1 AS id, 'a'::text AS body".into());
        for populated in [false, true] {
            mv.matview_populated = populated;
            let raw = to_json(&mv).unwrap();
            let val: serde_json::Value = serde_json::from_slice(&raw).unwrap();
            assert!(val.get("columns").is_none());
            assert!(val.get("stored_columns").is_some());
            assert_eq!(val.get("min_version"), Some(&serde_json::json!(2)));
            assert!(
                serde_json::from_slice::<LegacyV032TableSchema>(&raw).is_err(),
                "v0.3.2 must fail closed on materialized views (populated={populated})"
            );
            let loaded_mv = read_table(&raw).unwrap();
            assert!(loaded_mv.is_matview());
            assert_eq!(loaded_mv.matview_populated, populated);
            assert_eq!(loaded_mv.min_version, Some(2));
            let head_mv = TableHead::read(&raw).unwrap();
            assert!(head_mv.is_matview());
            assert_eq!(head_mv.matview_populated, populated);
            assert_eq!(head_mv.columns.len(), 2);
        }
    }

    #[test]
    fn domain_v3_downgrade_fail_closed_barrier() {
        /// Mirrors Kvist v0.3.2's `TableSchema`: requires `"columns"` and ignores unknown fields.
        #[derive(Debug, Deserialize)]
        #[allow(dead_code)]
        struct LegacyV032TableSchema {
            id: u32,
            name: String,
            columns: Vec<serde_json::Value>,
        }

        /// Mirrors Kvist v0.3.3's `TableSchema`: accepts `"stored_columns"` and `min_version <= 2`,
        /// ignores unknown column fields (such as `is_domain`), and rejects `min_version > 2` with
        /// SQLSTATE `0A000`.
        #[derive(Debug, Deserialize)]
        #[allow(dead_code)]
        struct LegacyV033TableSchema {
            id: u32,
            name: String,
            #[serde(alias = "stored_columns")]
            columns: Vec<serde_json::Value>,
            #[serde(default)]
            min_version: Option<u32>,
        }

        impl LegacyV033TableSchema {
            fn read(raw: &[u8]) -> SqlResult<Self> {
                let t: Self = from_json(raw)?;
                check_min_version_against(&t.name, t.min_version, TABLE_FORMAT_VERSION_V2)?;
                Ok(t)
            }
        }

        assert_eq!(MAX_TABLE_FORMAT_VERSION, 3);

        let Statement::CreateTable(create) =
            parse_sql("CREATE TABLE orders (id INT PRIMARY KEY, amount INT, note TEXT)")
                .unwrap()
                .remove(0)
        else {
            panic!()
        };
        let mut table =
            TableSchema::from_create(1, "orders".into(), create.columns, create.table_constraints)
                .unwrap();

        // 1. Plain v1 table has no `min_version`; both v0.3.2 and v0.3.3 accept it.
        assert_eq!(table.required_format_version(), None);
        let plain = to_json(&table).unwrap();
        LegacyV033TableSchema::read(&plain).expect("v0.3.3 should read v1 table");
        serde_json::from_slice::<LegacyV032TableSchema>(&plain)
            .expect("v0.3.2 should read v1 table");

        // 2. v2-only features (missing defaults, RLS, matview) stay at `min_version: 2`, so
        //    v0.3.3 accepts them while v0.3.2 fails closed.
        let mut v2_missing = table.clone();
        v2_missing.columns[2].set_missing(Value::Text("ok".into()));
        assert_eq!(v2_missing.required_format_version(), Some(2));
        let raw_missing = to_json(&v2_missing).unwrap();
        assert_eq!(
            serde_json::from_slice::<serde_json::Value>(&raw_missing)
                .unwrap()
                .get("min_version"),
            Some(&serde_json::json!(2))
        );
        LegacyV033TableSchema::read(&raw_missing).expect("v0.3.3 should read missing-default v2");
        assert!(serde_json::from_slice::<LegacyV032TableSchema>(&raw_missing).is_err());

        let mut v2_rls = table.clone();
        v2_rls.row_security_enabled = true;
        assert_eq!(v2_rls.required_format_version(), Some(2));
        let raw_rls = to_json(&v2_rls).unwrap();
        LegacyV033TableSchema::read(&raw_rls).expect("v0.3.3 should read RLS v2");
        assert!(serde_json::from_slice::<LegacyV032TableSchema>(&raw_rls).is_err());

        let mut v2_mv = table.clone();
        v2_mv.matview_query = Some("SELECT 1 AS id, 2 AS amount, 'a'::text AS note".into());
        assert_eq!(v2_mv.required_format_version(), Some(2));
        let raw_mv = to_json(&v2_mv).unwrap();
        LegacyV033TableSchema::read(&raw_mv).expect("v0.3.3 should read matview v2");
        assert!(serde_json::from_slice::<LegacyV032TableSchema>(&raw_mv).is_err());

        // 3. Domain-typed column requires v3: emits `"stored_columns"` (no `"columns"`) and
        //    `"min_version": 3`. Current build reads it; both v0.3.3 (0A000) and v0.3.2 fail closed.
        table.columns[1].type_display = Some("pos_int".into());
        table.columns[1].is_domain = true;
        assert_eq!(table.required_format_version(), Some(3));
        let raw_dom = to_json(&table).unwrap();
        let dom_val: serde_json::Value = serde_json::from_slice(&raw_dom).unwrap();
        assert!(dom_val.get("columns").is_none());
        assert!(dom_val.get("stored_columns").is_some());
        assert_eq!(dom_val.get("min_version"), Some(&serde_json::json!(3)));

        let err_v033 = LegacyV033TableSchema::read(&raw_dom).unwrap_err();
        assert_eq!(err_v033.sqlstate(), "0A000");
        assert!(
            err_v033
                .to_string()
                .contains("requires a newer version of Kvist"),
            "unexpected v0.3.3 error: {err_v033}"
        );
        assert!(
            serde_json::from_slice::<LegacyV032TableSchema>(&raw_dom).is_err(),
            "v0.3.2 must fail closed on v3 domain table"
        );

        let mut loaded = read_table(&raw_dom).unwrap();
        assert_eq!(loaded.min_version, Some(3));
        assert!(loaded.has_domain_columns());
        let head = TableHead::read(&raw_dom).unwrap();
        assert_eq!(head.min_version, Some(3));
        assert_eq!(head.columns.len(), 3);

        // 4. Overlap: clearing missing defaults or toggling RLS on a domain table preserves
        //    `min_version = Some(3)` and `"stored_columns"`.
        loaded.columns[2].set_missing(Value::Text("default".into()));
        loaded.row_security_enabled = true;
        let raw_overlap = to_json(&loaded).unwrap();
        let mut overlap = read_table(&raw_overlap).unwrap();
        assert_eq!(overlap.min_version, Some(3));

        overlap.clear_missing_defaults();
        assert_eq!(overlap.min_version, Some(3));
        let raw_after_clear = to_json(&overlap).unwrap();
        let val_after_clear: serde_json::Value = serde_json::from_slice(&raw_after_clear).unwrap();
        assert!(val_after_clear.get("columns").is_none());
        assert!(val_after_clear.get("stored_columns").is_some());
        assert_eq!(
            val_after_clear.get("min_version"),
            Some(&serde_json::json!(3))
        );

        overlap.row_security_enabled = false;
        let raw_no_rls = to_json(&overlap).unwrap();
        assert_eq!(
            serde_json::from_slice::<serde_json::Value>(&raw_no_rls)
                .unwrap()
                .get("min_version"),
            Some(&serde_json::json!(3))
        );

        // 5. Removing the domain column downgrades `min_version` from 3 -> 2 when RLS or missing
        //    defaults remain, and 3 -> None (v1 `"columns"`) when plain.
        let mut with_rls = read_table(&raw_overlap).unwrap();
        with_rls.columns[1].is_domain = false;
        with_rls.columns[1].type_display = None;
        with_rls.clear_missing_defaults();
        assert_eq!(with_rls.min_version, Some(2));
        let raw_rls_only = to_json(&with_rls).unwrap();
        let val_rls_only: serde_json::Value = serde_json::from_slice(&raw_rls_only).unwrap();
        assert!(val_rls_only.get("columns").is_none());
        assert!(val_rls_only.get("stored_columns").is_some());
        assert_eq!(val_rls_only.get("min_version"), Some(&serde_json::json!(2)));
        LegacyV033TableSchema::read(&raw_rls_only)
            .expect("v0.3.3 should read table once domain column is removed and only RLS remains");
        assert!(serde_json::from_slice::<LegacyV032TableSchema>(&raw_rls_only).is_err());

        let mut with_missing = read_table(&raw_overlap).unwrap();
        with_missing.row_security_enabled = false;
        with_missing.columns[1].is_domain = false;
        with_missing.columns[1].type_display = None;
        let raw_missing_only = to_json(&with_missing).unwrap();
        let val_missing_only: serde_json::Value =
            serde_json::from_slice(&raw_missing_only).unwrap();
        assert!(val_missing_only.get("columns").is_none());
        assert!(val_missing_only.get("stored_columns").is_some());
        assert_eq!(
            val_missing_only.get("min_version"),
            Some(&serde_json::json!(2))
        );
        LegacyV033TableSchema::read(&raw_missing_only).expect(
            "v0.3.3 should read table once domain column is removed and only missing defaults remain",
        );

        with_rls.row_security_enabled = false;
        let raw_plain = to_json(&with_rls).unwrap();
        let val_plain: serde_json::Value = serde_json::from_slice(&raw_plain).unwrap();
        assert!(val_plain.get("columns").is_some());
        assert!(val_plain.get("stored_columns").is_none());
        assert!(val_plain.get("min_version").is_none());
        LegacyV033TableSchema::read(&raw_plain).expect("v0.3.3 should read restored v1 table");
        serde_json::from_slice::<LegacyV032TableSchema>(&raw_plain)
            .expect("v0.3.2 should read restored v1 table");

        // 6. Future `min_version = MAX_TABLE_FORMAT_VERSION + 1` (4) is refused with `0A000` by
        //    both `read_table` and `TableHead::read`, fails closed on v0.3.2 / v0.3.3, and is
        //    never clobbered by `clear_missing_defaults()`, RLS toggles, or removing domain cols.
        let mut future = read_table(&raw_overlap).unwrap();
        future.min_version = Some(MAX_TABLE_FORMAT_VERSION + 1);
        future.clear_missing_defaults();
        assert_eq!(future.min_version, Some(MAX_TABLE_FORMAT_VERSION + 1));
        future.row_security_enabled = false;
        future.columns[1].is_domain = false;
        future.columns[1].type_display = None;
        let raw_future = to_json(&future).unwrap();
        let val_future: serde_json::Value = serde_json::from_slice(&raw_future).unwrap();
        assert!(val_future.get("columns").is_none());
        assert!(val_future.get("stored_columns").is_some());
        assert_eq!(
            val_future.get("min_version"),
            Some(&serde_json::json!(MAX_TABLE_FORMAT_VERSION + 1))
        );
        assert_eq!(read_table(&raw_future).unwrap_err().sqlstate(), "0A000");
        assert_eq!(
            TableHead::read(&raw_future).unwrap_err().sqlstate(),
            "0A000"
        );
        assert_eq!(
            LegacyV033TableSchema::read(&raw_future)
                .unwrap_err()
                .sqlstate(),
            "0A000"
        );
        assert!(serde_json::from_slice::<LegacyV032TableSchema>(&raw_future).is_err());
    }

    /// Every schema-aware row reader in `kvist-sql`, `kvist-wire`, and `kvist-db` must go through
    /// `RowDecoder`, never calling raw `decode_row*` directly.
    #[test]
    fn every_row_reader_uses_row_decoder() {
        use std::path::Path;

        fn check_dir(root: &Path, dir: &Path, violations: &mut Vec<String>) {
            let Ok(entries) = std::fs::read_dir(dir) else {
                return;
            };
            for entry in entries.flatten() {
                let path = entry.path();
                if path.is_dir() {
                    check_dir(root, &path, violations);
                    continue;
                }
                if path.extension().is_none_or(|e| e != "rs") {
                    continue;
                }
                let rel = path.strip_prefix(root).unwrap().to_string_lossy();
                // Allowed definitions and central decoder implementation.
                if matches!(
                    rel.as_ref(),
                    "kvist-sql/src/types.rs" | "kvist-sql/src/catalog.rs"
                ) || rel.ends_with("_tests.rs")
                {
                    continue;
                }
                let src = std::fs::read_to_string(&path).unwrap();
                // Stop scanning at `#[cfg(test)]` so unit tests in source files can test helpers.
                let prod = src.split("#[cfg(test)]").next().unwrap_or(&src);
                for (lineno, line) in prod.lines().enumerate() {
                    let trimmed = line.trim();
                    if trimmed.starts_with("//") {
                        continue;
                    }
                    for pat in [
                        "decode_row(",
                        "decode_row_with_capacity(",
                        "decode_row_into_mask(",
                        "decode_row_single(",
                    ] {
                        if let Some(pos) = line.find(pat) {
                            let prev = pos.checked_sub(1).and_then(|i| line.as_bytes().get(i));
                            // Ignore method calls like `schema.decode_row(&raw)` (preceded by `.`).
                            if prev != Some(&b'.') {
                                violations.push(format!("{rel}:{}: {trimmed}", lineno + 1));
                            }
                        }
                    }
                }
            }
        }

        let crates_root = Path::new(env!("CARGO_MANIFEST_DIR")).parent().unwrap();
        let mut violations = Vec::new();
        for krate in ["kvist-sql", "kvist-wire", "kvist-db"] {
            check_dir(
                crates_root,
                &crates_root.join(krate).join("src"),
                &mut violations,
            );
        }
        assert!(
            violations.is_empty(),
            "raw row decoders called outside RowDecoder:\n{}",
            violations.join("\n")
        );
    }

    #[test]
    fn stack_row_key_helpers_match_encode_row_key() {
        let u = uuid::Uuid::parse_str("12345678-9abc-4def-8012-3456789abcde").unwrap();
        assert_eq!(
            encode_row_key_uuid_stack(7, u).as_slice(),
            encode_row_key(7, &[Value::Uuid(u)]).as_slice()
        );

        let long_text = "x".repeat(140);
        for s in ["", "plain", "åäö雪", "a\0b", long_text.as_str()] {
            let mut b = RowKeyBuf::new(42);
            b.push_text(s);
            assert_eq!(
                b.as_slice(),
                encode_row_key(42, &[Value::Text(s.into())]).as_slice()
            );
        }

        let mut comp = RowKeyBuf::new(99);
        comp.push_i64(-12345);
        comp.push_uuid(u);
        comp.push_text(&long_text);
        assert_eq!(
            comp.as_slice(),
            encode_row_key(
                99,
                &[
                    Value::Int64(-12345),
                    Value::Uuid(u),
                    Value::Text(long_text.clone()),
                ]
            )
            .as_slice()
        );
    }
}
