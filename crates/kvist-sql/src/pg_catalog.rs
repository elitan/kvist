//! Virtual `pg_catalog` and `information_schema` tables + introspection helpers so
//! `psql` (`\d`, `\d+`, `\dt`, `\di`, `\dn`, `\l`, `\dv`), `tokio-postgres`, `sqlx`,
//! Prisma, Drizzle, and Kysely introspect KvistDB seamlessly.

use std::cell::LazyCell;
use std::collections::{BTreeSet, HashMap, HashSet};
use std::sync::Arc;

use kvist_store::{SequenceState, next_prefix};

use crate::ast::{ColumnDef, Expr, ForeignKeyAction, Identity, IndexMethod};
use crate::catalog::{
    ColumnInfo, DomainSchema, EnumSchema, ForeignKeyConstraint, KvView, SequenceSchema, TableHead,
    TableSchema, TriggerSchema, ViewSchema, collect_column_names, encode_numeric_typmod,
    format_expr_sql, is_trigram_class, list_composites, list_databases, list_domains, list_enums,
    list_functions, list_schemas, row_prefix, schema_oid,
};
use crate::catalog_reader::{
    CatalogReader, RowFilter, count_indexes, index_name, index_names, index_oid,
};
use crate::composite::{CompositeSchema, RowField, RowType};
use crate::deparse::{
    format_view_sql, has_default, quoted_list, regclass_literal, relation_name, show_types,
};
use crate::error::SqlResult;
use crate::eval::{has_outer_parens, pg_quote_ident};
use crate::executor::for_each_sequence_name;
use crate::extensions::{self, list_extensions};
use crate::geo::SpatialKind;
use crate::plpgsql::{TriggerLevel, TriggerTime};
use crate::stats::load_table_stats;
use crate::types::{DataType, Value};

/// Case-insensitive lookup key of a table.
pub(crate) fn table_key(schema: &str, name: &str) -> (String, String) {
    (schema.to_ascii_lowercase(), name.to_ascii_lowercase())
}

/// `reltuples`: exact for small tables, estimated from a bounded number of pages for large ones.
fn estimate_rows<V: KvView + ?Sized>(view: &V, table_id: u32) -> f64 {
    let start = row_prefix(table_id);
    let end = next_prefix(&start);
    view.kv_estimate_range(Some(&start), end.as_deref())
        .unwrap_or(0) as f64
}

mod functions;

#[cfg(test)]
pub(crate) use functions::builtin_names;
pub(crate) use functions::{KNOWN_BUILTINS, KnownBuiltin, function_oid};

/// The `oid` of `LANGUAGE plpgsql`.
const PLPGSQL_OID: i64 = 13_573;

pub struct VirtualTable {
    pub columns: Vec<ColumnInfo>,
    pub rows: Vec<Vec<Value>>,
}

/// Deterministic OID for a table (`16384 + table.id`).
#[inline]
pub fn table_oid(table_id: u32) -> i64 {
    16384 + table_id as i64
}

/// Deterministic OID for a table's implicit primary-key index.
#[inline]
pub fn pk_index_oid(table_id: u32) -> i64 {
    32768 + (table_id as i64) * 100
}

/// Deterministic OID for a secondary/unique index on a table.
#[inline]
pub fn sec_index_oid(table_id: u32, index_id: u32) -> i64 {
    match index_id {
        // Those of `CREATE TABLE` count from 1 in every table.
        0..100 => 32768 + i64::from(table_id) * 100 + i64::from(index_id),
        // Others are unique in the database, but would run into those of the next tables.
        _ => 1_000_000_000 + i64::from(index_id),
    }
}

/// Deterministic OID for a trigger.
#[inline]
pub fn trigger_oid(trigger_id: u32) -> i64 {
    200_000_000 + i64::from(trigger_id)
}

/// Deterministic OID for a row-level security policy.
#[inline]
pub fn policy_oid(policy_id: u32) -> i64 {
    250_000_000 + i64::from(policy_id)
}

/// Deterministic positive `i32`-range OID for a database on `branch_id`.
///
/// `main` (`branch_id <= 1`) keeps `1` for `postgres` and `16384 + db_id` for user databases.
/// Every other branch receives a distinct deterministic positive OID so tools like
/// `@supabase/pg-delta` (which fingerprint databases via `sha256(system_identifier, d.oid)`)
/// distinguish branches on the same store.
#[inline]
pub(crate) fn database_oid(branch_id: u64, db_id: Option<u32>) -> i64 {
    match (branch_id, db_id) {
        (0 | 1, None) => 1,
        (0 | 1, Some(id)) => 16_384 + i64::from(id),
        (bid, db_id) => {
            let slot = (bid - 2) % 2_000_000;
            let base = 1_000_000 + (slot as i64) * 1024;
            let offset = db_id.map_or(0, |id| i64::from(id % 1023) + 1);
            base + offset
        }
    }
}

/// Deterministic OID for a role name (`0` for `PUBLIC`, `10` for `postgres`).
pub fn role_oid(role: &str) -> i64 {
    if role.eq_ignore_ascii_case("public") {
        0
    } else if role == "postgres" {
        10
    } else {
        // Stable non-colliding positive OID in the user-defined range.
        let mut h: u32 = 2_166_136_261;
        for b in role.as_bytes() {
            h ^= u32::from(*b);
            h = h.wrapping_mul(16_777_619);
        }
        100_000 + i64::from(h % 900_000)
    }
}

/// `pg_trigger.tgtype`
fn trigger_type(trigger: &TriggerSchema) -> i64 {
    let events = &trigger.events;
    [
        trigger.level == TriggerLevel::Row,
        trigger.time == TriggerTime::Before,
        events.insert,
        events.delete,
        events.update,
        events.truncate,
        trigger.time == TriggerTime::InsteadOf,
    ]
    .into_iter()
    .enumerate()
    .map(|(bit, is_set)| i64::from(is_set) << bit)
    .sum()
}

/// A row of `pg_trigger`. `position` finds the number of a column.
fn trigger_row(
    trigger: &TriggerSchema,
    relation: i64,
    function: Option<i64>,
    position: impl Fn(&str) -> Option<usize>,
) -> Vec<Value> {
    let name = |name: &Option<String>| name.clone().map_or(Value::Null, Value::Text);
    let columns = (trigger.events.columns.iter())
        .filter_map(|c| position(c))
        .map(|c| Value::Int64(c as i64 + 1));
    let args = (trigger.args.iter()).flat_map(|arg| arg.bytes().chain([0]));
    let condition = trigger.condition.as_ref().map(format_expr_sql);
    vec![
        Value::Int64(trigger_oid(trigger.id)),
        Value::Int64(relation),
        Value::Int64(0),
        Value::Text(trigger.name.clone()),
        Value::Int64(function.unwrap_or(0)),
        Value::Int64(trigger_type(trigger)),
        Value::Text(if trigger.enabled { "O" } else { "D" }.into()),
        Value::Bool(false),
        Value::Int64(0),
        Value::Int64(0),
        Value::Int64(0),
        Value::Bool(false),
        Value::Bool(false),
        Value::Int64(trigger.args.len() as i64),
        Value::Array(columns.collect()),
        Value::Bytea(args.collect()),
        condition.map_or(Value::Null, Value::Text),
        name(&trigger.old_table),
        name(&trigger.new_table),
    ]
}

/// Deterministic OID for a view (`24576 + idx`).
#[inline]
pub fn view_oid(idx: usize) -> i64 {
    24576 + idx as i64
}

/// Deterministic OID for a user enum (`500000 + idx`, disjoint from table/view/index OIDs).
#[inline]
pub fn enum_type_oid(idx: usize) -> i64 {
    500_000 + idx as i64
}

/// Deterministic OID for a user domain (`600000 + domain.id`).
#[inline]
pub fn domain_type_oid(id: u32) -> i64 {
    600_000 + i64::from(id)
}

/// Deterministic OID for the array type of a user enum.
#[inline]
pub fn enum_array_type_oid(idx: usize) -> i64 {
    700_000 + idx as i64
}

/// Deterministic OID for the array type of a user domain (`800000 + domain.id`).
#[inline]
pub fn domain_array_type_oid(id: u32) -> i64 {
    800_000 + i64::from(id)
}

/// Base OID for domain `CHECK` constraints in `pg_constraint`.
pub(crate) const DOMAIN_CONSTRAINT_OID_BASE: i64 = 900_000;

/// Deterministic OID for a domain `CHECK` constraint.
#[inline]
pub fn domain_constraint_oid(domain_id: u32, idx: usize) -> i64 {
    DOMAIN_CONSTRAINT_OID_BASE + i64::from(domain_id) * 100 + idx as i64
}

pub fn is_enum_oid(oid: i64) -> bool {
    (enum_type_oid(0)..domain_type_oid(0)).contains(&oid)
}

/// Whether `oid` lies in the domain or domain-array OID ranges.
pub fn may_be_domain_oid(oid: i64) -> bool {
    (domain_type_oid(0)..enum_array_type_oid(0)).contains(&oid)
        || (domain_array_type_oid(0)..DOMAIN_CONSTRAINT_OID_BASE).contains(&oid)
}

/// The type of the items of an array of an enum, domain, or of `varchar`, or of an `int2vector` or `oidvector`.
pub fn own_item_oid(array: i64) -> Option<i64> {
    match array {
        1015 => Some(1043),
        22 => Some(21),
        30 => Some(26),
        oid if (enum_array_type_oid(0)..domain_array_type_oid(0)).contains(&oid) => {
            Some(enum_type_oid((oid - enum_array_type_oid(0)) as usize))
        }
        oid if (domain_array_type_oid(0)..DOMAIN_CONSTRAINT_OID_BASE).contains(&oid) => {
            Some(domain_type_oid((oid - domain_array_type_oid(0)) as u32))
        }
        _ => None,
    }
}

/// Deterministic OID for a composite type. Its entry in `pg_class` has the same one, like that of
/// a table.
pub fn composite_type_oid(ty: &RowType) -> i64 {
    named(ty).map_or(2249, |s| table_oid(s.id))
}

/// Deterministic OID for the array type of a composite type.
pub fn composite_array_type_oid(ty: &RowType) -> i64 {
    named(ty).map_or(2287, |s| COMPOSITE_ARRAYS + i64::from(s.id))
}

/// The definition of a type with a name, unlike that of the rows of a query.
fn named(ty: &RowType) -> Option<&CompositeSchema> {
    ty.schema().filter(|s| s.id != 0)
}

const COMPOSITE_ARRAYS: i64 = 1_000_000_000;

/// Whether an OID can be that of a composite type, or of an array of one.
pub fn may_be_composite(oid: i64) -> bool {
    (table_oid(0)..GEOMETRY_OID).contains(&oid) || oid >= COMPOSITE_ARRAYS
}

/// `vector` and `vector[]`, which come with an extension.
pub(crate) const VECTOR_OID: i64 = 14_130;
pub(crate) const VECTOR_ARRAY_OID: i64 = 14_131;

const GEOMETRY_OID: i64 = 499_000;
const GEOGRAPHY_OID: i64 = 499_002;

/// The built-in types: OID, name, length, category, element type and array type. The array types
/// follow from these.
const BASE_TYPES: [(i64, &str, i64, &str, i64, i64); 52] = [
    (16, "bool", 1, "B", 0, 1000),
    (17, "bytea", -1, "U", 0, 1001),
    (18, "char", 1, "S", 0, 1002),
    (19, "name", 64, "S", 18, 1003),
    (20, "int8", 8, "N", 0, 1016),
    (21, "int2", 2, "N", 0, 1005),
    (22, "int2vector", -1, "A", 21, 1006),
    (23, "int4", 4, "N", 0, 1007),
    (24, "regproc", 4, "N", 0, 1008),
    (25, "text", -1, "S", 0, 1009),
    (26, "oid", 4, "N", 0, 1028),
    (28, "xid", 4, "U", 0, 1011),
    (30, "oidvector", -1, "A", 26, 1013),
    (114, "json", -1, "U", 0, 199),
    (650, "cidr", -1, "I", 0, 651),
    (700, "float4", 4, "N", 0, 1021),
    (701, "float8", 8, "N", 0, 1022),
    (869, "inet", -1, "I", 0, 1041),
    (1042, "bpchar", -1, "S", 0, 1014),
    (1043, "varchar", -1, "S", 0, 1015),
    (1082, "date", 4, "D", 0, 1182),
    (1083, "time", 8, "D", 0, 1183),
    (1114, "timestamp", 8, "D", 0, 1115),
    (1184, "timestamptz", 8, "D", 0, 1185),
    (1186, "interval", 16, "T", 0, 1187),
    (1266, "timetz", 12, "D", 0, 1270),
    (1700, "numeric", -1, "N", 0, 1231),
    (1790, "refcursor", -1, "U", 0, 2201),
    (2202, "regprocedure", 4, "N", 0, 2207),
    (2203, "regoper", 4, "N", 0, 2208),
    (2204, "regoperator", 4, "N", 0, 2209),
    (2205, "regclass", 4, "N", 0, 2210),
    (2206, "regtype", 4, "N", 0, 2211),
    (2249, "record", -1, "P", 0, 2287),
    (2276, "any", 4, "P", 0, 0),
    (2277, "anyarray", -1, "P", 0, 0),
    (2278, "void", 4, "P", 0, 0),
    (2279, "trigger", 4, "P", 0, 0),
    (2283, "anyelement", 4, "P", 0, 0),
    (2776, "anynonarray", 4, "P", 0, 0),
    (2950, "uuid", 16, "U", 0, 2951),
    (3614, "tsvector", -1, "U", 0, 3643),
    (3615, "tsquery", -1, "U", 0, 3645),
    (3734, "regconfig", 4, "N", 0, 3735),
    (3769, "regdictionary", 4, "N", 0, 3770),
    (3802, "jsonb", -1, "U", 0, 3807),
    (4072, "jsonpath", -1, "U", 0, 4073),
    (4089, "regnamespace", 4, "N", 0, 4090),
    (4096, "regrole", 4, "N", 0, 4097),
    (4191, "regcollation", 4, "N", 0, 4192),
    (GEOMETRY_OID, "geometry", -1, "U", 0, 499_001),
    (GEOGRAPHY_OID, "geography", -1, "U", 0, 499_003),
];

/// Whether `oid` is one of the built-in scalar or array type OIDs.
pub(crate) fn is_known_base_type_oid(oid: i64) -> bool {
    oid == VECTOR_OID
        || oid == VECTOR_ARRAY_OID
        || BASE_TYPES
            .iter()
            .any(|t| t.0 == oid || (t.5 != 0 && t.5 == oid))
}

/// The OID of the built-in type with this name in the catalog, or of its array type.
pub(crate) fn base_type_oid(name: &str, is_array: bool) -> Option<i64> {
    let vector = ("vector", VECTOR_OID, VECTOR_ARRAY_OID);
    let mut types = (BASE_TYPES.iter()).map(|t| (t.1, t.0, t.5)).chain([vector]);
    let (_, oid, array) = types.find(|t| t.0 == name)?;
    let oid = if is_array { array } else { oid };
    (oid != 0).then_some(oid)
}

/// The position of the enum that a column has as its type. A name without a schema is in `public`.
fn enum_of_column(c: &ColumnDef, enums: &[EnumSchema]) -> Option<usize> {
    let display = c.type_display.as_deref()?;
    let (schema, name) = display.split_once('.').unwrap_or(("public", display));
    enums
        .iter()
        .position(|e| e.schema.eq_ignore_ascii_case(schema) && e.name.eq_ignore_ascii_case(name))
}

/// The domain that a column has as its type, if any.
fn domain_of_column<'a>(c: &ColumnDef, domains: &'a [DomainSchema]) -> Option<&'a DomainSchema> {
    let display = c.type_display.as_deref()?;
    let (schema, name) = display.split_once('.').unwrap_or(("public", display));
    domains
        .iter()
        .find(|d| d.schema.eq_ignore_ascii_case(schema) && d.name.eq_ignore_ascii_case(name))
}

/// `atttypid` and `atttypmod` of a column.
fn column_type(c: &ColumnDef, enums: &[EnumSchema], domains: &[DomainSchema]) -> (i64, i64) {
    let (is_array, item) = match &c.data_type {
        DataType::Array(item) => (true, &**item),
        scalar => (false, scalar),
    };
    let pick = |scalar: i64, array: i64| if is_array { array } else { scalar };
    if let Some(d) = domain_of_column(c, domains) {
        let is_domain_array = is_array && !matches!(d.base_type, DataType::Array(_));
        let oid = if is_domain_array {
            domain_array_type_oid(d.id)
        } else {
            domain_type_oid(d.id)
        };
        return (oid, -1);
    }
    if let Some(i) = enum_of_column(c, enums) {
        return (pick(enum_type_oid(i), enum_array_type_oid(i)), -1);
    }
    match (item, c.char_max_length) {
        (DataType::Text, Some(n)) => (pick(1043, 1015), i64::from(n) + 4),
        (DataType::Vector(size), _) => {
            let typmod = if *size == 0 { -1 } else { *size as i64 };
            (pick(VECTOR_OID, VECTOR_ARRAY_OID), typmod)
        }
        (DataType::Numeric, _) => {
            let typmod = encode_numeric_typmod(c.numeric_precision, c.numeric_scale);
            (c.data_type.pg_oid().into(), typmod.into())
        }
        (DataType::Spatial(kind), _) => (c.data_type.pg_oid().into(), kind.typmod().into()),
        _ => (c.data_type.pg_oid().into(), -1),
    }
}

/// The columns of a view. Those that show a column of a table as it is have its full type.
pub type ViewColumns<'a> = &'a dyn Fn(&ViewSchema) -> Vec<ColumnDef>;

/// A table or view with its columns.
struct Relation {
    oid: i64,
    schema: String,
    name: String,
    table: Option<Arc<TableSchema>>,
    /// Of a view or a composite type
    view_columns: Vec<ColumnDef>,
}

impl Relation {
    fn columns(&self) -> &[ColumnDef] {
        (self.table.as_ref()).map_or(&self.view_columns, |t| &t.columns)
    }
}

/// The tables and views that `filter` may want. `value` gives a known column by its number, for the
/// oid, the schema and the name of one.
fn relations_with_columns(
    reader: &CatalogReader<'_>,
    mut filter: RowFilter,
    value: fn(i64, &str, &str, usize) -> Value,
) -> SqlResult<Vec<Relation>> {
    let mut views = Vec::new();
    for (i, v) in reader.views()?.iter().enumerate() {
        let oid = view_oid(i);
        if filter.may_pass(|column| value(oid, &v.schema, &v.name, column)) {
            views.push(Relation {
                oid,
                schema: v.schema.clone(),
                name: v.name.clone(),
                table: None,
                view_columns: (reader.view_columns)(v),
            });
        }
    }
    let known = |t: &TableHead, _, column| value(table_oid(t.id), &t.schema, &t.name, column);
    let tables = reader.tables(filter, |_| 1, known)?;
    let tables = tables.into_iter().map(|t| Relation {
        oid: table_oid(t.id),
        schema: t.schema.clone(),
        name: t.name.clone(),
        table: Some(t),
        view_columns: Vec::new(),
    });
    Ok(tables.chain(views).collect())
}

/// The composite types that `filter` wants by oid. Their fields are in `pg_attribute` like the
/// columns of tables.
fn composites_with_fields(composites: &[CompositeSchema], mut filter: RowFilter) -> Vec<Relation> {
    (composites.iter())
        .filter(|t| filter.may_pass(|_| Value::Int64(table_oid(t.id))))
        .map(|t| Relation {
            oid: table_oid(t.id),
            schema: t.schema.clone(),
            name: t.name.clone(),
            table: None,
            view_columns: t.fields.iter().map(RowField::column).collect(),
        })
        .collect()
}

/// Standard PostgreSQL default btree `pg_opclass.oid` for a column's data type.
#[inline]
fn default_btree_opclass_oid(dt: &DataType) -> i64 {
    match dt {
        DataType::Int2 => 1979,
        DataType::Int4 => 1978,
        DataType::Oid => 1981,
        DataType::Xid => 0,
        DataType::Int8 => 3124,
        DataType::Bool => 3122,
        DataType::Numeric => 3125,
        DataType::Float4 => 1975,
        DataType::Float8 => 3123,
        DataType::Timestamp => 3128,
        DataType::Timestamptz => 3127,
        DataType::Date => 3129,
        DataType::Interval => 3130,
        DataType::Time => 3131,
        DataType::Timetz => 3132,
        DataType::Inet => 3133,
        DataType::Cidr => 3134,
        DataType::Uuid => 2968,
        DataType::Bytea => 3121,
        DataType::Jsonb => 4036,
        DataType::Array(_) => 10002,
        _ => 3126, // text_ops
    }
}

fn fk_action_code(act: ForeignKeyAction) -> &'static str {
    match act {
        ForeignKeyAction::NoAction => "a",
        ForeignKeyAction::Restrict => "r",
        ForeignKeyAction::Cascade => "c",
        ForeignKeyAction::SetNull => "n",
        ForeignKeyAction::SetDefault => "d",
    }
}

fn fk_action_sql(act: ForeignKeyAction) -> Option<&'static str> {
    match act {
        ForeignKeyAction::NoAction => None,
        ForeignKeyAction::Restrict => Some("RESTRICT"),
        ForeignKeyAction::Cascade => Some("CASCADE"),
        ForeignKeyAction::SetNull => Some("SET NULL"),
        ForeignKeyAction::SetDefault => Some("SET DEFAULT"),
    }
}

/// The schema of a built-in type. That of PostGIS types is where most databases have them.
fn type_schema(t: &DataType) -> &str {
    if let Some(ty) = t.composite().and_then(RowType::schema) {
        return &ty.schema;
    }
    match t.spatial() {
        Some(_) => "public",
        None => "pg_catalog",
    }
}

/// Operator classes that an index has without naming them.
fn is_default_class(class: &str) -> bool {
    matches!(
        class,
        "" | "rum_tsvector_ops" | "tsvector_ops" | "jsonb_ops" | "array_ops"
    )
}

const GIN_OID: i64 = 2742;
const GIST_OID: i64 = 783;
const BRIN_OID: i64 = 3580;
const RUM_OID: i64 = 14_110;

/// `pg_opclass` entries of the extensions: OID, method, name, input type, is it the default.
const EXTENSION_CLASSES: [(i64, i64, &str, i64, bool); 5] = [
    (14_120, GIN_OID, "gin_trgm_ops", 25, false),
    (14_121, GIST_OID, "gist_trgm_ops", 25, false),
    (14_122, RUM_OID, "rum_tsvector_ops", 3614, true),
    (14_123, GIST_OID, "gist_geometry_ops_2d", GEOMETRY_OID, true),
    (14_124, GIST_OID, "gist_geography_ops", GEOGRAPHY_OID, true),
];

/// `pg_am.oid` for an index.
fn access_method_oid(method_name: &str) -> i64 {
    match method_name {
        "gin" => GIN_OID,
        "gist" => GIST_OID,
        "rum" => RUM_OID,
        "brin" => BRIN_OID,
        _ => 403,
    }
}

/// The operator class from an extension for the column or expression at `position`.
fn extension_class_oid(
    t: &TableSchema,
    idx: &crate::catalog::IndexSchema,
    position: usize,
) -> Option<i64> {
    if idx.method == IndexMethod::Gist {
        let ty = match (idx.expressions.get(position), idx.columns.get(position)) {
            (Some(Expr::Cast { data_type, .. }), _) => Some(data_type),
            (_, Some(&c)) => Some(&t.columns[c].data_type),
            _ => None,
        };
        let is_geography =
            (ty.and_then(DataType::spatial)).is_some_and(|t| t.kind == SpatialKind::Geography);
        return Some(if is_geography { 14_124 } else { 14_123 });
    }
    let class = match idx.operator_classes.get(position).map(String::as_str) {
        None | Some("") if idx.method_name() == "rum" => "rum_tsvector_ops",
        class => class?,
    };
    let found = EXTENSION_CLASSES.iter().find(|c| c.2 == class)?;
    Some(found.0)
}

/// The schema of an extension that is installed, or that an index uses anyway.
fn extension_schema(reader: &CatalogReader<'_>, name: &str) -> SqlResult<Option<String>> {
    if let Some(e) = (list_extensions(reader.view)?.into_iter()).find(|e| e.name == name) {
        return Ok(Some(e.schema));
    }
    let mut indexes = reader.heads()?.iter().flat_map(|t| &t.indexes);
    let is_used = indexes.any(|i| match name {
        "rum" => i.method_name() == "rum",
        _ => i.operator_classes.iter().any(|c| is_trigram_class(c)),
    });
    Ok(is_used.then(|| "public".into()))
}

/// An index of a table. The primary key has one too, which is not in `TableSchema::indexes`.
struct TableIndex<'a> {
    table: &'a TableSchema,
    oid: i64,
    name: String,
    /// `None` for the primary key.
    index: Option<&'a crate::catalog::IndexSchema>,
}

fn indexes_of(table: &TableSchema) -> impl Iterator<Item = TableIndex<'_>> {
    let primary = (!table.primary_key.is_empty()).then(|| TableIndex {
        table,
        oid: pk_index_oid(table.id),
        name: table.primary_key_constraint_name(),
        index: None,
    });
    let others = table
        .indexes
        .iter()
        .filter(move |idx| table.pk_index_id != Some(idx.id))
        .map(move |idx| TableIndex {
            table,
            oid: sec_index_oid(table.id, idx.id),
            name: idx.name.clone(),
            index: Some(idx),
        });
    primary.into_iter().chain(others)
}

impl TableIndex<'_> {
    /// The columns of the key by position, `None` for expressions.
    fn key(&self) -> Vec<Option<usize>> {
        match self.index {
            Some(idx) if idx.is_expression_index() => (idx.expressions.iter())
                .map(|e| match e {
                    Expr::Identifier(name) => self.table.col_index(name),
                    _ => None,
                })
                .collect(),
            Some(idx) => idx.columns.iter().copied().map(Some).collect(),
            None => self.table.primary_key.iter().copied().map(Some).collect(),
        }
    }

    fn include(&self) -> &[String] {
        (self.index).map_or(&self.table.pk_include, |idx| &idx.include_columns)
    }

    fn definition(&self) -> String {
        match self.index {
            Some(idx) => format_index_def(self.table, idx),
            None => format_pk_index_def(self.table),
        }
    }

    /// The row of `pg_index`.
    fn catalog_row(&self) -> Vec<Value> {
        let (t, key) = (self.table, self.key());
        let class = |(i, c): (usize, &Option<usize>)| {
            let special = self.index.and_then(|idx| extension_class_oid(t, idx, i));
            let data_type = c.map_or(&DataType::Text, |c| &t.columns[c].data_type);
            Value::Int64(special.unwrap_or_else(|| default_btree_opclass_oid(data_type)))
        };
        let included = self.include().iter().map(|name| t.col_index(name));
        let attnums = (key.iter().copied().chain(included))
            .map(|c| Value::Int64(c.map_or(0, |c| c as i64 + 1)))
            .collect::<Vec<_>>();
        let expressions: Vec<String> = (self.index.iter().flat_map(|idx| &idx.expressions))
            .filter(|e| !matches!(e, Expr::Identifier(_)))
            .map(format_expr_sql)
            .collect();
        let predicate = self.index.and_then(|idx| idx.where_clause.as_ref());
        let zeros = || Value::Array(vec![Value::Int64(0); key.len()]);
        vec![
            Value::Int64(self.oid),
            Value::Int64(table_oid(t.id)),
            Value::Int64(attnums.len() as i64),
            Value::Int64(key.len() as i64),
            Value::Bool(self.index.is_none_or(|idx| idx.unique)),
            Value::Bool(self.index.is_some_and(|idx| idx.nulls_not_distinct)),
            Value::Bool(self.index.is_none()),
            Value::Bool(false),
            Value::Bool(self.index.map_or(!t.pk_deferrable, |idx| !idx.deferrable)),
            Value::Bool(false),
            Value::Bool(true),
            Value::Bool(false),
            Value::Bool(true),
            Value::Bool(true),
            Value::Bool(false),
            Value::Array(attnums),
            // These are only about the key.
            zeros(),
            Value::Array(key.iter().enumerate().map(class).collect()),
            zeros(),
            match expressions.is_empty() {
                true => Value::Null,
                false => Value::Text(expressions.join(", ")),
            },
            predicate.map_or(Value::Null, |p| Value::Text(format_expr_sql(p))),
        ]
    }
}

/// What differs between the rows of `pg_class`.
struct ClassRow<'a> {
    oid: i64,
    name: &'a str,
    namespace: i64,
    kind: &'static str,
    /// The type of its rows in `pg_type`.
    row_type: i64,
    access_method: i64,
    row_estimate: f64,
    columns: usize,
    checks: usize,
    has_index: bool,
    has_triggers: bool,
    row_security: bool,
    force_row_security: bool,
    is_populated: bool,
}

impl<'a> ClassRow<'a> {
    fn new(oid: i64, name: &'a str, namespace: i64, kind: &'static str) -> Self {
        Self {
            oid,
            name,
            namespace,
            kind,
            row_type: 0,
            access_method: 0,
            row_estimate: 0.0,
            columns: 0,
            checks: 0,
            has_index: false,
            has_triggers: false,
            row_security: false,
            force_row_security: false,
            is_populated: true,
        }
    }

    fn into_row(self) -> Vec<Value> {
        let is_table = self.kind == "r";
        let is_view = self.kind == "v";
        let is_matview = self.kind == "m";
        vec![
            Value::Int64(self.oid),
            Value::Text(self.name.to_string()),
            Value::Int64(self.namespace),
            Value::Int64(self.row_type),
            Value::Int64(0),
            Value::Int64(10),
            Value::Int64(self.access_method),
            Value::Int64(if is_view { 0 } else { self.oid }),
            Value::Int64(0),
            Value::Int64(if is_view || (is_matview && !self.is_populated) {
                0
            } else {
                1
            }),
            Value::Float64(self.row_estimate),
            Value::Int64(0),
            Value::Int64(0),
            Value::Bool(self.has_index),
            Value::Bool(false),
            Value::Text("p".into()),
            Value::Text(self.kind.into()),
            Value::Int64(self.columns as i64),
            Value::Int64(self.checks as i64),
            // The query of a view or materialized view is a rule.
            Value::Bool(is_view || is_matview),
            Value::Bool(self.has_triggers),
            Value::Bool(false),
            Value::Bool(self.row_security),
            Value::Bool(self.force_row_security),
            Value::Bool(self.is_populated),
            Value::Text(if is_table { "d" } else { "n" }.into()),
            Value::Bool(false),
            Value::Int64(0),
            Value::Int64((is_table || is_matview).into()),
            Value::Int64((is_table || is_matview).into()),
            Value::Null,
            Value::Null,
            Value::Null,
        ]
    }
}

/// What differs between the rows of `pg_type`.
struct TypeRow<'a> {
    oid: i64,
    name: &'a str,
    length: i64,
    kind: &'static str,
    category: &'static str,
    element: i64,
    array: i64,
    basetype: i64,
    typmod: i64,
    notnull: bool,
    default: Option<String>,
    collation: i64,
    /// The table or view whose rows have this type.
    relation: i64,
}

impl<'a> TypeRow<'a> {
    fn new(oid: i64, name: &'a str) -> Self {
        Self {
            oid,
            name,
            length: -1,
            kind: "b",
            category: "U",
            element: 0,
            array: 0,
            basetype: 0,
            typmod: -1,
            notnull: false,
            default: None,
            collation: 0,
            relation: 0,
        }
    }

    fn array_of(element: &TypeRow<'_>, name: &'a str) -> Self {
        let is_pseudo = element.kind == "p";
        Self {
            kind: if is_pseudo { "p" } else { "b" },
            category: if is_pseudo { "P" } else { "A" },
            element: element.oid,
            collation: element.collation,
            ..Self::new(element.array, name)
        }
    }

    /// `functions`: whether those that read and write its values are wanted.
    fn into_row(self, namespace: i64, functions: bool) -> Vec<Value> {
        let [input, output, receive, send] = match functions {
            true => {
                let func_oid = if self.kind == "d" {
                    self.basetype
                } else {
                    self.oid
                };
                functions::type_functions(func_oid, self.name, self.category).map(Value::Text)
            }
            false => [const { Value::Null }; 4],
        };
        vec![
            Value::Int64(self.oid),
            Value::Text(self.name.to_string()),
            Value::Int64(namespace),
            Value::Int64(self.length),
            Value::Text(self.kind.into()),
            Value::Text(self.category.into()),
            Value::Text(",".into()),
            Value::Int64(self.element),
            Value::Int64(self.array),
            input,
            output,
            receive,
            send,
            Value::Int64(self.basetype),
            Value::Int64(self.typmod),
            Value::Bool(self.notnull),
            self.default.map_or(Value::Null, Value::Text),
            Value::Int64(self.collation),
            Value::Bool(true),
            Value::Int64(0),
            Value::Int64(10),
            Value::Int64(self.relation),
            Value::Null,
        ]
    }
}

/// `(a, b)`, for the columns at these positions.
fn column_list(t: &TableSchema, columns: &[usize]) -> String {
    let names: Vec<&str> = (columns.iter())
        .filter_map(|&c| t.columns.get(c).map(|c| c.name.as_str()))
        .collect();
    format!("({})", quoted_list(&names))
}

fn include_clause(columns: &[String]) -> String {
    match columns {
        [] => String::new(),
        columns => format!(" INCLUDE ({})", quoted_list(columns)),
    }
}

/// Build standard `CREATE [UNIQUE] INDEX ...` definition for `pg_get_indexdef(oid)` / `pg_indexes`.
/// All but calls of functions need parentheses in `CREATE INDEX`.
pub(crate) fn format_index_expr(expr: &Expr) -> String {
    let sql = format_expr_sql(expr);
    let is_call = matches!(expr, Expr::Function { name, .. } if !name.starts_with("__kvist_"));
    match is_call || matches!(expr, Expr::Identifier(_)) || has_outer_parens(&sql) {
        true => sql,
        false => format!("({sql})"),
    }
}

pub fn format_index_def(t: &TableSchema, idx: &crate::catalog::IndexSchema) -> String {
    let unique = if idx.unique { "UNIQUE " } else { "" };
    let mut items: Vec<String> = if idx.is_expression_index() {
        idx.expressions.iter().map(format_index_expr).collect()
    } else {
        (idx.columns.iter())
            .filter_map(|&c| t.columns.get(c).map(|c| pg_quote_ident(&c.name)))
            .collect()
    };
    for (i, item) in items.iter_mut().enumerate() {
        let class = match idx.operator_classes.get(i) {
            Some(class) if !is_default_class(class) => class,
            _ if idx.method == crate::ast::IndexMethod::Hnsw
                && idx.metric != Default::default() =>
            {
                idx.metric.operator_class()
            }
            _ => continue,
        };
        item.push_str(&format!(" {class}"));
    }
    let mut def = format!(
        "CREATE {unique}INDEX {} ON {}.{} USING {} ({}){}",
        pg_quote_ident(&idx.name),
        pg_quote_ident(&t.schema),
        pg_quote_ident(&t.name),
        idx.method_name(),
        items.join(", "),
        include_clause(&idx.include_columns)
    );
    if idx.nulls_not_distinct {
        def.push_str(" NULLS NOT DISTINCT");
    }
    if let Some(pred) = &idx.where_clause {
        def.push_str(&format!(" WHERE {}", format_expr_sql(pred)));
    }
    def
}

pub fn format_pk_index_def(t: &TableSchema) -> String {
    format!(
        "CREATE UNIQUE INDEX {} ON {}.{} USING btree {}{}",
        pg_quote_ident(&t.primary_key_constraint_name()),
        pg_quote_ident(&t.schema),
        pg_quote_ident(&t.name),
        column_list(t, &t.primary_key),
        include_clause(&t.pk_include)
    )
}

/// The unique index that a foreign key relies on.
struct ReferencedIndex {
    oid: i64,
    name: String,
    columns: Vec<usize>,
}

/// The unique index over `columns` of `t`, in any order.
fn referenced_index(t: &TableSchema, columns: &[usize]) -> Option<ReferencedIndex> {
    let same =
        |key: &[usize]| key.len() == columns.len() && columns.iter().all(|c| key.contains(c));
    indexes_of(t)
        .find(|i| match i.index {
            Some(idx) => idx.is_unique_key() && same(&idx.columns),
            None => same(&t.primary_key),
        })
        .map(|i| ReferencedIndex {
            columns: i.key().into_iter().flatten().collect(),
            oid: i.oid,
            name: i.name,
        })
}

/// The columns that a foreign key references, by position.
fn referenced_positions(fk: &ForeignKeyConstraint, t: &TableSchema) -> Vec<usize> {
    match fk.ref_columns.is_empty() {
        true => t.primary_key.clone(),
        false => (fk.ref_columns.iter())
            .filter_map(|c| t.col_index(c))
            .collect(),
    }
}

/// Constraints are numbered from here, by table id.
pub(crate) const FIRST_CONSTRAINT_OID: i64 = 50_000;

/// A constraint as `pg_constraint` and `pg_get_constraintdef` show it.
pub struct ResolvedConstraint {
    pub oid: i64,
    pub conname: String,
    pub connamespace: i64,
    pub contype: String,
    pub condeferrable: bool,
    pub condeferred: bool,
    pub convalidated: bool,
    pub conrelid: i64,
    pub conindid: i64,
    pub confrelid: i64,
    pub confupdtype: String,
    pub confdeltype: String,
    pub confmatchtype: String,
    pub conkey: Vec<i64>,
    pub confkey: Vec<i64>,
    /// The columns of `ON DELETE SET ... (columns)`.
    pub confdelsetcols: Vec<i64>,
    pub conbin: Option<String>,
    pub definition: String,
}

/// `NULL` if there are none.
fn attnum_array(attnums: Vec<i64>) -> Value {
    match attnums.is_empty() {
        true => Value::Null,
        false => Value::Array(attnums.into_iter().map(Value::Int64).collect()),
    }
}

fn attnums(columns: &[usize]) -> Vec<i64> {
    columns.iter().map(|&c| c as i64 + 1).collect()
}

fn deferrability_clause(deferrable: bool, initially_deferred: bool) -> &'static str {
    match (deferrable, initially_deferred) {
        (true, true) => " DEFERRABLE INITIALLY DEFERRED",
        (true, false) => " DEFERRABLE",
        (false, _) => "",
    }
}

/// Looks up a table by schema and name.
type FindTable<'a> = dyn Fn(&str, &str) -> SqlResult<Option<Arc<TableSchema>>> + 'a;

/// The constraints of `t`, of which the first has the given oid. `find` looks up the tables that
/// foreign keys refer to.
pub(crate) fn resolve_constraints(
    view: &dyn KvView,
    t: &TableSchema,
    first_oid: i64,
    find: &FindTable<'_>,
) -> SqlResult<Vec<ResolvedConstraint>> {
    let mut out = Vec::new();
    let toid = table_oid(t.id);
    let nsp = schema_oid(view, &t.schema);

    // The OIDs follow from the order, below.
    let new = |conname: String, contype: &str, definition: String| ResolvedConstraint {
        oid: 0,
        conname,
        connamespace: nsp,
        contype: contype.into(),
        condeferrable: false,
        condeferred: false,
        convalidated: true,
        conrelid: toid,
        conindid: 0,
        confrelid: 0,
        confupdtype: " ".into(),
        confdeltype: " ".into(),
        confmatchtype: " ".into(),
        conkey: Vec::new(),
        confkey: Vec::new(),
        confdelsetcols: Vec::new(),
        conbin: None,
        definition,
    };

    if !t.primary_key.is_empty() {
        let include = include_clause(&t.pk_include);
        let defer = deferrability_clause(t.pk_deferrable, t.pk_initially_deferred);
        let def = format!(
            "PRIMARY KEY {}{include}{defer}",
            column_list(t, &t.primary_key)
        );
        out.push(ResolvedConstraint {
            condeferrable: t.pk_deferrable,
            condeferred: t.pk_initially_deferred,
            conindid: pk_index_oid(t.id),
            conkey: attnums(&t.primary_key),
            ..new(t.primary_key_constraint_name(), "p", def)
        });
    }

    for (ui, ucols) in t.unique_constraints.iter().enumerate() {
        let uname = t.unique_constraint_name(ui);
        let index = (t.indexes.iter()).find(|idx| {
            t.pk_index_id != Some(idx.id) && idx.unique && idx.name.eq_ignore_ascii_case(&uname)
        });
        let include = index.map_or(String::new(), |idx| include_clause(&idx.include_columns));
        let nulls = match index {
            Some(idx) if idx.nulls_not_distinct => "NULLS NOT DISTINCT ",
            _ => "",
        };
        let deferrable = index.is_some_and(|idx| idx.deferrable);
        let initially_deferred = index.is_some_and(|idx| idx.initially_deferred);
        let defer = deferrability_clause(deferrable, initially_deferred);
        let def = format!("UNIQUE {nulls}{}{include}{defer}", column_list(t, ucols));
        out.push(ResolvedConstraint {
            condeferrable: deferrable,
            condeferred: initially_deferred,
            conindid: index.map_or(0, |idx| sec_index_oid(t.id, idx.id)),
            conkey: attnums(ucols),
            ..new(uname, "u", def)
        });
    }

    for fk in &t.foreign_keys {
        let parent = find(&fk.ref_schema, &fk.ref_table)?;
        let parent = parent.as_deref();
        let key = parent.map_or(Vec::new(), |rt| referenced_positions(fk, rt));
        let mut def = format!(
            "FOREIGN KEY {} REFERENCES {}{}",
            column_list(t, &fk.columns),
            relation_name(Some(&fk.ref_schema), &fk.ref_table),
            match parent {
                Some(rt) => column_list(rt, &key),
                None => format!("({})", quoted_list(&fk.ref_columns)),
            }
        );
        if let Some(u) = fk_action_sql(fk.on_update) {
            def.push_str(&format!(" ON UPDATE {u}"));
        }
        if let Some(d) = fk_action_sql(fk.on_delete) {
            def.push_str(&format!(" ON DELETE {d}"));
            if !fk.on_delete_columns.is_empty() {
                def.push_str(&format!(" {}", column_list(t, &fk.on_delete_columns)));
            }
        }
        def.push_str(deferrability_clause(fk.deferrable, fk.initially_deferred));
        if !fk.validated {
            def.push_str(" NOT VALID");
        }
        let index = parent.and_then(|rt| referenced_index(rt, &key));
        out.push(ResolvedConstraint {
            condeferrable: fk.deferrable,
            condeferred: fk.initially_deferred,
            convalidated: fk.validated,
            conindid: index.map_or(0, |index| index.oid),
            confrelid: parent.map_or(0, |rt| table_oid(rt.id)),
            confupdtype: fk_action_code(fk.on_update).into(),
            confdeltype: fk_action_code(fk.on_delete).into(),
            confmatchtype: "s".into(),
            conkey: attnums(&fk.columns),
            confkey: attnums(&key),
            confdelsetcols: attnums(&fk.on_delete_columns),
            ..new(fk.constraint_name(&t.name), "f", def)
        });
    }

    for (ci, chk) in t.check_constraints.iter().enumerate() {
        let expr_sql = format_expr_sql(chk);
        let mut used = BTreeSet::new();
        collect_column_names(chk, &mut used);
        let mut columns: Vec<usize> = used.iter().filter_map(|c| t.col_index(c)).collect();
        columns.sort_unstable();
        let validated = t.check_is_validated(ci);
        let def = if validated {
            format!("CHECK ({expr_sql})")
        } else {
            format!("CHECK ({expr_sql}) NOT VALID")
        };
        out.push(ResolvedConstraint {
            convalidated: validated,
            conkey: attnums(&columns),
            conbin: Some(expr_sql),
            ..new(t.check_constraint_name(ci), "c", def)
        });
    }

    for (oid, c) in (first_oid..).zip(&mut out) {
        c.oid = oid;
    }
    Ok(out)
}

/// What `pg_get_expr` gives for the default or the generation expression of a column.
pub(crate) fn col_default_sql(t: &TableSchema, position: usize) -> Option<String> {
    let c = &t.columns[position];
    if c.identity.is_some() || (c.generated_expr.is_none() && !has_default(c)) {
        return None;
    }
    if c.auto_increment {
        let sequence = SequenceSchema::implicit(t, position).qualified_name();
        return Some(format!("nextval({})", regclass_literal(&sequence)));
    }
    let expr = c.default_expr.as_ref().or(c.generated_expr.as_ref())?;
    Some(format_expr_sql(&shown_expr(expr, c)))
}

/// The default or the generation expression of a column in the form that is shown.
pub(crate) fn shown_expr(expr: &Expr, c: &ColumnDef) -> Expr {
    let mut expr = expr.clone();
    // Older versions have stored the names of sequences with a cast.
    for_each_sequence_name(&mut expr, &mut |_| ());
    show_types(&mut expr, c);
    expr
}

/// The last value of a sequence that is part of a commit.
fn stored_last_value<V: KvView + ?Sized>(view: &V, seq: &SequenceSchema) -> SqlResult<Value> {
    let raw = view.kv_get(&seq.state_key())?;
    let state = raw.and_then(|raw| SequenceState::decode(&raw));
    let state = state.unwrap_or(seq.initial_state());
    Ok(match state.is_called {
        true => Value::Int64(state.last),
        false => Value::Null,
    })
}

/// Schema and name of a table, for the filter of a catalog table with these columns.
fn schema_and_name(t: &TableHead, _row: usize, column: usize) -> Value {
    Value::Text(if column == 0 { &t.schema } else { &t.name }.clone())
}

pub(crate) fn resolve_virtual_table(
    reader: &CatalogReader<'_>,
    schema: Option<&str>,
    name: &str,
    active_database: &str,
) -> SqlResult<Option<VirtualTable>> {
    let view = reader.view;
    let lower = name.to_ascii_lowercase();
    let sch = schema.map(|s| s.to_ascii_lowercase());

    // information_schema.*
    if sch.as_deref() == Some("information_schema") {
        match lower.as_str() {
            "tables" => {
                let cols = vec![
                    col("table_catalog", DataType::Text),
                    col("table_schema", DataType::Text),
                    col("table_name", DataType::Text),
                    col("table_type", DataType::Text),
                    col("is_insertable_into", DataType::Text),
                    col("is_typed", DataType::Text),
                ];
                let mut filter = reader.filter(&cols, &["table_schema", "table_name"]);
                let mut rows: Vec<Vec<Value>> = (reader.heads()?.iter())
                    .filter(|t| !t.is_matview())
                    .filter(|t| filter.may_pass(|column| schema_and_name(t, 0, column)))
                    .map(|t| {
                        vec![
                            Value::Text(active_database.to_string()),
                            Value::Text(t.schema.clone()),
                            Value::Text(t.name.clone()),
                            Value::Text("BASE TABLE".into()),
                            Value::Text("YES".into()),
                            Value::Text("NO".into()),
                        ]
                    })
                    .collect();
                for v in reader.views()? {
                    rows.push(vec![
                        Value::Text(active_database.to_string()),
                        Value::Text(v.schema.clone()),
                        Value::Text(v.name.clone()),
                        Value::Text("VIEW".into()),
                        Value::Text("NO".into()),
                        Value::Text("NO".into()),
                    ]);
                }
                return Ok(Some(VirtualTable {
                    columns: cols,
                    rows,
                }));
            }
            "views" => {
                let cols = vec![
                    col("table_catalog", DataType::Text),
                    col("table_schema", DataType::Text),
                    col("table_name", DataType::Text),
                    col("view_definition", DataType::Text),
                    col("check_option", DataType::Text),
                    col("is_updatable", DataType::Text),
                    col("is_insertable_into", DataType::Text),
                ];
                let rows = (reader.views()?.iter())
                    .map(|v| {
                        vec![
                            Value::Text(active_database.to_string()),
                            Value::Text(v.schema.clone()),
                            Value::Text(v.name.clone()),
                            Value::Text(format_view_sql(&v.query)),
                            Value::Text("NONE".into()),
                            Value::Text("NO".into()),
                            Value::Text("NO".into()),
                        ]
                    })
                    .collect();
                return Ok(Some(VirtualTable {
                    columns: cols,
                    rows,
                }));
            }
            "columns" => {
                let cols = vec![
                    col("table_catalog", DataType::Text),
                    col("table_schema", DataType::Text),
                    col("table_name", DataType::Text),
                    col("column_name", DataType::Text),
                    col("ordinal_position", DataType::Int4),
                    col("column_default", DataType::Text),
                    col("is_nullable", DataType::Text),
                    col("data_type", DataType::Text),
                    col("character_maximum_length", DataType::Int4),
                    col("character_octet_length", DataType::Int4),
                    col("numeric_precision", DataType::Int4),
                    col("numeric_precision_radix", DataType::Int4),
                    col("numeric_scale", DataType::Int4),
                    col("datetime_precision", DataType::Int4),
                    col("udt_catalog", DataType::Text),
                    col("udt_schema", DataType::Text),
                    col("udt_name", DataType::Text),
                    col("is_identity", DataType::Text),
                    col("identity_generation", DataType::Text),
                    col("identity_start", DataType::Text),
                    col("identity_increment", DataType::Text),
                    col("identity_maximum", DataType::Text),
                    col("identity_minimum", DataType::Text),
                    col("identity_cycle", DataType::Text),
                    col("is_generated", DataType::Text),
                    col("generation_expression", DataType::Text),
                    col("is_updatable", DataType::Text),
                ];
                let enums = list_enums(view)?;
                let filter = reader.filter(&cols, &["table_schema", "table_name"]);
                let value = |_, schema: &str, name: &str, column| {
                    Value::Text(if column == 0 { schema } else { name }.into())
                };
                let mut rows = Vec::new();
                for relation in relations_with_columns(reader, filter, value)? {
                    let table = relation.table.as_deref();
                    if table.is_some_and(TableSchema::is_matview) {
                        continue;
                    }
                    let columns = relation.columns();
                    let sequences = match columns.iter().any(|c| c.identity.is_some()) {
                        true => reader.sequences()?,
                        false => &[],
                    };
                    for (i, c) in columns.iter().enumerate() {
                        let sql = table.and_then(|t| col_default_sql(t, i));
                        let sql = sql.map_or(Value::Null, Value::Text);
                        let is_owned = |s: &&SequenceSchema| {
                            (s.owner.as_ref()).is_some_and(|(id, name)| {
                                table.is_some_and(|t| t.id == *id)
                                    && c.name.eq_ignore_ascii_case(name)
                            })
                        };
                        let sequence = (c.identity).and_then(|_| sequences.iter().find(is_owned));
                        let identity = |f: fn(&SequenceSchema) -> String| {
                            sequence.map_or(Value::Null, |s| Value::Text(f(s)))
                        };
                        let (default, generated) = match c.generated_expr {
                            Some(_) => (Value::Null, sql),
                            None => (sql, Value::Null),
                        };
                        let (prec, radix, scale) = match c.data_type {
                            DataType::Int2 => (Some(16), Some(2), Some(0)),
                            DataType::Int4 => (Some(32), Some(2), Some(0)),
                            DataType::Int8 => (Some(64), Some(2), Some(0)),
                            DataType::Float4 => (Some(24), Some(2), None),
                            DataType::Float8 => (Some(53), Some(2), None),
                            DataType::Numeric => {
                                let prec = c.numeric_precision;
                                let scale = c.numeric_scale.or(prec.map(|_| 0));
                                (prec, Some(10), scale)
                            }
                            _ => (None, None, None),
                        };
                        let [num_prec, num_radix, num_scale] = [prec, radix, scale]
                            .map(|n| n.map_or(Value::Null, |n| Value::Int64(i64::from(n))));
                        let dt_prec = match c.data_type {
                            DataType::Time
                            | DataType::Timetz
                            | DataType::Timestamp
                            | DataType::Timestamptz
                            | DataType::Interval => Value::Int64(6),
                            DataType::Date => Value::Int64(0),
                            _ => Value::Null,
                        };
                        let matched_enum = enum_of_column(c, &enums).map(|i| &enums[i]);
                        let is_array = matches!(c.data_type, DataType::Array(_));
                        // Like PostgreSQL, for the text itself but not for arrays.
                        let length = match (&c.data_type, matched_enum) {
                            (DataType::Text, None) => c.char_max_length,
                            _ => None,
                        };
                        let octets = match (&c.data_type, matched_enum, length) {
                            (DataType::Text, None, Some(n)) => Value::Int64(i64::from(n) * 4),
                            (DataType::Text, None, None) => Value::Int64(1 << 30),
                            _ => Value::Null,
                        };
                        let built_in = || match (column_type(c, &enums, &[]).0, &c.data_type) {
                            (1043, _) => ("character varying".to_string(), "varchar".to_string()),
                            (1015, _) => ("ARRAY".into(), "_varchar".into()),
                            (_, DataType::Array(_)) => ("ARRAY".into(), c.data_type.pg_name()),
                            (_, ty @ (DataType::Spatial(_) | DataType::Composite(_))) => {
                                ("USER-DEFINED".into(), ty.pg_name())
                            }
                            (_, ty) => (ty.pg_display_name(), ty.pg_name()),
                        };
                        let (info_data_type, udt_schema, udt_name) = match matched_enum {
                            Some(e) if is_array => {
                                ("ARRAY".into(), e.schema.clone(), format!("_{}", e.name))
                            }
                            Some(e) => ("USER-DEFINED".into(), e.schema.clone(), e.name.clone()),
                            None => {
                                let (data_type, udt_name) = built_in();
                                (data_type, type_schema(&c.data_type).into(), udt_name)
                            }
                        };
                        rows.push(vec![
                            Value::Text(active_database.to_string()),
                            Value::Text(relation.schema.clone()),
                            Value::Text(relation.name.clone()),
                            Value::Text(c.name.clone()),
                            Value::Int64((i + 1) as i64),
                            default,
                            Value::Text(if c.nullable { "YES" } else { "NO" }.into()),
                            Value::Text(info_data_type),
                            length.map_or(Value::Null, |n| Value::Int64(n.into())),
                            octets,
                            num_prec,
                            num_radix,
                            num_scale,
                            dt_prec,
                            Value::Text(active_database.to_string()),
                            Value::Text(udt_schema),
                            Value::Text(udt_name),
                            Value::Text(if sequence.is_some() { "YES" } else { "NO" }.into()),
                            c.identity.map_or(Value::Null, |i| {
                                let text = match i {
                                    Identity::Always => "ALWAYS",
                                    Identity::ByDefault => "BY DEFAULT",
                                };
                                Value::Text(text.into())
                            }),
                            identity(|s| s.start.to_string()),
                            identity(|s| s.increment.to_string()),
                            identity(|s| s.max_value.to_string()),
                            identity(|s| s.min_value.to_string()),
                            Value::Text(match sequence {
                                Some(s) if s.cycle => "YES".into(),
                                _ => "NO".into(),
                            }),
                            Value::Text(
                                if generated.is_null() {
                                    "NEVER"
                                } else {
                                    "ALWAYS"
                                }
                                .into(),
                            ),
                            generated,
                            Value::Text(if table.is_some() { "YES" } else { "NO" }.into()),
                        ]);
                    }
                }
                return Ok(Some(VirtualTable {
                    columns: cols,
                    rows,
                }));
            }
            "schemata" => {
                let cols = vec![
                    col("catalog_name", DataType::Text),
                    col("schema_name", DataType::Text),
                    col("schema_owner", DataType::Text),
                ];
                let mut rows = vec![
                    vec![
                        Value::Text(active_database.to_string()),
                        Value::Text("public".into()),
                        Value::Text("postgres".into()),
                    ],
                    vec![
                        Value::Text(active_database.to_string()),
                        Value::Text("pg_catalog".into()),
                        Value::Text("postgres".into()),
                    ],
                    vec![
                        Value::Text(active_database.to_string()),
                        Value::Text("information_schema".into()),
                        Value::Text("postgres".into()),
                    ],
                ];
                for sm in list_schemas(view)? {
                    if !sm.name.eq_ignore_ascii_case("public") {
                        rows.push(vec![
                            Value::Text(active_database.to_string()),
                            Value::Text(sm.name),
                            Value::Text("postgres".into()),
                        ]);
                    }
                }
                return Ok(Some(VirtualTable {
                    columns: cols,
                    rows,
                }));
            }
            "table_constraints" => {
                let cols = vec![
                    col("constraint_catalog", DataType::Text),
                    col("constraint_schema", DataType::Text),
                    col("constraint_name", DataType::Text),
                    col("table_catalog", DataType::Text),
                    col("table_schema", DataType::Text),
                    col("table_name", DataType::Text),
                    col("constraint_type", DataType::Text),
                    col("is_deferrable", DataType::Text),
                    col("initially_deferred", DataType::Text),
                    col("enforced", DataType::Text),
                ];
                let filter = reader.filter(&cols, &["table_schema", "table_name"]);
                let mut rows = Vec::new();
                for t in &reader.tables(filter, |_| 1, schema_and_name)? {
                    let primary = (!t.primary_key.is_empty()).then(|| {
                        (
                            t.primary_key_constraint_name(),
                            "PRIMARY KEY",
                            t.pk_deferrable,
                            t.pk_initially_deferred,
                        )
                    });
                    let unique = (0..t.unique_constraints.len()).map(|i| {
                        let uname = t.unique_constraint_name(i);
                        let idx = (t.indexes.iter()).find(|idx| {
                            t.pk_index_id != Some(idx.id)
                                && idx.unique
                                && idx.name.eq_ignore_ascii_case(&uname)
                        });
                        (
                            uname,
                            "UNIQUE",
                            idx.is_some_and(|i| i.deferrable),
                            idx.is_some_and(|i| i.initially_deferred),
                        )
                    });
                    let foreign = (t.foreign_keys.iter()).map(|fk| {
                        (
                            fk.constraint_name(&t.name),
                            "FOREIGN KEY",
                            fk.deferrable,
                            fk.initially_deferred,
                        )
                    });
                    let checks = (0..t.check_constraints.len())
                        .map(|i| (t.check_constraint_name(i), "CHECK", false, false));
                    let all = (primary.into_iter())
                        .chain(unique)
                        .chain(foreign)
                        .chain(checks);
                    rows.extend(all.map(|(name, kind, deferrable, initially_deferred)| {
                        let row = [
                            active_database,
                            &t.schema,
                            &name,
                            active_database,
                            &t.schema,
                            &t.name,
                            kind,
                            if deferrable { "YES" } else { "NO" },
                            if initially_deferred { "YES" } else { "NO" },
                            "YES",
                        ];
                        row.map(|v| Value::Text(v.to_string())).to_vec()
                    }));
                }
                return Ok(Some(VirtualTable {
                    columns: cols,
                    rows,
                }));
            }
            "key_column_usage" => {
                let cols = vec![
                    col("constraint_catalog", DataType::Text),
                    col("constraint_schema", DataType::Text),
                    col("constraint_name", DataType::Text),
                    col("table_catalog", DataType::Text),
                    col("table_schema", DataType::Text),
                    col("table_name", DataType::Text),
                    col("column_name", DataType::Text),
                    col("ordinal_position", DataType::Int4),
                    col("position_in_unique_constraint", DataType::Int4),
                ];
                let find = |fk: &ForeignKeyConstraint| {
                    let name = &fk.ref_table;
                    reader.catalog.table_named(view, &fk.ref_schema, name)
                };
                let filter = reader.filter(&cols, &["table_schema", "table_name"]);
                let mut rows = Vec::new();
                for t in &reader.tables(filter, |_| 1, schema_and_name)? {
                    let mut add = |name: &str, key: &[usize], positions: &[Value]| {
                        for (i, c) in key.iter().enumerate() {
                            let Some(c) = t.columns.get(*c) else { continue };
                            rows.push(vec![
                                Value::Text(active_database.to_string()),
                                Value::Text(t.schema.clone()),
                                Value::Text(name.to_string()),
                                Value::Text(active_database.to_string()),
                                Value::Text(t.schema.clone()),
                                Value::Text(t.name.clone()),
                                Value::Text(c.name.clone()),
                                Value::Int64(i as i64 + 1),
                                positions.get(i).cloned().unwrap_or(Value::Null),
                            ]);
                        }
                    };
                    add(&t.primary_key_constraint_name(), &t.primary_key, &[]);
                    for (i, key) in t.unique_constraints.iter().enumerate() {
                        add(&t.unique_constraint_name(i), key, &[]);
                    }
                    for fk in &t.foreign_keys {
                        let parent = find(fk)?;
                        let positions = parent.as_deref().map_or(Vec::new(), |rt| {
                            let key = referenced_positions(fk, rt);
                            let index = referenced_index(rt, &key);
                            let order = index.map_or(key.clone(), |i| i.columns);
                            let position = |c: &usize| order.iter().position(|o| o == c);
                            (key.iter())
                                .map(|c| {
                                    position(c).map_or(Value::Null, |i| Value::Int64(i as i64 + 1))
                                })
                                .collect()
                        });
                        add(&fk.constraint_name(&t.name), &fk.columns, &positions);
                    }
                }
                return Ok(Some(VirtualTable {
                    columns: cols,
                    rows,
                }));
            }
            "constraint_column_usage" => {
                let cols = vec![
                    col("table_catalog", DataType::Text),
                    col("table_schema", DataType::Text),
                    col("table_name", DataType::Text),
                    col("column_name", DataType::Text),
                    col("constraint_catalog", DataType::Text),
                    col("constraint_schema", DataType::Text),
                    col("constraint_name", DataType::Text),
                ];
                let mut rows = Vec::new();
                for t in &reader.all_tables()? {
                    for &ci in &t.primary_key {
                        if let Some(c) = t.columns.get(ci) {
                            rows.push(vec![
                                Value::Text(active_database.to_string()),
                                Value::Text(t.schema.clone()),
                                Value::Text(t.name.clone()),
                                Value::Text(c.name.clone()),
                                Value::Text(active_database.to_string()),
                                Value::Text(t.schema.clone()),
                                Value::Text(t.primary_key_constraint_name()),
                            ]);
                        }
                    }
                    for (ui, ucols) in t.unique_constraints.iter().enumerate() {
                        let uname = t.unique_constraint_name(ui);
                        for &ci in ucols {
                            if let Some(c) = t.columns.get(ci) {
                                rows.push(vec![
                                    Value::Text(active_database.to_string()),
                                    Value::Text(t.schema.clone()),
                                    Value::Text(t.name.clone()),
                                    Value::Text(c.name.clone()),
                                    Value::Text(active_database.to_string()),
                                    Value::Text(t.schema.clone()),
                                    Value::Text(uname.clone()),
                                ]);
                            }
                        }
                    }
                    for fk in &t.foreign_keys {
                        let fk_name = fk.constraint_name(&t.name);
                        let ref_schema = if fk.ref_schema.is_empty() {
                            t.schema.clone()
                        } else {
                            fk.ref_schema.clone()
                        };
                        let ref_cols: Vec<String> = if fk.ref_columns.is_empty() {
                            (reader
                                .catalog
                                .table_named(view, &ref_schema, &fk.ref_table)?)
                            .map(|rt| {
                                rt.primary_key
                                    .iter()
                                    .filter_map(|&ci| rt.columns.get(ci).map(|c| c.name.clone()))
                                    .collect()
                            })
                            .unwrap_or_default()
                        } else {
                            fk.ref_columns.clone()
                        };
                        for ref_col in &ref_cols {
                            rows.push(vec![
                                Value::Text(active_database.to_string()),
                                Value::Text(ref_schema.clone()),
                                Value::Text(fk.ref_table.clone()),
                                Value::Text(ref_col.clone()),
                                Value::Text(active_database.to_string()),
                                Value::Text(t.schema.clone()),
                                Value::Text(fk_name.clone()),
                            ]);
                        }
                    }
                }
                return Ok(Some(VirtualTable {
                    columns: cols,
                    rows,
                }));
            }
            "referential_constraints" => {
                let cols = vec![
                    col("constraint_catalog", DataType::Text),
                    col("constraint_schema", DataType::Text),
                    col("constraint_name", DataType::Text),
                    col("unique_constraint_schema", DataType::Text),
                    col("unique_constraint_name", DataType::Text),
                    col("update_rule", DataType::Text),
                    col("delete_rule", DataType::Text),
                ];
                let mut rows = Vec::new();
                for t in &reader.all_tables()? {
                    for fk in &t.foreign_keys {
                        let parent =
                            (reader.catalog).table_named(view, &fk.ref_schema, &fk.ref_table)?;
                        let index = (parent.as_deref())
                            .and_then(|rt| referenced_index(rt, &referenced_positions(fk, rt)));
                        let fk_name = fk.constraint_name(&t.name);
                        rows.push(vec![
                            Value::Text(active_database.to_string()),
                            Value::Text(t.schema.clone()),
                            Value::Text(fk_name),
                            Value::Text(fk.ref_schema.clone()),
                            index.map_or(Value::Null, |i| Value::Text(i.name)),
                            Value::Text(fk_action_sql(fk.on_update).unwrap_or("NO ACTION").into()),
                            Value::Text(fk_action_sql(fk.on_delete).unwrap_or("NO ACTION").into()),
                        ]);
                    }
                }
                return Ok(Some(VirtualTable {
                    columns: cols,
                    rows,
                }));
            }
            "check_constraints" => {
                let cols = vec![
                    col("constraint_catalog", DataType::Text),
                    col("constraint_schema", DataType::Text),
                    col("constraint_name", DataType::Text),
                    col("check_clause", DataType::Text),
                ];
                let mut rows = Vec::new();
                for t in &reader.all_tables()? {
                    for (ci, chk) in t.check_constraints.iter().enumerate() {
                        rows.push(vec![
                            Value::Text(active_database.to_string()),
                            Value::Text(t.schema.clone()),
                            Value::Text(t.check_constraint_name(ci)),
                            Value::Text(format_expr_sql(chk)),
                        ]);
                    }
                }
                return Ok(Some(VirtualTable {
                    columns: cols,
                    rows,
                }));
            }
            "domains" => {
                let cols = vec![
                    col("domain_catalog", DataType::Text),
                    col("domain_schema", DataType::Text),
                    col("domain_name", DataType::Text),
                    col("data_type", DataType::Text),
                    col("character_maximum_length", DataType::Int4),
                    col("character_octet_length", DataType::Int4),
                    col("character_set_catalog", DataType::Text),
                    col("character_set_schema", DataType::Text),
                    col("character_set_name", DataType::Text),
                    col("collation_catalog", DataType::Text),
                    col("collation_schema", DataType::Text),
                    col("collation_name", DataType::Text),
                    col("numeric_precision", DataType::Int4),
                    col("numeric_precision_radix", DataType::Int4),
                    col("numeric_scale", DataType::Int4),
                    col("datetime_precision", DataType::Int4),
                    col("interval_type", DataType::Text),
                    col("interval_precision", DataType::Int4),
                    col("domain_default", DataType::Text),
                    col("udt_catalog", DataType::Text),
                    col("udt_schema", DataType::Text),
                    col("udt_name", DataType::Text),
                    col("scope_catalog", DataType::Text),
                    col("scope_schema", DataType::Text),
                    col("scope_name", DataType::Text),
                    col("maximum_cardinality", DataType::Int4),
                    col("dtd_identifier", DataType::Text),
                ];
                let rows = list_domains(view)?
                    .into_iter()
                    .map(|d| {
                        let (data_type, udt_name) = match (&d.base_type, d.char_max_length) {
                            (DataType::Text, Some(_)) => {
                                ("character varying".to_string(), "varchar".to_string())
                            }
                            (DataType::Array(_), _) => ("ARRAY".into(), d.base_type.pg_name()),
                            (ty @ (DataType::Spatial(_) | DataType::Composite(_)), _) => {
                                ("USER-DEFINED".into(), ty.pg_name())
                            }
                            (ty, _) => (ty.pg_display_name(), ty.pg_name()),
                        };
                        let char_max = match d.base_type {
                            DataType::Text => d.char_max_length.map(|n| Value::Int64(n.into())),
                            _ => None,
                        }
                        .unwrap_or(Value::Null);
                        let char_octet = match (&d.base_type, d.char_max_length) {
                            (DataType::Text, Some(n)) => Value::Int64(i64::from(n) * 4),
                            (DataType::Text, None) => Value::Int64(1 << 30),
                            _ => Value::Null,
                        };
                        let (num_prec, num_radix, num_scale) = match d.base_type {
                            DataType::Int2 => (Value::Int64(16), Value::Int64(2), Value::Int64(0)),
                            DataType::Int4 => (Value::Int64(32), Value::Int64(2), Value::Int64(0)),
                            DataType::Int8 => (Value::Int64(64), Value::Int64(2), Value::Int64(0)),
                            DataType::Float4 => (Value::Int64(24), Value::Int64(2), Value::Null),
                            DataType::Float8 => (Value::Int64(53), Value::Int64(2), Value::Null),
                            DataType::Numeric => (
                                d.numeric_precision
                                    .map_or(Value::Null, |p| Value::Int64(p.into())),
                                Value::Int64(10),
                                d.numeric_scale
                                    .map_or(Value::Null, |s| Value::Int64(s.into())),
                            ),
                            _ => (Value::Null, Value::Null, Value::Null),
                        };
                        let dt_prec = match d.base_type {
                            DataType::Timestamp
                            | DataType::Timestamptz
                            | DataType::Time
                            | DataType::Timetz => Value::Int64(6),
                            DataType::Date => Value::Int64(0),
                            _ => Value::Null,
                        };
                        let default = d
                            .default_expr
                            .as_ref()
                            .map_or(Value::Null, |e| Value::Text(format_expr_sql(e)));
                        vec![
                            Value::Text(active_database.to_string()),
                            Value::Text(d.schema),
                            Value::Text(d.name),
                            Value::Text(data_type),
                            char_max,
                            char_octet,
                            Value::Null,
                            Value::Null,
                            Value::Null,
                            Value::Null,
                            Value::Null,
                            Value::Null,
                            num_prec,
                            num_radix,
                            num_scale,
                            dt_prec,
                            Value::Null,
                            Value::Null,
                            default,
                            Value::Text(active_database.to_string()),
                            Value::Text(type_schema(&d.base_type).into()),
                            Value::Text(udt_name),
                            Value::Null,
                            Value::Null,
                            Value::Null,
                            Value::Null,
                            Value::Text("1".into()),
                        ]
                    })
                    .collect();
                return Ok(Some(VirtualTable {
                    columns: cols,
                    rows,
                }));
            }
            "domain_constraints" => {
                let cols = vec![
                    col("constraint_catalog", DataType::Text),
                    col("constraint_schema", DataType::Text),
                    col("constraint_name", DataType::Text),
                    col("domain_catalog", DataType::Text),
                    col("domain_schema", DataType::Text),
                    col("domain_name", DataType::Text),
                    col("is_deferrable", DataType::Text),
                    col("initially_deferred", DataType::Text),
                ];
                let mut rows = Vec::new();
                for d in list_domains(view)? {
                    for c in d.constraints {
                        rows.push(vec![
                            Value::Text(active_database.to_string()),
                            Value::Text(d.schema.clone()),
                            Value::Text(c.name),
                            Value::Text(active_database.to_string()),
                            Value::Text(d.schema.clone()),
                            Value::Text(d.name.clone()),
                            Value::Text("NO".into()),
                            Value::Text("NO".into()),
                        ]);
                    }
                }
                return Ok(Some(VirtualTable {
                    columns: cols,
                    rows,
                }));
            }
            "sequences" => {
                let cols = vec![
                    col("sequence_catalog", DataType::Text),
                    col("sequence_schema", DataType::Text),
                    col("sequence_name", DataType::Text),
                    col("data_type", DataType::Text),
                    col("numeric_precision", DataType::Int4),
                    col("numeric_precision_radix", DataType::Int4),
                    col("numeric_scale", DataType::Int4),
                    col("start_value", DataType::Text),
                    col("minimum_value", DataType::Text),
                    col("maximum_value", DataType::Text),
                    col("increment", DataType::Text),
                    col("cycle_option", DataType::Text),
                ];
                let rows = (reader.sequences()?.iter())
                    .map(|seq| {
                        let precision = match seq.data_type {
                            DataType::Int2 => 16,
                            DataType::Int4 => 32,
                            _ => 64,
                        };
                        vec![
                            Value::Text(active_database.to_string()),
                            Value::Text(seq.schema.clone()),
                            Value::Text(seq.name.clone()),
                            Value::Text(seq.data_type.pg_display_name()),
                            Value::Int64(precision),
                            Value::Int64(2),
                            Value::Int64(0),
                            Value::Text(seq.start.to_string()),
                            Value::Text(seq.min_value.to_string()),
                            Value::Text(seq.max_value.to_string()),
                            Value::Text(seq.increment.to_string()),
                            Value::Text(if seq.cycle { "YES" } else { "NO" }.into()),
                        ]
                    })
                    .collect();
                return Ok(Some(VirtualTable {
                    columns: cols,
                    rows,
                }));
            }
            _ => {}
        }
    }

    // pg_catalog.* (also resolvable unqualified like Postgres!)
    if matches!(sch.as_deref(), None | Some("pg_catalog")) && lower.starts_with("pg_") {
        match lower.as_str() {
            "pg_stats" => {
                let cols = vec![
                    col("schemaname", DataType::Text),
                    col("tablename", DataType::Text),
                    col("attname", DataType::Text),
                    col("inherited", DataType::Bool),
                    col("null_frac", DataType::Float4),
                    col("avg_width", DataType::Int4),
                    col("n_distinct", DataType::Float4),
                    col(
                        "most_common_vals",
                        DataType::Array(Box::new(DataType::Text)),
                    ),
                    col(
                        "most_common_freqs",
                        DataType::Array(Box::new(DataType::Float4)),
                    ),
                    col(
                        "histogram_bounds",
                        DataType::Array(Box::new(DataType::Text)),
                    ),
                    col("correlation", DataType::Float4),
                    col(
                        "most_common_elems",
                        DataType::Array(Box::new(DataType::Text)),
                    ),
                    col(
                        "most_common_elem_freqs",
                        DataType::Array(Box::new(DataType::Float4)),
                    ),
                    col(
                        "elem_count_histogram",
                        DataType::Array(Box::new(DataType::Float4)),
                    ),
                ];
                let table_filter = reader.filter(&cols, &["schemaname", "tablename"]);
                let mut col_filter = reader.filter(&cols, &["schemaname", "tablename", "attname"]);
                let mut rows = Vec::new();
                for t in reader.tables(table_filter, |_| 1, |t, _, c| schema_and_name(t, 0, c))? {
                    if !(reader.stats_visible)(&t)? {
                        continue;
                    }
                    let Some(stats) = load_table_stats(view, t.id)? else {
                        continue;
                    };
                    if stats.row_count == 0 {
                        continue;
                    }
                    for cs in &stats.columns {
                        if !t
                            .columns
                            .iter()
                            .any(|c| c.name.eq_ignore_ascii_case(&cs.column_name))
                        {
                            continue;
                        }
                        let pass = col_filter.may_pass(|column| match column {
                            0 => Value::Text(t.schema.clone()),
                            1 => Value::Text(t.name.clone()),
                            _ => Value::Text(cs.column_name.clone()),
                        });
                        if !pass {
                            continue;
                        }
                        let mcv = if cs.most_common_vals.is_empty() {
                            Value::Null
                        } else {
                            Value::Array(
                                cs.most_common_vals
                                    .iter()
                                    .map(|v| Value::Text(v.to_pg_text()))
                                    .collect(),
                            )
                        };
                        let mcf = if cs.most_common_freqs.is_empty() {
                            Value::Null
                        } else {
                            Value::Array(
                                cs.most_common_freqs
                                    .iter()
                                    .map(|&f| Value::Float64(f64::from(f)))
                                    .collect(),
                            )
                        };
                        let hist = if cs.histogram_bounds.is_empty() {
                            Value::Null
                        } else {
                            Value::Array(
                                cs.histogram_bounds
                                    .iter()
                                    .map(|v| Value::Text(v.to_pg_text()))
                                    .collect(),
                            )
                        };
                        let corr = if cs.null_frac >= 1.0 {
                            Value::Null
                        } else {
                            Value::Float64(f64::from(cs.correlation))
                        };
                        rows.push(vec![
                            Value::Text(t.schema.clone()),
                            Value::Text(t.name.clone()),
                            Value::Text(cs.column_name.clone()),
                            Value::Bool(false),
                            Value::Float64(f64::from(cs.null_frac)),
                            Value::Int64(i64::from(cs.avg_width)),
                            Value::Float64(f64::from(cs.n_distinct)),
                            mcv,
                            mcf,
                            hist,
                            corr,
                            Value::Null,
                            Value::Null,
                            Value::Null,
                        ]);
                    }
                }
                return Ok(Some(VirtualTable {
                    columns: cols,
                    rows,
                }));
            }
            "pg_tables" => {
                let cols = vec![
                    col("schemaname", DataType::Text),
                    col("tablename", DataType::Text),
                    col("tableowner", DataType::Text),
                    col("tablespace", DataType::Text),
                    col("hasindexes", DataType::Bool),
                    col("hasrules", DataType::Bool),
                    col("hastriggers", DataType::Bool),
                    col("rowsecurity", DataType::Bool),
                ];
                let mut filter = reader.filter(&cols, &["schemaname", "tablename"]);
                let rows = (reader.heads()?.iter())
                    .filter(|t| !t.is_matview())
                    .filter(|t| filter.may_pass(|column| schema_and_name(t, 0, column)))
                    .map(|t| {
                        vec![
                            Value::Text(t.schema.clone()),
                            Value::Text(t.name.clone()),
                            Value::Text("postgres".into()),
                            Value::Null,
                            Value::Bool(count_indexes(t) > 0),
                            Value::Bool(false),
                            Value::Bool(t.triggers > 0),
                            Value::Bool(false),
                        ]
                    })
                    .collect();
                return Ok(Some(VirtualTable {
                    columns: cols,
                    rows,
                }));
            }
            "pg_namespace" => {
                let cols = vec![
                    col("oid", DataType::Int4),
                    col("nspname", DataType::Text),
                    col("nspowner", DataType::Int4),
                    col("nspacl", DataType::Array(Box::new(DataType::Text))),
                ];
                let mut rows = vec![
                    vec![
                        Value::Int64(11),
                        Value::Text("pg_catalog".into()),
                        Value::Int64(10),
                        Value::Null,
                    ],
                    vec![
                        Value::Int64(2200),
                        Value::Text("public".into()),
                        Value::Int64(10),
                        Value::Null,
                    ],
                    vec![
                        Value::Int64(13000),
                        Value::Text("information_schema".into()),
                        Value::Int64(10),
                        Value::Null,
                    ],
                ];
                for sm in list_schemas(view)? {
                    if !sm.name.eq_ignore_ascii_case("public") {
                        rows.push(vec![
                            Value::Int64(16000 + sm.id as i64),
                            Value::Text(sm.name),
                            Value::Int64(10),
                            Value::Null,
                        ]);
                    }
                }
                return Ok(Some(VirtualTable {
                    columns: cols,
                    rows,
                }));
            }
            "pg_am" => {
                let cols = vec![
                    col("oid", DataType::Int4),
                    col("amname", DataType::Text),
                    col("amhandler", DataType::Text),
                    col("amtype", DataType::Text),
                ];
                let mut rows = vec![
                    vec![
                        Value::Int64(2),
                        Value::Text("heap".into()),
                        Value::Text("-".into()),
                        Value::Text("t".into()),
                    ],
                    vec![
                        Value::Int64(403),
                        Value::Text("btree".into()),
                        Value::Text("-".into()),
                        Value::Text("i".into()),
                    ],
                    vec![
                        Value::Int64(2742),
                        Value::Text("gin".into()),
                        Value::Text("-".into()),
                        Value::Text("i".into()),
                    ],
                    vec![
                        Value::Int64(405),
                        Value::Text("hash".into()),
                        Value::Text("-".into()),
                        Value::Text("i".into()),
                    ],
                    vec![
                        Value::Int64(783),
                        Value::Text("gist".into()),
                        Value::Text("-".into()),
                        Value::Text("i".into()),
                    ],
                    vec![
                        Value::Int64(BRIN_OID),
                        Value::Text("brin".into()),
                        Value::Text("-".into()),
                        Value::Text("i".into()),
                    ],
                ];
                if extension_schema(reader, "rum")?.is_some() {
                    rows.push(vec![
                        Value::Int64(RUM_OID),
                        Value::Text("rum".into()),
                        Value::Text("-".into()),
                        Value::Text("i".into()),
                    ]);
                }
                return Ok(Some(VirtualTable {
                    columns: cols,
                    rows,
                }));
            }
            "pg_class" => {
                let cols = vec![
                    col("oid", DataType::Int4),
                    col("relname", DataType::Text),
                    col("relnamespace", DataType::Int4),
                    col("reltype", DataType::Int4),
                    col("reloftype", DataType::Int4),
                    col("relowner", DataType::Int4),
                    col("relam", DataType::Int4),
                    col("relfilenode", DataType::Int4),
                    col("reltablespace", DataType::Int4),
                    col("relpages", DataType::Int4),
                    col("reltuples", DataType::Float4),
                    col("relallvisible", DataType::Int4),
                    col("reltoastrelid", DataType::Int4),
                    col("relhasindex", DataType::Bool),
                    col("relisshared", DataType::Bool),
                    col("relpersistence", DataType::Text),
                    col("relkind", DataType::Text),
                    col("relnatts", DataType::Int2),
                    col("relchecks", DataType::Int2),
                    col("relhasrules", DataType::Bool),
                    col("relhastriggers", DataType::Bool),
                    col("relhassubclass", DataType::Bool),
                    col("relrowsecurity", DataType::Bool),
                    col("relforcerowsecurity", DataType::Bool),
                    col("relispopulated", DataType::Bool),
                    col("relreplident", DataType::Text),
                    col("relispartition", DataType::Bool),
                    col("relrewrite", DataType::Int4),
                    col("relfrozenxid", DataType::Int4),
                    col("relminmxid", DataType::Int4),
                    col("relacl", DataType::Array(Box::new(DataType::Text))),
                    col("reloptions", DataType::Array(Box::new(DataType::Text))),
                    col("relpartbound", DataType::Text),
                ];
                let known = ["oid", "relname", "relnamespace", "relkind"];
                let mut filter = reader.filter(&cols, &known);
                let mut may_pass = |row: &ClassRow<'_>| {
                    filter.may_pass(|column| match column {
                        0 => Value::Int64(row.oid),
                        1 => Value::Text(row.name.into()),
                        2 => Value::Int64(row.namespace),
                        _ => Value::Text(row.kind.into()),
                    })
                };
                let mut namespaces = HashMap::new();
                let mut namespace_of = |schema: &str| match namespaces.get(schema) {
                    Some(oid) => *oid,
                    None => {
                        let oid = schema_oid(view, schema);
                        namespaces.insert(schema.to_string(), oid);
                        oid
                    }
                };
                let mut rows = Vec::new();
                let heads = reader.heads()?;
                let fk_targets = LazyCell::new(|| -> HashSet<_> {
                    (heads.iter().flat_map(|t| &t.foreign_keys))
                        .map(|fk| table_key(&fk.ref_schema, &fk.ref_table))
                        .collect()
                });
                for t in heads {
                    let namespace = namespace_of(&t.schema);
                    let is_matview = t.is_matview();
                    let is_populated = if is_matview {
                        t.matview_populated
                    } else {
                        true
                    };
                    let row_estimate = LazyCell::new(|| -> SqlResult<f64> {
                        if !is_populated {
                            return Ok(0.0);
                        }
                        match load_table_stats(view, t.id) {
                            Ok(Some(stats)) => Ok(stats.row_count as f64),
                            Err(e) if e.is_needs_offload() => Err(e),
                            _ => Ok(estimate_rows(view, t.id)),
                        }
                    });
                    let eval_estimate = || -> SqlResult<f64> {
                        (*row_estimate).as_ref().copied().map_err(|e| {
                            if e.is_needs_offload() {
                                crate::error::SqlError::needs_offload()
                            } else {
                                crate::error::SqlError::internal(e.to_string())
                            }
                        })
                    };
                    let kind = if is_matview { "m" } else { "r" };
                    let row = ClassRow::new(table_oid(t.id), &t.name, namespace, kind);
                    if may_pass(&row) {
                        let row = ClassRow {
                            row_type: table_oid(t.id),
                            access_method: 2,
                            row_estimate: eval_estimate()?,
                            columns: t.columns.len(),
                            checks: t.check_constraints,
                            has_index: count_indexes(t) > 0,
                            has_triggers: t.triggers > 0
                                || !t.foreign_keys.is_empty()
                                || fk_targets.contains(&table_key(&t.schema, &t.name)),
                            row_security: t.row_security_enabled,
                            force_row_security: t.row_security_forced,
                            is_populated,
                            ..row
                        };
                        rows.push(row.into_row());
                    }
                    for (oid, name, index) in index_names(t) {
                        let row = ClassRow::new(oid, &name, namespace, "i");
                        if may_pass(&row) {
                            let method = index.map_or("btree", |i| i.method_name());
                            let row = ClassRow {
                                access_method: access_method_oid(method),
                                row_estimate: eval_estimate()?,
                                columns: index
                                    .map_or(t.primary_key + t.pk_include, |i| i.all_columns()),
                                ..row
                            };
                            rows.push(row.into_row());
                        }
                    }
                }
                for seq in reader.sequences()? {
                    let namespace = namespace_of(&seq.schema);
                    let row = ClassRow::new(table_oid(seq.id), &seq.name, namespace, "S");
                    if may_pass(&row) {
                        let row = ClassRow {
                            row_estimate: 1.0,
                            columns: 3,
                            ..row
                        };
                        rows.push(row.into_row());
                    }
                }
                for (i, v) in reader.views()?.iter().enumerate() {
                    let namespace = namespace_of(&v.schema);
                    let row = ClassRow::new(view_oid(i), &v.name, namespace, "v");
                    if may_pass(&row) {
                        let row = ClassRow {
                            row_type: view_oid(i),
                            columns: (reader.view_columns)(v).len(),
                            has_triggers: !v.triggers.is_empty(),
                            ..row
                        };
                        rows.push(row.into_row());
                    }
                }
                for t in list_composites(view)? {
                    let (oid, namespace) = (table_oid(t.id), namespace_of(&t.schema));
                    let row = ClassRow::new(oid, &t.name, namespace, "c");
                    if may_pass(&row) {
                        let row = ClassRow {
                            row_type: oid,
                            columns: t.fields.len(),
                            ..row
                        };
                        rows.push(row.into_row());
                    }
                }
                return Ok(Some(VirtualTable {
                    columns: cols,
                    rows,
                }));
            }
            "pg_attribute" => {
                let cols = vec![
                    col("attrelid", DataType::Int4),
                    col("attname", DataType::Text),
                    col("atttypid", DataType::Int4),
                    col("attstattarget", DataType::Int4),
                    col("attlen", DataType::Int2),
                    col("attnum", DataType::Int2),
                    col("attndims", DataType::Int4),
                    col("atttypmod", DataType::Int4),
                    col("attnotnull", DataType::Bool),
                    col("atthasdef", DataType::Bool),
                    col("atthasmissing", DataType::Bool),
                    col("attidentity", DataType::Text),
                    col("attgenerated", DataType::Text),
                    col("attisdropped", DataType::Bool),
                    col("attislocal", DataType::Bool),
                    col("attinhcount", DataType::Int4),
                    col("attcollation", DataType::Int4),
                    col("attstorage", DataType::Text),
                    col("attcompression", DataType::Text),
                    col("attacl", DataType::Array(Box::new(DataType::Text))),
                    col("attoptions", DataType::Array(Box::new(DataType::Text))),
                ];
                let enums = list_enums(view)?;
                let domains = list_domains(view)?;
                let mut rows = Vec::new();
                let of_composites = composites_with_fields(
                    &list_composites(view)?,
                    reader.filter(&cols, &["attrelid"]),
                );
                let filter = reader.filter(&cols, &["attrelid"]);
                let relations =
                    relations_with_columns(reader, filter, |oid, _, _, _| Value::Int64(oid))?;
                for relation in relations.into_iter().chain(of_composites) {
                    for (i, c) in relation.columns().iter().enumerate() {
                        let (typid, typmod) = column_type(c, &enums, &domains);
                        let is_enum = enum_of_column(c, &enums).is_some();
                        let ndims = if matches!(c.data_type, DataType::Array(_)) {
                            1
                        } else {
                            0
                        };
                        // Enum types are stored as text, but are not text.
                        let is_text = !is_enum
                            && match &c.data_type {
                                DataType::Array(item) => **item == DataType::Text,
                                ty => *ty == DataType::Text,
                            };
                        let collation = if is_text { 100 } else { 0 };
                        let size = match is_enum && ndims == 0 {
                            true => 4,
                            false => c.data_type.pg_type_size(),
                        };
                        let storage = if size < 0 { "x" } else { "p" };
                        rows.push(vec![
                            Value::Int64(relation.oid),
                            Value::Text(c.name.clone()),
                            Value::Int64(typid),
                            Value::Int64(-1),
                            Value::Int64(size.into()),
                            Value::Int64((i + 1) as i64),
                            Value::Int64(ndims),
                            Value::Int64(typmod),
                            Value::Bool(!c.nullable),
                            Value::Bool(
                                (has_default(c) && c.identity.is_none())
                                    || c.generated_expr.is_some()
                                    || c.auto_increment,
                            ),
                            Value::Bool(false),
                            Value::Text(match c.identity {
                                Some(Identity::Always) => "a".into(),
                                Some(Identity::ByDefault) => "d".into(),
                                None => String::new(),
                            }),
                            Value::Text(if c.generated_expr.is_some() { "s" } else { "" }.into()),
                            Value::Bool(false),
                            Value::Bool(true),
                            Value::Int64(0),
                            Value::Int64(collation),
                            Value::Text(storage.into()),
                            Value::Text(String::new()),
                            Value::Null,
                            Value::Null,
                        ]);
                    }
                }
                return Ok(Some(VirtualTable {
                    columns: cols,
                    rows,
                }));
            }
            "pg_attrdef" => {
                let cols = vec![
                    col("oid", DataType::Int4),
                    col("adrelid", DataType::Int4),
                    col("adnum", DataType::Int2),
                    col("adbin", DataType::Text),
                ];
                // The oids are counted, which takes all tables.
                let uses_oid = reader.uses("oid");
                let known: &[&str] = if uses_oid { &[] } else { &["adrelid"] };
                let filter = reader.filter(&cols, known);
                let mut rows = Vec::new();
                let mut oid = 70000i64;
                for t in &reader.tables(filter, |_| 1, |t, _, _| Value::Int64(table_oid(t.id)))? {
                    let toid = table_oid(t.id);
                    for i in 0..t.columns.len() {
                        if let Some(def_sql) = col_default_sql(t, i) {
                            rows.push(vec![
                                if uses_oid {
                                    Value::Int64(oid)
                                } else {
                                    Value::NotLoaded {
                                        table_id: 0,
                                        column: 0,
                                    }
                                },
                                Value::Int64(toid),
                                Value::Int64((i + 1) as i64),
                                Value::Text(def_sql),
                            ]);
                            oid += 1;
                        }
                    }
                }
                return Ok(Some(VirtualTable {
                    columns: cols,
                    rows,
                }));
            }
            "pg_index" => {
                let cols = vec![
                    col("indexrelid", DataType::Int4),
                    col("indrelid", DataType::Int4),
                    col("indnatts", DataType::Int2),
                    col("indnkeyatts", DataType::Int2),
                    col("indisunique", DataType::Bool),
                    col("indnullsnotdistinct", DataType::Bool),
                    col("indisprimary", DataType::Bool),
                    col("indisexclusion", DataType::Bool),
                    col("indimmediate", DataType::Bool),
                    col("indisclustered", DataType::Bool),
                    col("indisvalid", DataType::Bool),
                    col("indcheckxmin", DataType::Bool),
                    col("indisready", DataType::Bool),
                    col("indislive", DataType::Bool),
                    col("indisreplident", DataType::Bool),
                    col("indkey", DataType::Array(Box::new(DataType::Int2))),
                    col("indcollation", DataType::Array(Box::new(DataType::Int4))),
                    col("indclass", DataType::Array(Box::new(DataType::Int4))),
                    col("indoption", DataType::Array(Box::new(DataType::Int2))),
                    col("indexprs", DataType::Text),
                    col("indpred", DataType::Text),
                ];
                let filter = reader.filter(&cols, &["indrelid", "indexrelid"]);
                let value = |t: &TableHead, row, column| {
                    Value::Int64(match column {
                        0 => table_oid(t.id),
                        _ => index_oid(t, row),
                    })
                };
                let tables = reader.tables(filter, count_indexes, value)?;
                let rows = (tables.iter().flat_map(|t| indexes_of(t)))
                    .map(|index| index.catalog_row())
                    .collect();
                return Ok(Some(VirtualTable {
                    columns: cols,
                    rows,
                }));
            }
            "pg_type" => {
                let cols = vec![
                    col("oid", DataType::Int4),
                    col("typname", DataType::Text),
                    col("typnamespace", DataType::Int4),
                    col("typlen", DataType::Int2),
                    col("typtype", DataType::Text),
                    col("typcategory", DataType::Text),
                    col("typdelim", DataType::Text),
                    col("typelem", DataType::Int4),
                    col("typarray", DataType::Int4),
                    // The names of functions, which `regproc` shows.
                    col("typinput", DataType::Text),
                    col("typoutput", DataType::Text),
                    col("typreceive", DataType::Text),
                    col("typsend", DataType::Text),
                    col("typbasetype", DataType::Int4),
                    col("typtypmod", DataType::Int4),
                    col("typnotnull", DataType::Bool),
                    col("typdefault", DataType::Text),
                    col("typcollation", DataType::Int4),
                    col("typisdefined", DataType::Bool),
                    col("typndims", DataType::Int4),
                    col("typowner", DataType::Int4),
                    col("typrelid", DataType::Int4),
                    col("typacl", DataType::Array(Box::new(DataType::Text))),
                ];
                let functions = (["typinput", "typoutput", "typreceive", "typsend"].iter())
                    .any(|c| reader.uses(c));
                let mut types = Vec::new();
                let mut add = |namespace: i64, array_name: Option<String>, ty: TypeRow<'_>| {
                    if let Some(name) = array_name {
                        types.push(TypeRow::array_of(&ty, &name).into_row(namespace, functions));
                    }
                    types.push(ty.into_row(namespace, functions));
                };
                for (oid, name, length, category, element, array) in BASE_TYPES {
                    let ty = TypeRow {
                        length,
                        kind: if category == "P" { "p" } else { "b" },
                        category,
                        element,
                        array,
                        collation: if category == "S" { 100 } else { 0 },
                        ..TypeRow::new(oid, name)
                    };
                    let data_type = DataType::from_pg_oid(oid as i32);
                    let schema = type_schema(&data_type);
                    let array_name = (array != 0).then(|| format!("_{name}"));
                    add(schema_oid(view, schema), array_name, ty);
                }
                let extensions = list_extensions(view)?;
                let vector = extensions.iter().find(|e| e.name == "vector");
                // The type also works without the extension.
                let vector_schema = vector.map_or("public", |e| &e.schema);
                let ty = TypeRow {
                    category: "U",
                    array: VECTOR_ARRAY_OID,
                    ..TypeRow::new(VECTOR_OID, "vector")
                };
                add(schema_oid(view, vector_schema), Some("_vector".into()), ty);
                for (i, e) in list_enums(view)?.iter().enumerate() {
                    let ty = TypeRow {
                        length: 4,
                        kind: "e",
                        category: "E",
                        array: enum_array_type_oid(i),
                        ..TypeRow::new(enum_type_oid(i), &e.name)
                    };
                    let array_name = Some(format!("_{}", e.name));
                    add(schema_oid(view, &e.schema), array_name, ty);
                }
                // The rows of tables and views.
                let of_tables =
                    (reader.heads()?.iter()).map(|t| (table_oid(t.id), &t.schema, &t.name));
                let of_views = (reader.views()?.iter().enumerate())
                    .map(|(i, v)| (view_oid(i), &v.schema, &v.name));
                let mut filter = reader.filter(&cols, &["oid", "typname"]);
                for (oid, schema, name) in of_tables.chain(of_views) {
                    let known = |column| match column {
                        0 => Value::Int64(oid),
                        _ => Value::Text(name.clone()),
                    };
                    if !filter.may_pass(known) {
                        continue;
                    }
                    let ty = TypeRow {
                        kind: "c",
                        category: "C",
                        relation: oid,
                        ..TypeRow::new(oid, name)
                    };
                    add(schema_oid(view, schema), None, ty);
                }
                let all_enums = list_enums(view)?;
                let all_composites = list_composites(view)?;
                for t in &all_composites {
                    let namespace = schema_oid(view, &t.schema);
                    let (name, oid) = (t.name.clone(), table_oid(t.id));
                    let ty = TypeRow {
                        kind: "c",
                        category: "C",
                        relation: oid,
                        array: composite_array_type_oid(&RowType::named(t.clone())),
                        ..TypeRow::new(oid, &name)
                    };
                    add(namespace, Some(format!("_{name}")), ty);
                }
                let all_domains = list_domains(view)?;
                for d in &all_domains {
                    let namespace = schema_oid(view, &d.schema);
                    let oid = domain_type_oid(d.id);
                    let array_oid = domain_array_type_oid(d.id);
                    let basetype =
                        domain_immediate_base_oid(d, &all_enums, &all_composites, &all_domains);
                    let typmod = match (&d.base_type, d.char_max_length) {
                        (DataType::Text, Some(n)) => i64::from(n) + 4,
                        (DataType::Numeric, _) => {
                            encode_numeric_typmod(d.numeric_precision, d.numeric_scale).into()
                        }
                        _ => -1,
                    };
                    let category = domain_category(&d.base_type);
                    let ty = TypeRow {
                        length: i64::from(d.base_type.pg_type_size()),
                        kind: "d",
                        category,
                        array: array_oid,
                        basetype,
                        typmod,
                        notnull: d.not_null,
                        default: d.default_expr.as_ref().map(format_expr_sql),
                        collation: if category == "S" { 100 } else { 0 },
                        ..TypeRow::new(oid, &d.name)
                    };
                    add(namespace, Some(format!("_{}", d.name)), ty);
                }
                let rows = types;
                return Ok(Some(VirtualTable {
                    columns: cols,
                    rows,
                }));
            }
            "pg_enum" => {
                let cols = vec![
                    col("oid", DataType::Int4),
                    col("enumtypid", DataType::Int4),
                    col("enumsortorder", DataType::Float4),
                    col("enumlabel", DataType::Text),
                ];
                let mut rows = Vec::new();
                let mut oid = 65000i64;
                for (ei, e) in list_enums(view)?.iter().enumerate() {
                    let eoid = enum_type_oid(ei);
                    for (vi, label) in e.variants.iter().enumerate() {
                        rows.push(vec![
                            Value::Int64(oid),
                            Value::Int64(eoid),
                            Value::Float64((vi + 1) as f64),
                            Value::Text(label.clone()),
                        ]);
                        oid += 1;
                    }
                }
                return Ok(Some(VirtualTable {
                    columns: cols,
                    rows,
                }));
            }
            "pg_database" => {
                let cols = vec![
                    col("oid", DataType::Int4),
                    col("datname", DataType::Text),
                    col("datdba", DataType::Int4),
                    col("encoding", DataType::Int4),
                    col("datlocprovider", DataType::Text),
                    col("datcollate", DataType::Text),
                    col("datctype", DataType::Text),
                    col("datlocale", DataType::Text),
                    col("daticulocale", DataType::Text),
                    col("daticurules", DataType::Text),
                    col("datacl", DataType::Array(Box::new(DataType::Text))),
                    col("datistemplate", DataType::Bool),
                    col("datallowconn", DataType::Bool),
                    col("datconnlimit", DataType::Int4),
                    col("dattablespace", DataType::Int4),
                ];
                let mut rows = vec![vec![
                    Value::Int64(database_oid(reader.branch_id, None)),
                    Value::Text("postgres".into()),
                    Value::Int64(10),
                    Value::Int64(6),
                    Value::Text("c".into()),
                    Value::Text("en_US.UTF-8".into()),
                    Value::Text("en_US.UTF-8".into()),
                    Value::Null,
                    Value::Null,
                    Value::Null,
                    Value::Array(Vec::new()),
                    Value::Bool(false),
                    Value::Bool(true),
                    Value::Int64(-1),
                    Value::Int64(1663),
                ]];
                for db in list_databases(reader.root)? {
                    if !db.name.eq_ignore_ascii_case("postgres") {
                        rows.push(vec![
                            Value::Int64(database_oid(reader.branch_id, Some(db.id))),
                            Value::Text(db.name),
                            Value::Int64(10),
                            Value::Int64(6),
                            Value::Text("c".into()),
                            Value::Text("en_US.UTF-8".into()),
                            Value::Text("en_US.UTF-8".into()),
                            Value::Null,
                            Value::Null,
                            Value::Null,
                            Value::Array(Vec::new()),
                            Value::Bool(false),
                            Value::Bool(true),
                            Value::Int64(-1),
                            Value::Int64(1663),
                        ]);
                    }
                }
                return Ok(Some(VirtualTable {
                    columns: cols,
                    rows,
                }));
            }
            "pg_roles" | "pg_authid" => {
                let is_roles = lower == "pg_roles";
                let mut cols = vec![
                    col("oid", DataType::Int4),
                    col("rolname", DataType::Text),
                    col("rolsuper", DataType::Bool),
                    col("rolinherit", DataType::Bool),
                    col("rolcreaterole", DataType::Bool),
                    col("rolcreatedb", DataType::Bool),
                    col("rolcanlogin", DataType::Bool),
                    col("rolreplication", DataType::Bool),
                    col("rolbypassrls", DataType::Bool),
                    col("rolconnlimit", DataType::Int4),
                    col("rolpassword", DataType::Text),
                    col("rolvaliduntil", DataType::Timestamptz),
                ];
                let mut row = vec![
                    Value::Int64(10),
                    Value::Text("postgres".into()),
                    Value::Bool(true),
                    Value::Bool(true),
                    Value::Bool(true),
                    Value::Bool(true),
                    Value::Bool(true),
                    Value::Bool(true),
                    Value::Bool(true),
                    Value::Int64(-1),
                    Value::Text("********".into()),
                    Value::Null,
                ];
                if is_roles {
                    cols.push(col("rolconfig", DataType::Array(Box::new(DataType::Text))));
                    row.push(Value::Null);
                }
                return Ok(Some(VirtualTable {
                    columns: cols,
                    rows: vec![row],
                }));
            }
            "pg_user" => {
                let cols = vec![
                    col("usename", DataType::Text),
                    col("usesysid", DataType::Int4),
                    col("usecreatedb", DataType::Bool),
                    col("usesuper", DataType::Bool),
                    col("userepl", DataType::Bool),
                    col("usebypassrls", DataType::Bool),
                    col("passwd", DataType::Text),
                    col("valuntil", DataType::Timestamptz),
                    col("useconfig", DataType::Array(Box::new(DataType::Text))),
                ];
                let rows = vec![vec![
                    Value::Text("postgres".into()),
                    Value::Int64(10),
                    Value::Bool(true),
                    Value::Bool(true),
                    Value::Bool(true),
                    Value::Bool(true),
                    Value::Text("********".into()),
                    Value::Null,
                    Value::Null,
                ]];
                return Ok(Some(VirtualTable {
                    columns: cols,
                    rows,
                }));
            }
            "pg_tablespace" => {
                let cols = vec![
                    col("oid", DataType::Int4),
                    col("spcname", DataType::Text),
                    col("spcowner", DataType::Int4),
                    col("spcacl", DataType::Array(Box::new(DataType::Text))),
                    col("spcoptions", DataType::Array(Box::new(DataType::Text))),
                ];
                let rows = vec![vec![
                    Value::Int64(1663),
                    Value::Text("pg_default".into()),
                    Value::Int64(10),
                    Value::Null,
                    Value::Null,
                ]];
                return Ok(Some(VirtualTable {
                    columns: cols,
                    rows,
                }));
            }
            "pg_collation" => {
                let cols = vec![
                    col("oid", DataType::Int4),
                    col("collname", DataType::Text),
                    col("collnamespace", DataType::Int4),
                    col("collowner", DataType::Int4),
                    col("collprovider", DataType::Text),
                    col("collisdeterministic", DataType::Bool),
                    col("collencoding", DataType::Int4),
                    col("collcollate", DataType::Text),
                    col("collctype", DataType::Text),
                    col("colllocale", DataType::Text),
                    col("collicurules", DataType::Text),
                    col("collversion", DataType::Text),
                ];
                let rows = [(100, "default", "d", None), (950, "C", "c", Some("C"))]
                    .map(|(oid, name, provider, locale)| {
                        let locale = locale.map_or(Value::Null, |l| Value::Text(l.into()));
                        vec![
                            Value::Int64(oid),
                            Value::Text(name.into()),
                            Value::Int64(11),
                            Value::Int64(10),
                            Value::Text(provider.into()),
                            Value::Bool(true),
                            Value::Int64(-1),
                            locale.clone(),
                            locale,
                            Value::Null,
                            Value::Null,
                            Value::Null,
                        ]
                    })
                    .into();
                return Ok(Some(VirtualTable {
                    columns: cols,
                    rows,
                }));
            }
            "pg_stat_database" => {
                let cols = vec![
                    col("datid", DataType::Int4),
                    col("datname", DataType::Text),
                    col("numbackends", DataType::Int4),
                    col("xact_commit", DataType::Int8),
                    col("xact_rollback", DataType::Int8),
                    col("blks_read", DataType::Int8),
                    col("blks_hit", DataType::Int8),
                    col("tup_returned", DataType::Int8),
                    col("tup_fetched", DataType::Int8),
                    col("tup_inserted", DataType::Int8),
                    col("tup_updated", DataType::Int8),
                    col("tup_deleted", DataType::Int8),
                    col("deadlocks", DataType::Int8),
                    col("temp_bytes", DataType::Int8),
                ];
                let active_db_id = if active_database.eq_ignore_ascii_case("postgres") {
                    None
                } else {
                    list_databases(reader.root)?
                        .into_iter()
                        .find(|db| db.name.eq_ignore_ascii_case(active_database))
                        .map(|db| db.id)
                };
                let rows = vec![vec![
                    Value::Int64(database_oid(reader.branch_id, active_db_id)),
                    Value::Text(active_database.to_string()),
                    Value::Int64(1),
                    Value::Int64(1),
                    Value::Int64(0),
                    Value::Int64(0),
                    Value::Int64(100),
                    Value::Int64(0),
                    Value::Int64(0),
                    Value::Int64(0),
                    Value::Int64(0),
                    Value::Int64(0),
                    Value::Int64(0),
                    Value::Int64(0),
                ]];
                return Ok(Some(VirtualTable {
                    columns: cols,
                    rows,
                }));
            }
            "pg_stat_activity" => {
                let cols = vec![
                    col("pid", DataType::Int4),
                    col("datname", DataType::Text),
                    col("usename", DataType::Text),
                    col("application_name", DataType::Text),
                    col("state", DataType::Text),
                    col("wait_event_type", DataType::Text),
                    col("query", DataType::Text),
                    col("query_start", DataType::Timestamptz),
                ];
                let rows = vec![vec![
                    Value::Int64(std::process::id() as i64),
                    Value::Text(active_database.to_string()),
                    Value::Text("postgres".into()),
                    Value::Text("kvist".into()),
                    Value::Text("active".into()),
                    Value::Null,
                    Value::Text("SELECT * FROM pg_stat_activity".into()),
                    Value::Timestamp(chrono::Utc::now().timestamp_micros()),
                ]];
                return Ok(Some(VirtualTable {
                    columns: cols,
                    rows,
                }));
            }
            "pg_settings" => {
                let cols = vec![col("name", DataType::Text), col("setting", DataType::Text)];
                let rows = vec![
                    vec![
                        Value::Text("server_version".into()),
                        Value::Text("17.0 (KvistDB)".into()),
                    ],
                    vec![
                        Value::Text("server_version_num".into()),
                        Value::Text("170000".into()),
                    ],
                    vec![
                        Value::Text("standard_conforming_strings".into()),
                        Value::Text("on".into()),
                    ],
                    vec![
                        Value::Text("TimeZone".into()),
                        Value::Text(crate::time_zone::session_name()),
                    ],
                    vec![
                        Value::Text("max_connections".into()),
                        Value::Text("100".into()),
                    ],
                    vec![
                        Value::Text("max_locks_per_transaction".into()),
                        Value::Text("64".into()),
                    ],
                    vec![
                        Value::Text("max_prepared_transactions".into()),
                        Value::Text("0".into()),
                    ],
                ];
                return Ok(Some(VirtualTable {
                    columns: cols,
                    rows,
                }));
            }
            "pg_prepared_statements" => {
                let cols = vec![
                    col("name", DataType::Text),
                    col("statement", DataType::Text),
                    col("prepare_time", DataType::Timestamptz),
                    col("parameter_types", DataType::Array(Box::new(DataType::Text))),
                    col("result_types", DataType::Array(Box::new(DataType::Text))),
                    col("from_sql", DataType::Bool),
                    col("generic_plans", DataType::Int8),
                    col("custom_plans", DataType::Int8),
                ];
                return Ok(Some(VirtualTable {
                    columns: cols,
                    rows: Vec::new(),
                }));
            }
            "pg_indexes" => {
                let cols = vec![
                    col("schemaname", DataType::Text),
                    col("tablename", DataType::Text),
                    col("indexname", DataType::Text),
                    col("tablespace", DataType::Text),
                    col("indexdef", DataType::Text),
                ];
                let filter = reader.filter(&cols, &["schemaname", "tablename", "indexname"]);
                let value = |t: &TableHead, row, column| match column {
                    2 => Value::Text(index_name(t, row)),
                    _ => schema_and_name(t, row, column),
                };
                let tables = reader.tables(filter, count_indexes, value)?;
                let mut rows = Vec::new();
                for index in tables.iter().flat_map(|t| indexes_of(t)) {
                    let definition = index.definition();
                    rows.push(vec![
                        Value::Text(index.table.schema.clone()),
                        Value::Text(index.table.name.clone()),
                        Value::Text(index.name),
                        Value::Null,
                        Value::Text(definition),
                    ]);
                }
                return Ok(Some(VirtualTable {
                    columns: cols,
                    rows,
                }));
            }
            "pg_views" => {
                let cols = vec![
                    col("schemaname", DataType::Text),
                    col("viewname", DataType::Text),
                    col("viewowner", DataType::Text),
                    col("definition", DataType::Text),
                ];
                let rows = (reader.views()?.iter())
                    .map(|v| {
                        vec![
                            Value::Text(v.schema.clone()),
                            Value::Text(v.name.clone()),
                            Value::Text("postgres".into()),
                            Value::Text(format_view_sql(&v.query)),
                        ]
                    })
                    .collect();
                return Ok(Some(VirtualTable {
                    columns: cols,
                    rows,
                }));
            }
            "pg_matviews" => {
                let cols = vec![
                    col("schemaname", DataType::Text),
                    col("matviewname", DataType::Text),
                    col("matviewowner", DataType::Text),
                    col("tablespace", DataType::Text),
                    col("hasindexes", DataType::Bool),
                    col("ispopulated", DataType::Bool),
                    col("definition", DataType::Text),
                ];
                let mut filter = reader.filter(&cols, &["schemaname", "matviewname"]);
                let rows = (reader.heads()?.iter())
                    .filter(|t| t.is_matview())
                    .filter(|t| filter.may_pass(|column| schema_and_name(t, 0, column)))
                    .map(|t| {
                        vec![
                            Value::Text(t.schema.clone()),
                            Value::Text(t.name.clone()),
                            Value::Text("postgres".into()),
                            Value::Null,
                            Value::Bool(count_indexes(t) > 0),
                            Value::Bool(t.matview_populated),
                            Value::Text(t.matview_query.clone().unwrap_or_default()),
                        ]
                    })
                    .collect();
                return Ok(Some(VirtualTable {
                    columns: cols,
                    rows,
                }));
            }
            "pg_constraint" => {
                let cols = vec![
                    col("oid", DataType::Int4),
                    col("conname", DataType::Text),
                    col("connamespace", DataType::Int4),
                    col("contype", DataType::Text),
                    col("condeferrable", DataType::Bool),
                    col("condeferred", DataType::Bool),
                    col("convalidated", DataType::Bool),
                    col("conrelid", DataType::Int4),
                    col("contypid", DataType::Int4),
                    col("conindid", DataType::Int4),
                    col("conparentid", DataType::Int4),
                    col("confrelid", DataType::Int4),
                    col("confupdtype", DataType::Text),
                    col("confdeltype", DataType::Text),
                    col("confmatchtype", DataType::Text),
                    col("conislocal", DataType::Bool),
                    col("coninhcount", DataType::Int4),
                    col("connoinherit", DataType::Bool),
                    col("conkey", DataType::Array(Box::new(DataType::Int2))),
                    col("confkey", DataType::Array(Box::new(DataType::Int2))),
                    col("confdelsetcols", DataType::Array(Box::new(DataType::Int2))),
                    col("conbin", DataType::Text),
                ];
                let mut domain_filter = reader.filter(&cols, &["conrelid"]);
                let filter = reader.filter(&cols, &["conrelid"]);
                let oid = |t: &TableHead, _, _| Value::Int64(table_oid(t.id));
                let mut resolved = Vec::new();
                for t in &reader.tables(filter, |_| 1, oid)? {
                    resolved.extend(reader.catalog.constraints(view, t)?);
                }
                let mut rows: Vec<Vec<Value>> = resolved
                    .into_iter()
                    .map(|c| {
                        vec![
                            Value::Int64(c.oid),
                            Value::Text(c.conname),
                            Value::Int64(c.connamespace),
                            Value::Text(c.contype),
                            Value::Bool(c.condeferrable),
                            Value::Bool(c.condeferred),
                            Value::Bool(c.convalidated),
                            Value::Int64(c.conrelid),
                            Value::Int64(0),
                            Value::Int64(c.conindid),
                            Value::Int64(0),
                            Value::Int64(c.confrelid),
                            Value::Text(c.confupdtype),
                            Value::Text(c.confdeltype),
                            Value::Text(c.confmatchtype),
                            Value::Bool(true),
                            Value::Int64(0),
                            Value::Bool(false),
                            attnum_array(c.conkey),
                            attnum_array(c.confkey),
                            attnum_array(c.confdelsetcols),
                            c.conbin.map(Value::Text).unwrap_or(Value::Null),
                        ]
                    })
                    .collect();
                if domain_filter.may_pass(|_| Value::Int64(0)) {
                    for d in list_domains(view)? {
                        let ns = schema_oid(view, &d.schema);
                        let typid = domain_type_oid(d.id);
                        for (ci, c) in d.constraints.iter().enumerate() {
                            rows.push(vec![
                                Value::Int64(domain_constraint_oid(d.id, ci)),
                                Value::Text(c.name.clone()),
                                Value::Int64(ns),
                                Value::Text("c".into()),
                                Value::Bool(false),
                                Value::Bool(false),
                                Value::Bool(c.validated),
                                Value::Int64(0),
                                Value::Int64(typid),
                                Value::Int64(0),
                                Value::Int64(0),
                                Value::Int64(0),
                                Value::Text(" ".into()),
                                Value::Text(" ".into()),
                                Value::Text(" ".into()),
                                Value::Bool(true),
                                Value::Int64(0),
                                Value::Bool(false),
                                Value::Null,
                                Value::Null,
                                Value::Null,
                                Value::Text(format!("CHECK ({})", format_expr_sql(&c.expr))),
                            ]);
                        }
                    }
                }
                return Ok(Some(VirtualTable {
                    columns: cols,
                    rows,
                }));
            }
            "pg_description" => {
                let rows = if reader.wanted.is_none() {
                    Vec::new()
                } else {
                    reader
                        .catalog
                        .descriptions(view)?
                        .iter()
                        .map(|(&(oid, sub, class), text)| {
                            vec![
                                Value::Int64(oid),
                                Value::Int64(class),
                                Value::Int64(sub),
                                Value::Text(text.clone()),
                            ]
                        })
                        .collect()
                };
                return Ok(Some(VirtualTable {
                    columns: vec![
                        col("objoid", DataType::Int4),
                        col("classoid", DataType::Int4),
                        col("objsubid", DataType::Int4),
                        col("description", DataType::Text),
                    ],
                    rows,
                }));
            }
            "pg_trigger" => {
                let cols = vec![
                    col("oid", DataType::Int4),
                    col("tgrelid", DataType::Int4),
                    col("tgparentid", DataType::Int4),
                    col("tgname", DataType::Text),
                    col("tgfoid", DataType::Int4),
                    col("tgtype", DataType::Int2),
                    col("tgenabled", DataType::Text),
                    col("tgisinternal", DataType::Bool),
                    col("tgconstrrelid", DataType::Int4),
                    col("tgconstrindid", DataType::Int4),
                    col("tgconstraint", DataType::Int4),
                    col("tgdeferrable", DataType::Bool),
                    col("tginitdeferred", DataType::Bool),
                    col("tgnargs", DataType::Int2),
                    col("tgattr", DataType::Array(Box::new(DataType::Int2))),
                    col("tgargs", DataType::Bytea),
                    col("tgqual", DataType::Text),
                    col("tgoldtable", DataType::Text),
                    col("tgnewtable", DataType::Text),
                ];
                let mut filter = reader.filter(&cols, &["tgrelid"]);
                let views: Vec<_> = (reader.views()?.iter().enumerate())
                    .filter(|(_, v)| !v.triggers.is_empty())
                    .map(|(i, v)| (view_oid(i), v))
                    .filter(|(oid, _)| filter.may_pass(|_| Value::Int64(*oid)))
                    .collect();
                let tables = reader.tables(
                    filter,
                    |t| t.triggers.min(1),
                    |t, _, _| Value::Int64(table_oid(t.id)),
                )?;
                let has_triggers =
                    !views.is_empty() || tables.iter().any(|t| !t.triggers.is_empty());
                let functions = match has_triggers {
                    true => list_functions(view)?,
                    false => Vec::new(),
                };
                let function = |t: &TriggerSchema| {
                    let found = functions.iter().find(|f| {
                        f.schema == t.function_schema && f.name == t.function && f.args.is_empty()
                    });
                    found.map(|f| function_oid(f.id))
                };
                let mut rows = Vec::new();
                for t in &tables {
                    rows.extend((t.triggers.iter()).map(|trigger| {
                        let oid = function(trigger);
                        trigger_row(trigger, table_oid(t.id), oid, |c| t.col_index(c))
                    }));
                }
                for (oid, v) in views {
                    rows.extend(
                        (v.triggers.iter()).map(|t| trigger_row(t, oid, function(t), |_| None)),
                    );
                }
                return Ok(Some(VirtualTable {
                    columns: cols,
                    rows,
                }));
            }
            "pg_policy" => {
                let cols = vec![
                    col("oid", DataType::Int4),
                    col("polname", DataType::Text),
                    col("polrelid", DataType::Int4),
                    col("polcmd", DataType::Text),
                    col("polpermissive", DataType::Bool),
                    col("polroles", DataType::Array(Box::new(DataType::Int4))),
                    col("polqual", DataType::Text),
                    col("polwithcheck", DataType::Text),
                ];
                let filter = reader.filter(&cols, &["polrelid"]);
                let tables = reader.tables(
                    filter,
                    |t| t.policies.min(1),
                    |t, _, _| Value::Int64(table_oid(t.id)),
                )?;
                let mut rows = Vec::new();
                for t in &tables {
                    let relid = table_oid(t.id);
                    for p in &t.policies {
                        let role_oids: Vec<Value> = if p.roles.is_empty() {
                            vec![Value::Int64(0)]
                        } else {
                            p.roles.iter().map(|r| Value::Int64(role_oid(r))).collect()
                        };
                        rows.push(vec![
                            Value::Int64(policy_oid(p.id)),
                            Value::Text(p.name.clone()),
                            Value::Int64(relid),
                            Value::Text(p.command.pg_polcmd().into()),
                            Value::Bool(p.permissive),
                            Value::Array(role_oids),
                            p.using_expr
                                .as_ref()
                                .map_or(Value::Null, |e| Value::Text(format_expr_sql(e))),
                            p.with_check_expr
                                .as_ref()
                                .map_or(Value::Null, |e| Value::Text(format_expr_sql(e))),
                        ]);
                    }
                }
                return Ok(Some(VirtualTable {
                    columns: cols,
                    rows,
                }));
            }
            "pg_policies" => {
                let cols = vec![
                    col("schemaname", DataType::Text),
                    col("tablename", DataType::Text),
                    col("policyname", DataType::Text),
                    col("permissive", DataType::Text),
                    col("roles", DataType::Array(Box::new(DataType::Text))),
                    col("cmd", DataType::Text),
                    col("qual", DataType::Text),
                    col("with_check", DataType::Text),
                ];
                let filter = reader.filter(&cols, &["schemaname", "tablename"]);
                let tables = reader.tables(
                    filter,
                    |t| t.policies.min(1),
                    |t, _, col| match col {
                        0 => Value::Text(t.schema.clone()),
                        _ => Value::Text(t.name.clone()),
                    },
                )?;
                let mut rows = Vec::new();
                for t in &tables {
                    for p in &t.policies {
                        let roles: Vec<Value> = if p.roles.is_empty() {
                            vec![Value::Text("public".into())]
                        } else {
                            p.roles.iter().map(|r| Value::Text(r.clone())).collect()
                        };
                        rows.push(vec![
                            Value::Text(t.schema.clone()),
                            Value::Text(t.name.clone()),
                            Value::Text(p.name.clone()),
                            Value::Text(
                                if p.permissive {
                                    "PERMISSIVE"
                                } else {
                                    "RESTRICTIVE"
                                }
                                .into(),
                            ),
                            Value::Array(roles),
                            Value::Text(p.command.pg_name().into()),
                            p.using_expr
                                .as_ref()
                                .map_or(Value::Null, |e| Value::Text(format_expr_sql(e))),
                            p.with_check_expr
                                .as_ref()
                                .map_or(Value::Null, |e| Value::Text(format_expr_sql(e))),
                        ]);
                    }
                }
                return Ok(Some(VirtualTable {
                    columns: cols,
                    rows,
                }));
            }
            "pg_stat_user_indexes" | "pg_stat_all_indexes" => {
                let cols = vec![
                    col("relid", DataType::Int4),
                    col("indexrelid", DataType::Int4),
                    col("schemaname", DataType::Text),
                    col("relname", DataType::Text),
                    col("indexrelname", DataType::Text),
                    col("idx_scan", DataType::Int8),
                    col("idx_tup_read", DataType::Int8),
                    col("idx_tup_fetch", DataType::Int8),
                ];
                let known = [
                    "relid",
                    "indexrelid",
                    "schemaname",
                    "relname",
                    "indexrelname",
                ];
                let mut filter = reader.filter(&cols, &known);
                let mut rows = Vec::new();
                for t in reader.heads()? {
                    for (oid, name, _) in index_names(t) {
                        let mut row = vec![
                            Value::Int64(table_oid(t.id)),
                            Value::Int64(oid),
                            Value::Text(t.schema.clone()),
                            Value::Text(t.name.clone()),
                            Value::Text(name),
                        ];
                        if filter.may_pass(|column| row[column].clone()) {
                            row.extend([Value::Int64(0), Value::Int64(0), Value::Int64(0)]);
                            rows.push(row);
                        }
                    }
                }
                return Ok(Some(VirtualTable {
                    columns: cols,
                    rows,
                }));
            }
            "pg_opclass" => {
                // Standard PostgreSQL default btree operator classes (am OID 403)
                let std_opclasses: &[(i64, &str, i64)] = &[
                    (1978, "int4_ops", 23),
                    (1979, "int2_ops", 21),
                    (1981, "oid_ops", 26),
                    (3124, "int8_ops", 20),
                    (3126, "text_ops", 25),
                    (3122, "bool_ops", 16),
                    (3125, "numeric_ops", 1700),
                    (3123, "float8_ops", 701),
                    (1975, "float4_ops", 700),
                    (3128, "timestamp_ops", 1114),
                    (3127, "timestamptz_ops", 1184),
                    (3129, "date_ops", 1082),
                    (3130, "interval_ops", 1186),
                    (3131, "time_ops", 1083),
                    (3132, "timetz_ops", 1266),
                    (3133, "inet_ops", 869),
                    (3134, "cidr_ops", 650),
                    (2968, "uuid_ops", 2950),
                    (3121, "bytea_ops", 17),
                    (4036, "jsonb_ops", 3802),
                    (10002, "array_ops", 1009),
                ];
                let mut rows: Vec<Vec<Value>> = std_opclasses
                    .iter()
                    .map(|&(oid, name, intype)| {
                        vec![
                            Value::Int64(oid),
                            Value::Int64(403), // btree
                            Value::Text(name.into()),
                            Value::Int64(11), // pg_catalog namespace OID
                            Value::Int64(10),
                            Value::Int64(oid),
                            Value::Int64(intype),
                            Value::Bool(true),
                            Value::Int64(0),
                        ]
                    })
                    .collect();
                for (oid, method, name, intype, is_default) in EXTENSION_CLASSES {
                    let schema = if DataType::from_pg_oid(intype as i32).spatial().is_some() {
                        Some("public".into())
                    } else {
                        let extension = if method == RUM_OID { "rum" } else { "pg_trgm" };
                        extension_schema(reader, extension)?
                    };
                    let Some(schema) = schema else {
                        continue;
                    };
                    rows.push(vec![
                        Value::Int64(oid),
                        Value::Int64(method),
                        Value::Text(name.into()),
                        Value::Int64(schema_oid(view, &schema)),
                        Value::Int64(10),
                        Value::Int64(oid),
                        Value::Int64(intype),
                        Value::Bool(is_default),
                        Value::Int64(0),
                    ]);
                }
                return Ok(Some(VirtualTable {
                    columns: vec![
                        col("oid", DataType::Int4),
                        col("opcmethod", DataType::Int4),
                        col("opcname", DataType::Text),
                        col("opcnamespace", DataType::Int4),
                        col("opcowner", DataType::Int4),
                        col("opcfamily", DataType::Int4),
                        col("opcintype", DataType::Int4),
                        col("opcdefault", DataType::Bool),
                        col("opckeytype", DataType::Int4),
                    ],
                    rows,
                }));
            }
            "pg_available_extensions" => {
                let installed = list_extensions(view)?;
                let rows = (extensions::AVAILABLE.iter())
                    .map(|e| {
                        let version = installed.iter().find(|i| i.name == e.name);
                        vec![
                            Value::Text(e.name.into()),
                            Value::Text(e.version.into()),
                            version.map_or(Value::Null, |i| Value::Text(i.version.clone())),
                            Value::Text(e.comment.into()),
                        ]
                    })
                    .collect();
                return Ok(Some(VirtualTable {
                    columns: vec![
                        col("name", DataType::Text),
                        col("default_version", DataType::Text),
                        col("installed_version", DataType::Text),
                        col("comment", DataType::Text),
                    ],
                    rows,
                }));
            }
            "pg_available_extension_versions" => {
                let installed = list_extensions(view)?;
                let rows = (extensions::AVAILABLE.iter())
                    .map(|e| {
                        let is_installed =
                            (installed.iter()).any(|i| i.name == e.name && i.version == e.version);
                        vec![
                            Value::Text(e.name.into()),
                            Value::Text(e.version.into()),
                            Value::Bool(is_installed),
                            Value::Bool(false),
                            Value::Bool(true),
                            Value::Bool(e.relocatable),
                            e.schema.map_or(Value::Null, |s| Value::Text(s.into())),
                            Value::Null,
                            Value::Text(e.comment.into()),
                        ]
                    })
                    .collect();
                return Ok(Some(VirtualTable {
                    columns: vec![
                        col("name", DataType::Text),
                        col("version", DataType::Text),
                        col("installed", DataType::Bool),
                        col("superuser", DataType::Bool),
                        col("trusted", DataType::Bool),
                        col("relocatable", DataType::Bool),
                        col("schema", DataType::Text),
                        col("requires", DataType::Array(Box::new(DataType::Text))),
                        col("comment", DataType::Text),
                    ],
                    rows,
                }));
            }
            "pg_extension" => {
                let mut rows = Vec::new();
                for installed in list_extensions(view)? {
                    let Some(known) = extensions::find(&installed.name) else {
                        continue;
                    };
                    rows.push(vec![
                        Value::Int64(known.oid),
                        Value::Text(installed.name),
                        Value::Int64(10),
                        Value::Int64(schema_oid(view, &installed.schema)),
                        Value::Bool(known.relocatable),
                        Value::Text(installed.version),
                        Value::Null,
                        Value::Null,
                    ]);
                }
                return Ok(Some(VirtualTable {
                    columns: vec![
                        col("oid", DataType::Int4),
                        col("extname", DataType::Text),
                        col("extowner", DataType::Int4),
                        col("extnamespace", DataType::Int4),
                        col("extrelocatable", DataType::Bool),
                        col("extversion", DataType::Text),
                        col("extconfig", DataType::Array(Box::new(DataType::Int4))),
                        col("extcondition", DataType::Array(Box::new(DataType::Text))),
                    ],
                    rows,
                }));
            }
            "pg_depend" => {
                let cols = vec![
                    col("classid", DataType::Int4),
                    col("objid", DataType::Int4),
                    col("objsubid", DataType::Int4),
                    col("refclassid", DataType::Int4),
                    col("refobjid", DataType::Int4),
                    col("refobjsubid", DataType::Int4),
                    col("deptype", DataType::Text),
                ];
                let mut filter = reader.filter(&cols, &["objid", "refobjid"]);
                // Sequences that are dropped with a column.
                let mut rows = Vec::new();
                for seq in reader.sequences()? {
                    let Some((table, column)) = &seq.owner else {
                        continue;
                    };
                    let known = [table_oid(seq.id), table_oid(*table)];
                    if !filter.may_pass(|i| Value::Int64(known[i])) {
                        continue;
                    }
                    let heads = reader.heads()?;
                    let Ok(at) = heads.binary_search_by_key(table, |t| t.id) else {
                        continue;
                    };
                    let t = reader.catalog.table(view, &heads[at])?;
                    if let Some(c) = t.col_index(column) {
                        let is_identity = t.columns[c].identity.is_some();
                        rows.push(vec![
                            Value::Int64(1259),
                            Value::Int64(known[0]),
                            Value::Int64(0),
                            Value::Int64(1259),
                            Value::Int64(known[1]),
                            Value::Int64((c + 1) as i64),
                            Value::Text(if is_identity { "i" } else { "a" }.into()),
                        ]);
                    }
                }
                // The types and tables of extensions.
                let installed = list_extensions(view)?;
                for extension in &installed {
                    let Some(owner) = extensions::find(&extension.name) else {
                        continue;
                    };
                    for table in &extension.tables {
                        rows.push(vec![
                            Value::Int64(1259),
                            Value::Int64(table_oid(*table)),
                            Value::Int64(0),
                            Value::Int64(3079),
                            Value::Int64(owner.oid),
                            Value::Int64(0),
                            Value::Text("e".into()),
                        ]);
                    }
                }
                for (extension, oid) in [
                    ("vector", VECTOR_OID),
                    ("postgis", GEOMETRY_OID),
                    ("postgis", GEOGRAPHY_OID),
                ] {
                    let is_installed = installed.iter().any(|e| e.name == extension);
                    if let Some(owner) = extensions::find(extension).filter(|_| is_installed) {
                        rows.push(vec![
                            Value::Int64(1247),
                            Value::Int64(oid),
                            Value::Int64(0),
                            Value::Int64(3079),
                            Value::Int64(owner.oid),
                            Value::Int64(0),
                            Value::Text("e".into()),
                        ]);
                    }
                }
                return Ok(Some(VirtualTable {
                    columns: cols,
                    rows,
                }));
            }
            "pg_sequence" => {
                return Ok(Some(VirtualTable {
                    columns: vec![
                        col("seqrelid", DataType::Int4),
                        col("seqtypid", DataType::Int4),
                        col("seqstart", DataType::Int8),
                        col("seqincrement", DataType::Int8),
                        col("seqmax", DataType::Int8),
                        col("seqmin", DataType::Int8),
                        col("seqcache", DataType::Int8),
                        col("seqcycle", DataType::Bool),
                    ],
                    rows: (reader.sequences()?.iter())
                        .map(|seq| {
                            vec![
                                Value::Int64(table_oid(seq.id)),
                                Value::Int64(seq.data_type.pg_oid().into()),
                                Value::Int64(seq.start),
                                Value::Int64(seq.increment),
                                Value::Int64(seq.max_value),
                                Value::Int64(seq.min_value),
                                Value::Int64(seq.cache),
                                Value::Bool(seq.cycle),
                            ]
                        })
                        .collect(),
                }));
            }
            "pg_sequences" => {
                let mut rows = Vec::new();
                for seq in reader.sequences()? {
                    let last_value = stored_last_value(view, seq)?;
                    rows.push(vec![
                        Value::Text(seq.schema.clone()),
                        Value::Text(seq.name.clone()),
                        Value::Text("postgres".into()),
                        Value::Text(seq.data_type.pg_display_name()),
                        Value::Int64(seq.start),
                        Value::Int64(seq.min_value),
                        Value::Int64(seq.max_value),
                        Value::Int64(seq.increment),
                        Value::Bool(seq.cycle),
                        Value::Int64(seq.cache),
                        last_value,
                    ]);
                }
                return Ok(Some(VirtualTable {
                    columns: vec![
                        col("schemaname", DataType::Text),
                        col("sequencename", DataType::Text),
                        col("sequenceowner", DataType::Text),
                        col("data_type", DataType::Text),
                        col("start_value", DataType::Int8),
                        col("min_value", DataType::Int8),
                        col("max_value", DataType::Int8),
                        col("increment_by", DataType::Int8),
                        col("cycle", DataType::Bool),
                        col("cache_size", DataType::Int8),
                        col("last_value", DataType::Int8),
                    ],
                    rows,
                }));
            }
            "pg_language" => {
                return Ok(Some(VirtualTable {
                    columns: vec![
                        col("oid", DataType::Int4),
                        col("lanname", DataType::Text),
                        col("lanowner", DataType::Int4),
                        col("lanispl", DataType::Bool),
                        col("lanpltrusted", DataType::Bool),
                        col("lanplcallfoid", DataType::Int4),
                        col("laninline", DataType::Int4),
                        col("lanvalidator", DataType::Int4),
                        col("lanacl", DataType::Array(Box::new(DataType::Text))),
                    ],
                    rows: vec![
                        vec![
                            Value::Int64(PLPGSQL_OID),
                            Value::Text("plpgsql".into()),
                            Value::Int64(10),
                            Value::Bool(true),
                            Value::Bool(true),
                            Value::Int64(0),
                            Value::Int64(0),
                            Value::Int64(0),
                            Value::Null,
                        ],
                        vec![
                            Value::Int64(12),
                            Value::Text("internal".into()),
                            Value::Int64(10),
                            Value::Bool(false),
                            Value::Bool(false),
                            Value::Int64(0),
                            Value::Int64(0),
                            Value::Int64(0),
                            Value::Null,
                        ],
                        vec![
                            Value::Int64(14),
                            Value::Text("sql".into()),
                            Value::Int64(10),
                            Value::Bool(false),
                            Value::Bool(true),
                            Value::Int64(0),
                            Value::Int64(0),
                            Value::Int64(0),
                            Value::Null,
                        ],
                    ],
                }));
            }
            "pg_proc" => {
                return functions::pg_proc(view).map(Some);
            }
            "pg_cast" => {
                return Ok(Some(pg_cast()));
            }
            name => {
                return Ok(empty_catalog(name).map(|columns| VirtualTable {
                    columns,
                    rows: Vec::new(),
                }));
            }
        }
    }

    Ok(None)
}

/// The catalogs of what Kvist does not have. Tools still join them.
fn empty_catalog(name: &str) -> Option<Vec<ColumnInfo>> {
    Some(match name {
        "pg_aggregate" => vec![
            col("aggfnoid", DataType::Int4),
            col("aggkind", DataType::Text),
            col("aggnumdirectargs", DataType::Int2),
            col("aggtransfn", DataType::Int4),
            col("aggfinalfn", DataType::Int4),
            col("aggcombinefn", DataType::Int4),
            col("aggserialfn", DataType::Int4),
            col("aggdeserialfn", DataType::Int4),
            col("aggmtransfn", DataType::Int4),
            col("aggminvtransfn", DataType::Int4),
            col("aggmfinalfn", DataType::Int4),
            col("aggfinalextra", DataType::Bool),
            col("aggmfinalextra", DataType::Bool),
            col("aggfinalmodify", DataType::Text),
            col("aggmfinalmodify", DataType::Text),
            col("aggsortop", DataType::Int4),
            col("aggtranstype", DataType::Int4),
            col("aggtransspace", DataType::Int4),
            col("aggmtranstype", DataType::Int4),
            col("aggmtransspace", DataType::Int4),
            col("agginitval", DataType::Text),
            col("aggminitval", DataType::Text),
        ],
        "pg_auth_members" => vec![
            col("oid", DataType::Int4),
            col("roleid", DataType::Int4),
            col("member", DataType::Int4),
            col("grantor", DataType::Int4),
            col("admin_option", DataType::Bool),
            col("inherit_option", DataType::Bool),
            col("set_option", DataType::Bool),
        ],
        "pg_db_role_setting" => vec![
            col("setdatabase", DataType::Int4),
            col("setrole", DataType::Int4),
            col("setconfig", DataType::Array(Box::new(DataType::Text))),
        ],
        "pg_default_acl" => vec![
            col("oid", DataType::Int4),
            col("defaclrole", DataType::Int4),
            col("defaclnamespace", DataType::Int4),
            col("defaclobjtype", DataType::Text),
            col("defaclacl", DataType::Array(Box::new(DataType::Text))),
        ],
        "pg_event_trigger" => vec![
            col("oid", DataType::Int4),
            col("evtname", DataType::Text),
            col("evtevent", DataType::Text),
            col("evtowner", DataType::Int4),
            col("evtfoid", DataType::Int4),
            col("evtenabled", DataType::Text),
            col("evttags", DataType::Array(Box::new(DataType::Text))),
        ],
        "pg_foreign_data_wrapper" => vec![
            col("oid", DataType::Int4),
            col("fdwname", DataType::Text),
            col("fdwowner", DataType::Int4),
            col("fdwhandler", DataType::Int4),
            col("fdwvalidator", DataType::Int4),
            col("fdwacl", DataType::Array(Box::new(DataType::Text))),
            col("fdwoptions", DataType::Array(Box::new(DataType::Text))),
        ],
        "pg_foreign_server" => vec![
            col("oid", DataType::Int4),
            col("srvname", DataType::Text),
            col("srvowner", DataType::Int4),
            col("srvfdw", DataType::Int4),
            col("srvtype", DataType::Text),
            col("srvversion", DataType::Text),
            col("srvacl", DataType::Array(Box::new(DataType::Text))),
            col("srvoptions", DataType::Array(Box::new(DataType::Text))),
        ],
        "pg_foreign_table" => vec![
            col("ftrelid", DataType::Int4),
            col("ftserver", DataType::Int4),
            col("ftoptions", DataType::Array(Box::new(DataType::Text))),
        ],
        "pg_inherits" => vec![
            col("inhrelid", DataType::Int4),
            col("inhparent", DataType::Int4),
            col("inhseqno", DataType::Int4),
            col("inhdetachpending", DataType::Bool),
        ],
        "pg_init_privs" => vec![
            col("objoid", DataType::Int4),
            col("classoid", DataType::Int4),
            col("objsubid", DataType::Int4),
            col("privtype", DataType::Text),
            col("initprivs", DataType::Array(Box::new(DataType::Text))),
        ],
        "pg_locks" => vec![
            col("locktype", DataType::Text),
            col("database", DataType::Int4),
            col("relation", DataType::Int4),
            col("pid", DataType::Int4),
            col("mode", DataType::Text),
            col("granted", DataType::Bool),
        ],
        "pg_operator" => vec![
            col("oid", DataType::Int4),
            col("oprname", DataType::Text),
            col("oprnamespace", DataType::Int4),
            col("oprowner", DataType::Int4),
            col("oprkind", DataType::Text),
            col("oprcanmerge", DataType::Bool),
            col("oprcanhash", DataType::Bool),
            col("oprleft", DataType::Int4),
            col("oprright", DataType::Int4),
            col("oprresult", DataType::Int4),
            col("oprcom", DataType::Int4),
            col("oprnegate", DataType::Int4),
            col("oprcode", DataType::Int4),
            col("oprrest", DataType::Int4),
            col("oprjoin", DataType::Int4),
        ],
        "pg_opfamily" => vec![
            col("oid", DataType::Int4),
            col("opfmethod", DataType::Int4),
            col("opfname", DataType::Text),
            col("opfnamespace", DataType::Int4),
            col("opfowner", DataType::Int4),
        ],
        "pg_partitioned_table" => vec![
            col("partrelid", DataType::Int4),
            col("partstrat", DataType::Text),
            col("partnatts", DataType::Int2),
            col("partdefid", DataType::Int4),
            col("partattrs", DataType::Array(Box::new(DataType::Int2))),
            col("partclass", DataType::Array(Box::new(DataType::Int4))),
            col("partcollation", DataType::Array(Box::new(DataType::Int4))),
            col("partexprs", DataType::Text),
        ],
        "pg_prepared_xacts" => vec![
            col("transaction", DataType::Xid),
            col("gid", DataType::Text),
            col("prepared", DataType::Timestamptz),
            col("owner", DataType::Text),
            col("database", DataType::Text),
        ],
        "pg_publication" => vec![
            col("oid", DataType::Int4),
            col("pubname", DataType::Text),
            col("pubowner", DataType::Int4),
            col("puballtables", DataType::Bool),
            col("pubinsert", DataType::Bool),
            col("pubupdate", DataType::Bool),
            col("pubdelete", DataType::Bool),
            col("pubtruncate", DataType::Bool),
            col("pubviaroot", DataType::Bool),
        ],
        "pg_publication_namespace" => vec![
            col("oid", DataType::Int4),
            col("pnpubid", DataType::Int4),
            col("pnnspid", DataType::Int4),
        ],
        "pg_publication_rel" => vec![
            col("oid", DataType::Int4),
            col("prpubid", DataType::Int4),
            col("prrelid", DataType::Int4),
            col("prqual", DataType::Text),
            col("prattrs", DataType::Array(Box::new(DataType::Int2))),
        ],
        "pg_publication_tables" => vec![
            col("pubname", DataType::Text),
            col("schemaname", DataType::Text),
            col("tablename", DataType::Text),
        ],
        "pg_range" => vec![
            col("rngtypid", DataType::Int4),
            col("rngsubtype", DataType::Int4),
            col("rngmultitypid", DataType::Int4),
            col("rngcollation", DataType::Int4),
            col("rngsubopc", DataType::Int4),
            col("rngcanonical", DataType::Int4),
            col("rngsubdiff", DataType::Int4),
        ],
        "pg_rewrite" => vec![
            col("oid", DataType::Int4),
            col("rulename", DataType::Text),
            col("ev_class", DataType::Int4),
            col("ev_type", DataType::Text),
            col("ev_enabled", DataType::Text),
            col("is_instead", DataType::Bool),
            col("ev_qual", DataType::Text),
            col("ev_action", DataType::Text),
        ],
        "pg_rules" => vec![
            col("schemaname", DataType::Text),
            col("tablename", DataType::Text),
            col("rulename", DataType::Text),
            col("definition", DataType::Text),
        ],
        "pg_seclabel" => vec![
            col("objoid", DataType::Int4),
            col("classoid", DataType::Int4),
            col("objsubid", DataType::Int4),
            col("provider", DataType::Text),
            col("label", DataType::Text),
        ],
        "pg_shdescription" => vec![
            col("objoid", DataType::Int4),
            col("classoid", DataType::Int4),
            col("description", DataType::Text),
        ],
        "pg_shseclabel" => vec![
            col("objoid", DataType::Int4),
            col("classoid", DataType::Int4),
            col("provider", DataType::Text),
            col("label", DataType::Text),
        ],
        "pg_statistic_ext" => vec![
            col("oid", DataType::Int4),
            col("stxrelid", DataType::Int4),
            col("stxname", DataType::Text),
            col("stxnamespace", DataType::Int4),
            col("stxowner", DataType::Int4),
            col("stxstattarget", DataType::Int4),
            col("stxkeys", DataType::Array(Box::new(DataType::Int2))),
            col("stxkind", DataType::Array(Box::new(DataType::Text))),
            col("stxexprs", DataType::Text),
        ],
        "pg_subscription" => vec![
            col("oid", DataType::Int4),
            col("subdbid", DataType::Int4),
            col("subskiplsn", DataType::Text),
            col("subname", DataType::Text),
            col("subowner", DataType::Int4),
            col("subenabled", DataType::Bool),
            col("subbinary", DataType::Bool),
            col("substream", DataType::Text),
            col("subtwophasestate", DataType::Text),
            col("subdisableonerr", DataType::Bool),
            col("subpasswordrequired", DataType::Bool),
            col("subrunasowner", DataType::Bool),
            col("subfailover", DataType::Bool),
            col("subconninfo", DataType::Text),
            col("subslotname", DataType::Text),
            col("subsynccommit", DataType::Text),
            col("subpublications", DataType::Array(Box::new(DataType::Text))),
            col("suborigin", DataType::Text),
        ],
        "pg_subscription_rel" => vec![
            col("srsubid", DataType::Int4),
            col("srrelid", DataType::Int4),
            col("srsubstate", DataType::Text),
            col("srsublsn", DataType::Text),
        ],
        "pg_user_mapping" => vec![
            col("oid", DataType::Int4),
            col("umuser", DataType::Int4),
            col("umserver", DataType::Int4),
            col("umoptions", DataType::Array(Box::new(DataType::Text))),
        ],
        "pg_user_mappings" => vec![
            col("umid", DataType::Int4),
            col("srvid", DataType::Int4),
            col("srvname", DataType::Text),
            col("umuser", DataType::Int4),
            col("usename", DataType::Text),
            col("umoptions", DataType::Array(Box::new(DataType::Text))),
        ],
        _ => return None,
    })
}

fn pg_cast() -> VirtualTable {
    // Standard built-in casts: (castsource, casttarget, castfunc, castcontext, castmethod)
    const BUILTIN_CASTS: &[(i64, i64, i64, &str, &str)] = &[
        // Numeric conversions
        (21, 23, 0, "i", "f"),    // int2 -> int4
        (21, 20, 0, "i", "f"),    // int2 -> int8
        (21, 700, 0, "i", "f"),   // int2 -> float4
        (21, 701, 0, "i", "f"),   // int2 -> float8
        (21, 1700, 0, "i", "f"),  // int2 -> numeric
        (23, 21, 0, "a", "f"),    // int4 -> int2
        (23, 20, 0, "i", "f"),    // int4 -> int8
        (23, 700, 0, "i", "f"),   // int4 -> float4
        (23, 701, 0, "i", "f"),   // int4 -> float8
        (23, 1700, 0, "i", "f"),  // int4 -> numeric
        (23, 16, 0, "e", "f"),    // int4 -> bool
        (23, 26, 0, "i", "b"),    // int4 -> oid
        (20, 21, 0, "a", "f"),    // int8 -> int2
        (20, 23, 0, "a", "f"),    // int8 -> int4
        (20, 700, 0, "i", "f"),   // int8 -> float4
        (20, 701, 0, "i", "f"),   // int8 -> float8
        (20, 1700, 0, "i", "f"),  // int8 -> numeric
        (20, 26, 0, "i", "f"),    // int8 -> oid
        (700, 21, 0, "a", "f"),   // float4 -> int2
        (700, 23, 0, "a", "f"),   // float4 -> int4
        (700, 20, 0, "a", "f"),   // float4 -> int8
        (700, 701, 0, "i", "f"),  // float4 -> float8
        (700, 1700, 0, "a", "f"), // float4 -> numeric
        (701, 21, 0, "a", "f"),   // float8 -> int2
        (701, 23, 0, "a", "f"),   // float8 -> int4
        (701, 20, 0, "a", "f"),   // float8 -> int8
        (701, 700, 0, "a", "f"),  // float8 -> float4
        (701, 1700, 0, "a", "f"), // float8 -> numeric
        (1700, 21, 0, "a", "f"),  // numeric -> int2
        (1700, 23, 0, "a", "f"),  // numeric -> int4
        (1700, 20, 0, "a", "f"),  // numeric -> int8
        (1700, 700, 0, "i", "f"), // numeric -> float4
        (1700, 701, 0, "i", "f"), // numeric -> float8
        (16, 23, 0, "e", "f"),    // bool -> int4
        (16, 25, 0, "a", "f"),    // bool -> text
        // String / character binary-coercible casts
        (25, 1042, 0, "i", "b"),   // text -> bpchar
        (25, 1043, 0, "i", "b"),   // text -> varchar
        (25, 19, 0, "i", "f"),     // text -> name
        (25, 18, 0, "a", "f"),     // text -> "char"
        (1042, 25, 0, "i", "f"),   // bpchar -> text
        (1042, 1043, 0, "i", "b"), // bpchar -> varchar
        (1042, 19, 0, "i", "f"),   // bpchar -> name
        (1043, 25, 0, "i", "b"),   // varchar -> text
        (1043, 1042, 0, "i", "b"), // varchar -> bpchar
        (1043, 19, 0, "i", "f"),   // varchar -> name
        (19, 25, 0, "i", "f"),     // name -> text
        (19, 1042, 0, "a", "f"),   // name -> bpchar
        (19, 1043, 0, "a", "f"),   // name -> varchar
        (18, 25, 0, "a", "f"),     // "char" -> text
        // Date / time casts
        (1082, 1114, 0, "i", "f"), // date -> timestamp
        (1082, 1184, 0, "i", "f"), // date -> timestamptz
        (1114, 1082, 0, "a", "f"), // timestamp -> date
        (1114, 1083, 0, "a", "f"), // timestamp -> time
        (1114, 1184, 0, "i", "f"), // timestamp -> timestamptz
        (1184, 1082, 0, "a", "f"), // timestamptz -> date
        (1184, 1083, 0, "a", "f"), // timestamptz -> time
        (1184, 1114, 0, "a", "f"), // timestamptz -> timestamp
        (1184, 1266, 0, "a", "f"), // timestamptz -> timetz
        (1083, 1266, 0, "i", "f"), // time -> timetz
        (1083, 1186, 0, "i", "f"), // time -> interval
        (1266, 1083, 0, "a", "f"), // timetz -> time
        (1186, 1083, 0, "a", "f"), // interval -> time
        // JSON / JSONB, network, OID & reg*
        (114, 3802, 0, "a", "i"), // json -> jsonb
        (3802, 114, 0, "a", "i"), // jsonb -> json
        (869, 650, 0, "a", "f"),  // inet -> cidr
        (650, 869, 0, "i", "b"),  // cidr -> inet
        (26, 23, 0, "a", "b"),    // oid -> int4
        (26, 20, 0, "i", "f"),    // oid -> int8
        (26, 24, 0, "i", "b"),    // oid -> regproc
        (26, 2202, 0, "i", "b"),  // oid -> regprocedure
        (26, 2203, 0, "i", "b"),  // oid -> regoper
        (26, 2204, 0, "i", "b"),  // oid -> regoperator
        (26, 2205, 0, "i", "b"),  // oid -> regclass
        (26, 2206, 0, "i", "b"),  // oid -> regtype
        (26, 3734, 0, "i", "b"),  // oid -> regconfig
        (26, 3769, 0, "i", "b"),  // oid -> regdictionary
        (26, 4089, 0, "i", "b"),  // oid -> regnamespace
        (26, 4096, 0, "i", "b"),  // oid -> regrole
        (26, 4191, 0, "i", "b"),  // oid -> regcollation
        (24, 26, 0, "i", "b"),    // regproc -> oid
        (2202, 26, 0, "i", "b"),  // regprocedure -> oid
        (2203, 26, 0, "i", "b"),  // regoper -> oid
        (2204, 26, 0, "i", "b"),  // regoperator -> oid
        (2205, 26, 0, "i", "b"),  // regclass -> oid
        (2206, 26, 0, "i", "b"),  // regtype -> oid
        (3734, 26, 0, "i", "b"),  // regconfig -> oid
        (3769, 26, 0, "i", "b"),  // regdictionary -> oid
        (4089, 26, 0, "i", "b"),  // regnamespace -> oid
        (4096, 26, 0, "i", "b"),  // regrole -> oid
        (4191, 26, 0, "i", "b"),  // regcollation -> oid
    ];
    let columns = vec![
        col("oid", DataType::Int4),
        col("castsource", DataType::Int4),
        col("casttarget", DataType::Int4),
        col("castfunc", DataType::Int4),
        col("castcontext", DataType::Text),
        col("castmethod", DataType::Text),
    ];
    let rows = BUILTIN_CASTS
        .iter()
        .enumerate()
        .map(|(i, &(src, tgt, func, ctx, method))| {
            vec![
                Value::Int64(11000 + i as i64),
                Value::Int64(src),
                Value::Int64(tgt),
                Value::Int64(func),
                Value::Text(ctx.into()),
                Value::Text(method.into()),
            ]
        })
        .collect();
    VirtualTable { columns, rows }
}

fn col(name: &str, data_type: DataType) -> ColumnInfo {
    ColumnInfo {
        name: name.to_string(),
        data_type,
        own_oid: None,
    }
}

fn domain_immediate_base_oid(
    d: &DomainSchema,
    enums: &[EnumSchema],
    composites: &[CompositeSchema],
    domains: &[DomainSchema],
) -> i64 {
    let is_array = matches!(d.base_type, DataType::Array(_));
    if let Some(bname) = d.base_type_name.as_deref() {
        let (bs, bn) = bname.split_once('.').unwrap_or(("public", bname));
        if let Some(parent) = domains
            .iter()
            .find(|p| p.schema.eq_ignore_ascii_case(bs) && p.name.eq_ignore_ascii_case(bn))
        {
            return if is_array && !matches!(parent.base_type, DataType::Array(_)) {
                domain_array_type_oid(parent.id)
            } else {
                domain_type_oid(parent.id)
            };
        }
        if let Some(i) = enums
            .iter()
            .position(|e| e.schema.eq_ignore_ascii_case(bs) && e.name.eq_ignore_ascii_case(bn))
        {
            return if is_array {
                enum_array_type_oid(i)
            } else {
                enum_type_oid(i)
            };
        }
        if let Some(c) = composites
            .iter()
            .find(|c| c.schema.eq_ignore_ascii_case(bs) && c.name.eq_ignore_ascii_case(bn))
        {
            return if is_array {
                composite_array_type_oid(&RowType::named(c.clone()))
            } else {
                table_oid(c.id)
            };
        }
    }
    match (&d.base_type, d.char_max_length) {
        (DataType::Text, Some(_)) => 1043,
        (DataType::Array(inner), Some(_)) if **inner == DataType::Text => 1015,
        (dt, _) => i64::from(dt.pg_oid()),
    }
}

fn domain_category(dt: &DataType) -> &'static str {
    match dt {
        DataType::Bool => "B",
        DataType::Int2
        | DataType::Int4
        | DataType::Int8
        | DataType::Float4
        | DataType::Float8
        | DataType::Numeric
        | DataType::Oid => "N",
        DataType::Text => "S",
        DataType::Date
        | DataType::Time
        | DataType::Timetz
        | DataType::Timestamp
        | DataType::Timestamptz => "D",
        DataType::Interval => "T",
        DataType::Inet | DataType::Cidr => "I",
        DataType::Array(_) => "A",
        DataType::Composite(_) => "C",
        _ => "U",
    }
}
