//! Universal `DataType` & `Value` invariant matrix:
//! - Compile-time exhaustive `DataType` and `Value` matches (no `_ =>` wildcards!) so any future
//!   variant must be added here with edge-case samples before the crate compiles.
//! - Sort-key / `cmp_sql` / `PartialEq` bijection for every key-ordered `DataType` (including
//!   `-0.0` vs `+0.0`, `NaN`, `±Inf`, trailing numeric decimals `1` vs `1.00`, empty bytea/strings,
//!   NULLs, `timetz` offsets, `interval` equivalences, spatial EWKB, and composites).
//! - Row binary encode/decode round-trip (`encode_row` / `decode_row` / `decode_row_single` /
//!   `decode_row_into_mask`) preserving exact value and `Value` variant tag.
//! - Indexed vs sequential scan equivalence in SQL (`=`, `<`, `<=`, `>`, `>=`, `IN`, `IS NULL`,
//!   `IS NOT NULL`, `ORDER BY ASC/DESC`, `ORDER BY ... LIMIT`) across every SQL-storable type,
//!   including non-key-ordered types (`jsonb`, `vector`, `tsvector`, `tsquery`, `int4[]`),
//!   composites, and non-alphabetical `ENUM`s.

use std::cmp::Ordering;
use std::sync::Arc;

use kvist_sql::ast::ColumnDef;
use kvist_sql::catalog::TableSchema;
use kvist_sql::clock::parse_timetz;
use kvist_sql::composite::{CompositeSchema, Row, RowField, RowType};
use kvist_sql::geo::{GeometryTypeConstraint, SpatialKind, SpatialValue};
use kvist_sql::tsearch::{TsQuery, TsVector};
use kvist_sql::types::{
    DataType, ShownType, Value, encode_row, encode_sort_key, sort_key_value_len,
};
use kvist_sql::{PgInet, PgInterval, PgNumeric, RowDecoder, Session};
use kvist_store::{KvistStore, SimClock, SimIo, StoreConfig};
use serde_json::json;
use uuid::Uuid;

fn test_session() -> Session {
    let store = KvistStore::open_with_io(
        Arc::new(SimIo::new()),
        Arc::new(SimIo::new()),
        Arc::new(SimClock::new(1_700_000_000_000)),
        StoreConfig::default(),
    )
    .unwrap();
    Session::new(store, "main")
}

fn sample_composite_type() -> RowType {
    RowType::named(CompositeSchema {
        comment: None,
        id: 9001,
        schema: "public".into(),
        name: "inv_pair".into(),
        fields: vec![
            RowField {
                name: "a".into(),
                data_type: DataType::Int4,
                type_name: None,
                numeric_precision: None,
                numeric_scale: None,
                char_max_length: None,
            },
            RowField {
                name: "b".into(),
                data_type: DataType::Text,
                type_name: None,
                numeric_precision: None,
                numeric_scale: None,
                char_max_length: None,
            },
        ],
    })
}

/// Canonical list covering every variant of `DataType`.
fn all_data_types() -> Vec<DataType> {
    vec![
        DataType::Bool,
        DataType::Int2,
        DataType::Int4,
        DataType::Int8,
        DataType::Oid,
        DataType::Xid,
        DataType::Float4,
        DataType::Float8,
        DataType::Numeric,
        DataType::Text,
        DataType::Bytea,
        DataType::Uuid,
        DataType::Inet,
        DataType::Cidr,
        DataType::Date,
        DataType::Time,
        DataType::Timetz,
        DataType::Timestamp,
        DataType::Timestamptz,
        DataType::Interval,
        DataType::Jsonb,
        DataType::Vector(3),
        DataType::TsVector,
        DataType::TsQuery,
        DataType::GEOMETRY,
        DataType::GEOGRAPHY,
        DataType::Composite(sample_composite_type()),
        DataType::Array(Box::new(DataType::Int4)),
        DataType::Array(Box::new(DataType::Text)),
        DataType::Array(Box::new(DataType::Numeric)),
        DataType::Shown(ShownType::VARCHAR),
        DataType::Shown(ShownType::VOID),
    ]
}

struct TypeSpec {
    /// Representative non-null + null edge-case values for this `DataType`.
    samples: Vec<Value>,
    /// True iff `encode_sort_key` is a strict order-preserving bijection with `cmp_sql`.
    sort_key_order_preserving: bool,
    /// SQL column type name for end-to-end indexed-vs-seq scan testing (None if not a real column type).
    sql_type: Option<&'static str>,
    /// Optional DDL to run before creating the table (e.g. `CREATE TYPE`).
    sql_setup: Option<&'static str>,
    /// SQL literals (including NULL) matching `sql_type` for indexed-vs-seq scan testing.
    sql_literals: Vec<&'static str>,
}

/// Compile-time exhaustive match on `DataType` (NO `_ =>` wildcard!).
/// Adding ANY new `DataType` variant will fail compilation here until it has edge-case samples.
fn spec_for(dt: &DataType) -> TypeSpec {
    match dt {
        DataType::Bool => TypeSpec {
            samples: vec![Value::Bool(false), Value::Bool(true), Value::Null],
            sort_key_order_preserving: true,
            sql_type: Some("BOOL"),
            sql_setup: None,
            sql_literals: vec!["false", "true", "NULL"],
        },
        DataType::Int2 => TypeSpec {
            samples: vec![
                Value::Int64(i16::MIN as i64),
                Value::Int64(-1),
                Value::Int64(0),
                Value::Int64(1),
                Value::Int64(i16::MAX as i64),
                Value::Null,
            ],
            sort_key_order_preserving: true,
            sql_type: Some("INT2"),
            sql_setup: None,
            sql_literals: vec!["-32768", "-1", "0", "1", "32767", "NULL"],
        },
        DataType::Int4 => TypeSpec {
            samples: vec![
                Value::Int64(i32::MIN as i64),
                Value::Int64(-1),
                Value::Int64(0),
                Value::Int64(1),
                Value::Int64(i32::MAX as i64),
                Value::Null,
            ],
            sort_key_order_preserving: true,
            sql_type: Some("INT4"),
            sql_setup: None,
            sql_literals: vec!["-2147483648", "-1", "0", "1", "2147483647", "NULL"],
        },
        DataType::Int8 => TypeSpec {
            samples: vec![
                Value::Int64(i64::MIN),
                Value::Int64(-1),
                Value::Int64(0),
                Value::Int64(1),
                Value::Int64(i64::MAX),
                Value::Null,
            ],
            sort_key_order_preserving: true,
            sql_type: Some("INT8"),
            sql_setup: None,
            sql_literals: vec![
                "-9223372036854775808",
                "-1",
                "0",
                "1",
                "9223372036854775807",
                "NULL",
            ],
        },
        DataType::Oid | DataType::Xid => TypeSpec {
            samples: vec![
                Value::Int64(0),
                Value::Int64(1),
                Value::Int64(i32::MAX as i64),
                Value::Int64(u32::MAX as i64),
                Value::Null,
            ],
            sort_key_order_preserving: true,
            sql_type: Some(if matches!(dt, DataType::Xid) {
                "XID"
            } else {
                "OID"
            }),
            sql_setup: None,
            sql_literals: vec!["0", "1", "2147483647", "4294967295", "NULL"],
        },
        DataType::Float4 => TypeSpec {
            samples: vec![
                Value::Float64(f64::NEG_INFINITY),
                Value::Float64(-1.0e30_f32 as f64),
                Value::Float64(-1.5),
                Value::Float64(-0.0),
                Value::Float64(0.0),
                Value::Float64(1.5),
                Value::Float64(1.0e30_f32 as f64),
                Value::Float64(f64::INFINITY),
                Value::Float64(f64::NAN),
                Value::Null,
            ],
            sort_key_order_preserving: true,
            sql_type: Some("FLOAT4"),
            sql_setup: None,
            sql_literals: vec![
                "'-Infinity'::float4",
                "-1.5::float4",
                "'-0.0'::float4",
                "'0.0'::float4",
                "1.5::float4",
                "'Infinity'::float4",
                "'NaN'::float4",
                "NULL",
            ],
        },
        DataType::Float8 => TypeSpec {
            samples: vec![
                Value::Float64(f64::NEG_INFINITY),
                Value::Float64(-1.0e300),
                Value::Float64(-1.5),
                Value::Float64(-0.0),
                Value::Float64(0.0),
                Value::Float64(1.5),
                Value::Float64(1.0e300),
                Value::Float64(f64::INFINITY),
                Value::Float64(f64::NAN),
                Value::Null,
            ],
            sort_key_order_preserving: true,
            sql_type: Some("FLOAT8"),
            sql_setup: None,
            sql_literals: vec![
                "'-Infinity'::float8",
                "-1.5::float8",
                "'-0.0'::float8",
                "'0.0'::float8",
                "1.5::float8",
                "'Infinity'::float8",
                "'NaN'::float8",
                "NULL",
            ],
        },
        DataType::Numeric => TypeSpec {
            samples: [
                "-Infinity",
                "-99999999999999999999.99",
                "-1.00",
                "-0.00",
                "0",
                "0.00",
                "1",
                "1.00",
                "1.000",
                "1.5",
                "10",
                "99999999999999999999.99",
                "Infinity",
                "NaN",
            ]
            .into_iter()
            .map(|s| Value::Numeric(PgNumeric::parse(s).unwrap()))
            .chain(std::iter::once(Value::Null))
            .collect(),
            sort_key_order_preserving: true,
            sql_type: Some("NUMERIC"),
            sql_setup: None,
            sql_literals: vec![
                "'-Infinity'::numeric",
                "-1.00::numeric",
                "-0.00::numeric",
                "0::numeric",
                "0.00::numeric",
                "1::numeric",
                "1.00::numeric",
                "1.5::numeric",
                "10::numeric",
                "'Infinity'::numeric",
                "'NaN'::numeric",
                "NULL",
            ],
        },
        DataType::Text => TypeSpec {
            samples: vec![
                Value::Text(String::new()),
                Value::Text("\x01".into()),
                Value::Text("0".into()),
                Value::Text("10".into()),
                Value::Text("2".into()),
                Value::Text("a".into()),
                Value::Text("a\x01b".into()),
                Value::Text("banana".into()),
                Value::Text("\u{1f980}".into()),
                Value::Null,
            ],
            sort_key_order_preserving: true,
            sql_type: Some("TEXT"),
            sql_setup: None,
            sql_literals: vec![
                "''", "'0'", "'10'", "'2'", "'a'", "'banana'", "'🦀'", "NULL",
            ],
        },
        DataType::Bytea => TypeSpec {
            samples: vec![
                Value::Bytea(vec![]),
                Value::Bytea(vec![0]),
                Value::Bytea(vec![0, 0]),
                Value::Bytea(vec![0, 1]),
                Value::Bytea(vec![0, 255]),
                Value::Bytea(vec![1]),
                Value::Bytea(vec![255]),
                Value::Null,
            ],
            sort_key_order_preserving: true,
            sql_type: Some("BYTEA"),
            sql_setup: None,
            sql_literals: vec![
                "'\\x'::bytea",
                "'\\x00'::bytea",
                "'\\x0000'::bytea",
                "'\\x0001'::bytea",
                "'\\x00ff'::bytea",
                "'\\x01'::bytea",
                "'\\xff'::bytea",
                "NULL",
            ],
        },
        DataType::Uuid => TypeSpec {
            samples: vec![
                Value::Uuid(Uuid::nil()),
                Value::Uuid(Uuid::parse_str("00000000-0000-0000-0000-000000000001").unwrap()),
                Value::Uuid(Uuid::parse_str("12345678-1234-5678-1234-567812345678").unwrap()),
                Value::Uuid(Uuid::max()),
                Value::Null,
            ],
            sort_key_order_preserving: true,
            sql_type: Some("UUID"),
            sql_setup: None,
            sql_literals: vec![
                "'00000000-0000-0000-0000-000000000000'::uuid",
                "'00000000-0000-0000-0000-000000000001'::uuid",
                "'12345678-1234-5678-1234-567812345678'::uuid",
                "'ffffffff-ffff-ffff-ffff-ffffffffffff'::uuid",
                "NULL",
            ],
        },
        DataType::Inet => TypeSpec {
            samples: [
                "0.0.0.0/0",
                "10.0.0.1",
                "10.0.0.1/24",
                "10.0.0.2/24",
                "192.168.1.1",
                "::/0",
                "::1",
                "2001:db8::1/64",
                "ffff:ffff:ffff:ffff:ffff:ffff:ffff:ffff",
            ]
            .into_iter()
            .map(|s| Value::Inet(PgInet::parse_inet(s).unwrap()))
            .chain(std::iter::once(Value::Null))
            .collect(),
            sort_key_order_preserving: true,
            sql_type: Some("INET"),
            sql_setup: None,
            sql_literals: vec![
                "'0.0.0.0/0'::inet",
                "'10.0.0.1/24'::inet",
                "'10.0.0.2/24'::inet",
                "'192.168.1.1'::inet",
                "'::1'::inet",
                "'2001:db8::1/64'::inet",
                "NULL",
            ],
        },
        DataType::Cidr => TypeSpec {
            samples: [
                "0.0.0.0/0",
                "10.0.0.0/8",
                "10.0.0.0/24",
                "192.168.1.0/24",
                "192.168.1.1/32",
                "::/0",
                "2001:db8::/64",
            ]
            .into_iter()
            .map(|s| Value::Inet(PgInet::parse_cidr(s).unwrap()))
            .chain(std::iter::once(Value::Null))
            .collect(),
            sort_key_order_preserving: true,
            sql_type: Some("CIDR"),
            sql_setup: None,
            sql_literals: vec![
                "'0.0.0.0/0'::cidr",
                "'10.0.0.0/8'::cidr",
                "'10.0.0.0/24'::cidr",
                "'192.168.1.0/24'::cidr",
                "'192.168.1.1/32'::cidr",
                "'2001:db8::/64'::cidr",
                "NULL",
            ],
        },
        DataType::Date => TypeSpec {
            samples: vec![
                Value::Date(i32::MIN),
                Value::Date(-719_162),
                Value::Date(-1),
                Value::Date(0),
                Value::Date(1),
                Value::Date(20_000),
                Value::Date(i32::MAX),
                Value::Null,
            ],
            sort_key_order_preserving: true,
            sql_type: Some("DATE"),
            sql_setup: None,
            sql_literals: vec![
                "'-infinity'::date",
                "'1969-12-31'::date",
                "'1970-01-01'::date",
                "'2024-06-15'::date",
                "'infinity'::date",
                "NULL",
            ],
        },
        DataType::Time => TypeSpec {
            samples: vec![
                Value::Time(0),
                Value::Time(1),
                Value::Time(45_296_789_000),
                Value::Time(86_400_000_000),
                Value::Null,
            ],
            sort_key_order_preserving: true,
            sql_type: Some("TIME"),
            sql_setup: None,
            sql_literals: vec![
                "'00:00:00'::time",
                "'00:00:00.000001'::time",
                "'12:34:56.789'::time",
                "'24:00:00'::time",
                "NULL",
            ],
        },
        DataType::Timetz => TypeSpec {
            samples: [
                "00:00:00+00",
                "12:00:00+02",
                "10:00:00+00",
                "08:00:00-02",
                "24:00:00+00",
            ]
            .into_iter()
            .map(|s| Value::Timetz(parse_timetz(s).unwrap()))
            .chain(std::iter::once(Value::Null))
            .collect(),
            sort_key_order_preserving: true,
            sql_type: Some("TIMETZ"),
            sql_setup: None,
            sql_literals: vec![
                "'00:00:00+00'::timetz",
                "'12:00:00+02'::timetz",
                "'10:00:00+00'::timetz",
                "'08:00:00-02'::timetz",
                "'24:00:00+00'::timetz",
                "NULL",
            ],
        },
        DataType::Timestamp => TypeSpec {
            samples: vec![
                Value::LocalTimestamp(i64::MIN),
                Value::LocalTimestamp(-1),
                Value::LocalTimestamp(0),
                Value::LocalTimestamp(1),
                Value::LocalTimestamp(1_700_000_000_000_000),
                Value::LocalTimestamp(i64::MAX),
                Value::Null,
            ],
            sort_key_order_preserving: true,
            sql_type: Some("TIMESTAMP"),
            sql_setup: None,
            sql_literals: vec![
                "'-infinity'::timestamp",
                "'1969-12-31 23:59:59.999999'::timestamp",
                "'1970-01-01 00:00:00'::timestamp",
                "'2023-11-14 22:13:20'::timestamp",
                "'infinity'::timestamp",
                "NULL",
            ],
        },
        DataType::Timestamptz => TypeSpec {
            samples: vec![
                Value::Timestamp(i64::MIN),
                Value::Timestamp(-1),
                Value::Timestamp(0),
                Value::Timestamp(1),
                Value::Timestamp(1_700_000_000_000_000),
                Value::Timestamp(i64::MAX),
                Value::Null,
            ],
            sort_key_order_preserving: true,
            sql_type: Some("TIMESTAMPTZ"),
            sql_setup: None,
            sql_literals: vec![
                "'-infinity'::timestamptz",
                "'1969-12-31 23:59:59.999999+00'::timestamptz",
                "'1970-01-01 00:00:00+00'::timestamptz",
                "'2023-11-14 22:13:20+00'::timestamptz",
                "'infinity'::timestamptz",
                "NULL",
            ],
        },
        DataType::Interval => TypeSpec {
            samples: [
                "-infinity",
                "-1 year",
                "0 seconds",
                "1 day",
                "24:00:00",
                "1 month",
                "30 days",
                "1 year 2 mons 3 days 04:05:06.789",
                "infinity",
            ]
            .into_iter()
            .map(|s| Value::Interval(PgInterval::parse(s).unwrap()))
            .chain(std::iter::once(Value::Null))
            .collect(),
            sort_key_order_preserving: true,
            sql_type: Some("INTERVAL"),
            sql_setup: None,
            sql_literals: vec![
                "'-infinity'::interval",
                "'-1 year'::interval",
                "'0 seconds'::interval",
                "'1 day'::interval",
                "'24:00:00'::interval",
                "'30 days'::interval",
                "'1 month'::interval",
                "'infinity'::interval",
                "NULL",
            ],
        },
        DataType::Jsonb => TypeSpec {
            samples: vec![
                Value::Jsonb(json!(null)),
                Value::Jsonb(json!(false)),
                Value::Jsonb(json!(true)),
                Value::Jsonb(json!(-1)),
                Value::Jsonb(json!(0)),
                Value::Jsonb(json!(1)),
                Value::Jsonb(json!(1.0)),
                Value::Jsonb(json!("")),
                Value::Jsonb(json!("a")),
                Value::Jsonb(json!([])),
                Value::Jsonb(json!([1, 2])),
                Value::Jsonb(json!({})),
                Value::Jsonb(json!({"a": 1})),
                Value::Null,
            ],
            // JSONB uses text keys; planner/ordered must never rely on key ordering.
            sort_key_order_preserving: false,
            sql_type: Some("JSONB"),
            sql_setup: None,
            sql_literals: vec![
                "'null'::jsonb",
                "'false'::jsonb",
                "'true'::jsonb",
                "'1'::jsonb",
                "'1.0'::jsonb",
                "'10'::jsonb",
                "'\"a\"'::jsonb",
                "'[]'::jsonb",
                "'{\"a\":1}'::jsonb",
                "NULL",
            ],
        },
        DataType::Vector(_) => TypeSpec {
            samples: vec![
                Value::Vector(vec![-10.0, 0.0, 0.0]),
                Value::Vector(vec![-1.0, 0.0, 0.0]),
                Value::Vector(vec![0.0, 0.0, 0.0]),
                Value::Vector(vec![2.0, 0.0, 0.0]),
                Value::Vector(vec![10.0, 0.0, 0.0]),
                Value::Null,
            ],
            // Vector uses text keys; planner/ordered must never rely on key ordering (#200).
            sort_key_order_preserving: false,
            sql_type: Some("VECTOR(3)"),
            sql_setup: None,
            sql_literals: vec![
                "'[-10,0,0]'::vector(3)",
                "'[-1,0,0]'::vector(3)",
                "'[0,0,0]'::vector(3)",
                "'[2,0,0]'::vector(3)",
                "'[10,0,0]'::vector(3)",
                "NULL",
            ],
        },
        DataType::TsVector => TypeSpec {
            samples: vec![
                Value::TsVector(TsVector::parse("").unwrap()),
                Value::TsVector(TsVector::parse("'a':1").unwrap()),
                Value::TsVector(TsVector::parse("'b':1").unwrap()),
                Value::TsVector(TsVector::parse("'a':1 'b':2").unwrap()),
                Value::Null,
            ],
            // TsVector compares by lexeme count first, while sort key is text; planner must not range-scan.
            sort_key_order_preserving: false,
            sql_type: Some("TSVECTOR"),
            sql_setup: None,
            sql_literals: vec![
                "''::tsvector",
                "'a:1'::tsvector",
                "'b:1'::tsvector",
                "'a:1 b:2'::tsvector",
                "NULL",
            ],
        },
        DataType::TsQuery => TypeSpec {
            samples: vec![
                Value::TsQuery(Box::new(TsQuery::parse("'a'").unwrap())),
                Value::TsQuery(Box::new(TsQuery::parse("'b'").unwrap())),
                Value::TsQuery(Box::new(TsQuery::parse("'a' & 'b'").unwrap())),
                Value::TsQuery(Box::new(TsQuery::parse("'a' | 'b'").unwrap())),
                Value::Null,
            ],
            // TsQuery compares by node count first, while sort key is text; planner must not range-scan.
            sort_key_order_preserving: false,
            sql_type: Some("TSQUERY"),
            sql_setup: None,
            sql_literals: vec![
                "'a'::tsquery",
                "'b'::tsquery",
                "'a & b'::tsquery",
                "'a | b'::tsquery",
                "NULL",
            ],
        },
        DataType::Spatial(constraint) => {
            let kind = constraint.kind;
            let ty = GeometryTypeConstraint::any(kind);
            let sql_type = match kind {
                SpatialKind::Geometry => "GEOMETRY",
                SpatialKind::Geography => "GEOGRAPHY",
            };
            TypeSpec {
                samples: [
                    "POINT(0 0)",
                    "POINT(1 2)",
                    "POINT(-10 20)",
                    "LINESTRING(0 0, 1 1)",
                ]
                .into_iter()
                .map(|wkt| Value::Spatial(SpatialValue::parse(wkt, &ty).unwrap()))
                .chain(std::iter::once(Value::Null))
                .collect(),
                sort_key_order_preserving: true,
                sql_type: Some(sql_type),
                sql_setup: Some("CREATE EXTENSION IF NOT EXISTS postgis"),
                sql_literals: match kind {
                    SpatialKind::Geometry => vec![
                        "'POINT(0 0)'::geometry",
                        "'POINT(1 2)'::geometry",
                        "'LINESTRING(0 0, 1 1)'::geometry",
                        "NULL",
                    ],
                    SpatialKind::Geography => vec![
                        "'POINT(0 0)'::geography",
                        "'POINT(1 2)'::geography",
                        "'LINESTRING(0 0, 1 1)'::geography",
                        "NULL",
                    ],
                },
            }
        }
        DataType::Composite(_) => TypeSpec {
            samples: vec![
                Value::Row(Box::new(Row::record(vec![
                    Value::Int64(1),
                    Value::Text("a".into()),
                ]))),
                Value::Row(Box::new(Row::record(vec![
                    Value::Int64(1),
                    Value::Text("b".into()),
                ]))),
                Value::Row(Box::new(Row::record(vec![Value::Int64(1), Value::Null]))),
                Value::Row(Box::new(Row::record(vec![
                    Value::Int64(2),
                    Value::Text("a".into()),
                ]))),
                Value::Row(Box::new(Row::record(vec![
                    Value::Null,
                    Value::Text("a".into()),
                ]))),
                Value::Row(Box::new(Row::record(vec![Value::Null, Value::Null]))),
                Value::Null,
            ],
            sort_key_order_preserving: true,
            sql_type: Some("inv_pair"),
            sql_setup: Some("CREATE TYPE inv_pair AS (a INT4, b TEXT)"),
            sql_literals: vec![
                "'(1,a)'::inv_pair",
                "'(1,b)'::inv_pair",
                "'(1,)'::inv_pair",
                "'(2,a)'::inv_pair",
                "'(,a)'::inv_pair",
                "'(,)'::inv_pair",
                "NULL",
            ],
        },
        DataType::Array(inner) => match inner.as_ref() {
            DataType::Int4 => TypeSpec {
                samples: vec![
                    Value::Array(vec![]),
                    Value::Array(vec![Value::Int64(1)]),
                    Value::Array(vec![Value::Int64(2)]),
                    Value::Array(vec![Value::Int64(10)]),
                    Value::Array(vec![Value::Int64(1), Value::Null]),
                    Value::Array(vec![Value::Null]),
                    Value::Null,
                ],
                sort_key_order_preserving: false,
                sql_type: Some("INT4[]"),
                sql_setup: None,
                sql_literals: vec![
                    "'{}'::int4[]",
                    "ARRAY[1]::int4[]",
                    "ARRAY[2]::int4[]",
                    "ARRAY[10]::int4[]",
                    "ARRAY[1, NULL]::int4[]",
                    "ARRAY[NULL]::int4[]",
                    "NULL",
                ],
            },
            DataType::Text => TypeSpec {
                samples: vec![
                    Value::Array(vec![]),
                    Value::Array(vec![Value::Text(String::new())]),
                    Value::Array(vec![Value::Text("a,b".into())]),
                    Value::Array(vec![Value::Text("NULL".into()), Value::Null]),
                    Value::Null,
                ],
                sort_key_order_preserving: false,
                sql_type: Some("TEXT[]"),
                sql_setup: None,
                sql_literals: vec![
                    "'{}'::text[]",
                    "ARRAY['']::text[]",
                    "ARRAY['a,b']::text[]",
                    "ARRAY['NULL', NULL]::text[]",
                    "NULL",
                ],
            },
            DataType::Numeric => TypeSpec {
                samples: vec![
                    Value::Array(vec![]),
                    Value::Array(vec![Value::Numeric(PgNumeric::parse("1").unwrap())]),
                    Value::Array(vec![Value::Numeric(PgNumeric::parse("1.00").unwrap())]),
                    Value::Array(vec![Value::Numeric(PgNumeric::parse("2").unwrap())]),
                    Value::Null,
                ],
                sort_key_order_preserving: false,
                sql_type: Some("NUMERIC[]"),
                sql_setup: None,
                sql_literals: vec![
                    "'{}'::numeric[]",
                    "ARRAY[1]::numeric[]",
                    "ARRAY[1.00]::numeric[]",
                    "ARRAY[2]::numeric[]",
                    "NULL",
                ],
            },
            _ => TypeSpec {
                samples: vec![Value::Array(vec![]), Value::Null],
                sort_key_order_preserving: false,
                sql_type: None,
                sql_setup: None,
                sql_literals: vec![],
            },
        },
        DataType::Shown(_) => TypeSpec {
            // `Shown` is a wire/display marker (VARCHAR, VOID, enums) stored as text.
            samples: vec![
                Value::Text(String::new()),
                Value::Text("alpha".into()),
                Value::Text("beta".into()),
                Value::Null,
            ],
            sort_key_order_preserving: true,
            sql_type: None,
            sql_setup: None,
            sql_literals: vec![],
        },
    }
}

/// Compile-time exhaustive tag for `DataType` (NO `_ =>` wildcard!) to verify `all_data_types()`
/// never omits a variant.
fn data_type_variant_tag(dt: &DataType) -> &'static str {
    match dt {
        DataType::Bool => "Bool",
        DataType::Int2 => "Int2",
        DataType::Int4 => "Int4",
        DataType::Int8 => "Int8",
        DataType::Oid => "Oid",
        DataType::Xid => "Xid",
        DataType::Float4 => "Float4",
        DataType::Float8 => "Float8",
        DataType::Numeric => "Numeric",
        DataType::Text => "Text",
        DataType::Bytea => "Bytea",
        DataType::Uuid => "Uuid",
        DataType::Inet => "Inet",
        DataType::Cidr => "Cidr",
        DataType::Date => "Date",
        DataType::Time => "Time",
        DataType::Timetz => "Timetz",
        DataType::Timestamp => "Timestamp",
        DataType::Timestamptz => "Timestamptz",
        DataType::Interval => "Interval",
        DataType::Jsonb => "Jsonb",
        DataType::Vector(_) => "Vector",
        DataType::TsVector => "TsVector",
        DataType::TsQuery => "TsQuery",
        DataType::Spatial(_) => "Spatial",
        DataType::Composite(_) => "Composite",
        DataType::Array(_) => "Array",
        DataType::Shown(_) => "Shown",
    }
}

/// Compile-time exhaustive tag classifier for `Value` (NO `_ =>` wildcard!).
/// Ensures row encode/decode preserves the exact runtime `Value` variant (catches #210, #289).
fn value_variant_tag(v: &Value) -> &'static str {
    match v {
        Value::Null => "Null",
        Value::Bool(_) => "Bool",
        Value::Int64(_) => "Int64",
        Value::Float64(_) => "Float64",
        Value::Numeric(_) => "Numeric",
        Value::Text(_) => "Text",
        Value::Bytea(_) => "Bytea",
        Value::Uuid(_) => "Uuid",
        Value::Inet(net) => {
            if net.is_cidr {
                "Cidr"
            } else {
                "Inet"
            }
        }
        Value::Timestamp(_) => "Timestamp",
        Value::LocalTimestamp(_) => "LocalTimestamp",
        Value::Date(_) => "Date",
        Value::Time(_) => "Time",
        Value::Timetz(_) => "Timetz",
        Value::Interval(_) => "Interval",
        Value::Jsonb(_) => "Jsonb",
        Value::Vector(_) => "Vector",
        Value::TsVector(_) => "TsVector",
        Value::TsQuery(_) => "TsQuery",
        Value::Spatial(s) => match s.kind() {
            SpatialKind::Geometry => "Geometry",
            SpatialKind::Geography => "Geography",
        },
        Value::Row(_) => "Row",
        Value::Array(_) => "Array",
        Value::NotLoaded { .. } => "NotLoaded",
    }
}

fn sort_key_of(v: &Value) -> Vec<u8> {
    let mut out = Vec::new();
    encode_sort_key(std::slice::from_ref(v), &mut out);
    assert_eq!(
        sort_key_value_len(&out),
        Some(out.len()),
        "sort_key_value_len must parse full encoded key for {v:?}"
    );
    out
}

#[test]
fn sort_key_equality_and_order_bijection_for_every_data_type() {
    let all = all_data_types();
    let seen_tags: std::collections::BTreeSet<&str> =
        all.iter().map(data_type_variant_tag).collect();
    assert_eq!(
        seen_tags.len(),
        28,
        "all_data_types() must include every DataType variant: {seen_tags:?}"
    );
    for dt in all {
        let spec = spec_for(&dt);
        let samples = &spec.samples;
        assert!(
            samples.len() >= 2,
            "{dt:?} must provide at least 2 sample values"
        );

        // 1. Verify `cmp_sql` / `Ord` / `PartialEq` axioms for ALL types (reflexive, antisymmetric, transitive).
        for (i, a) in samples.iter().enumerate() {
            assert_eq!(a.cmp(a), Ordering::Equal, "{dt:?}: reflexivity for {a:?}");
            assert_eq!(a, a, "{dt:?}: PartialEq reflexivity for {a:?}");
            if !a.is_null() {
                assert_eq!(
                    a.cmp_sql(a),
                    Some(Ordering::Equal),
                    "{dt:?}: cmp_sql reflexivity for {a:?}"
                );
            } else {
                assert_eq!(a.cmp_sql(a), None, "{dt:?}: NULL cmp_sql NULL must be None");
            }

            for (j, b) in samples.iter().enumerate() {
                let ord_ab = a.cmp(b);
                let ord_ba = b.cmp(a);
                assert_eq!(
                    ord_ab,
                    ord_ba.reverse(),
                    "{dt:?}: antisymmetry failed for [{i}]={a:?} vs [{j}]={b:?}"
                );
                assert_eq!(
                    a == b,
                    ord_ab == Ordering::Equal,
                    "{dt:?}: PartialEq/Ord mismatch for {a:?} vs {b:?}"
                );
                if !a.is_null() && !b.is_null() {
                    assert_eq!(
                        a.cmp_sql(b),
                        Some(ord_ab),
                        "{dt:?}: cmp_sql/Ord mismatch for {a:?} vs {b:?}"
                    );
                }

                // 2. Sort-key bijection for every order-preserving type (including NULLS LAST & PG NaN > +Inf).
                if spec.sort_key_order_preserving {
                    let ka = sort_key_of(a);
                    let kb = sort_key_of(b);
                    assert_eq!(
                        ka.cmp(&kb),
                        ord_ab,
                        "{dt:?}: sort_key order disagrees with cmp_sql/Ord for {a:?} ({ka:02x?}) vs {b:?} ({kb:02x?})"
                    );
                    assert_eq!(
                        ka == kb,
                        a == b,
                        "{dt:?}: sort_key equality disagrees with Eq for {a:?} vs {b:?}"
                    );
                } else {
                    // Even for non-sorted types, sort_key_value_len must parse cleanly.
                    let _ = sort_key_of(a);
                }

                // Transitivity across triples
                for c in samples {
                    if ord_ab != Ordering::Greater && b.cmp(c) != Ordering::Greater {
                        assert_ne!(
                            a.cmp(c),
                            Ordering::Greater,
                            "{dt:?}: transitivity violated for {a:?} <= {b:?} <= {c:?}"
                        );
                    }
                }
            }
        }
    }

    // Explicit PG 18 spot-checks for famous past regressions:
    // -0.0 == +0.0 and NaN == NaN > +Inf (#241, #270)
    assert_eq!(
        sort_key_of(&Value::Float64(-0.0)),
        sort_key_of(&Value::Float64(0.0))
    );
    assert!(sort_key_of(&Value::Float64(f64::INFINITY)) < sort_key_of(&Value::Float64(f64::NAN)));
    assert_eq!(
        sort_key_of(&Value::Float64(f64::NAN)),
        sort_key_of(&Value::Float64(-f64::NAN))
    );
    // Numeric trailing decimals: 1 == 1.00 == 1.000 and -0.00 == 0 (#241, #270)
    assert_eq!(
        sort_key_of(&Value::Numeric(PgNumeric::parse("1").unwrap())),
        sort_key_of(&Value::Numeric(PgNumeric::parse("1.00").unwrap()))
    );
    assert_eq!(
        sort_key_of(&Value::Numeric(PgNumeric::parse("-0.00").unwrap())),
        sort_key_of(&Value::Numeric(PgNumeric::parse("0").unwrap()))
    );
    assert!(
        sort_key_of(&Value::Numeric(PgNumeric::parse("Infinity").unwrap()))
            < sort_key_of(&Value::Numeric(PgNumeric::parse("NaN").unwrap()))
    );
    // Interval: 1 day == 24:00:00 and 1 month == 30 days
    assert_eq!(
        sort_key_of(&Value::Interval(PgInterval::parse("1 day").unwrap())),
        sort_key_of(&Value::Interval(PgInterval::parse("24:00:00").unwrap()))
    );
}

#[test]
fn row_encode_decode_preserves_values_and_runtime_tags_for_every_data_type() {
    for dt in all_data_types() {
        let spec = spec_for(&dt);
        // Pack all sample values for this type into one row, surrounded by sentinel columns.
        let mut row = Vec::with_capacity(spec.samples.len() + 2);
        row.push(Value::Text("head".into()));
        row.extend(spec.samples.clone());
        row.push(Value::Int64(42));

        let mut col_types = Vec::with_capacity(row.len());
        col_types.push(DataType::Text);
        col_types.extend(std::iter::repeat_n(dt.clone(), spec.samples.len()));
        col_types.push(DataType::Int8);
        let columns: Vec<ColumnDef> = col_types
            .into_iter()
            .enumerate()
            .map(|(i, data_type)| ColumnDef {
                comment: None,
                name: format!("c{i}"),
                data_type,
                nullable: true,
                primary_key: false,
                unique: false,
                auto_increment: false,
                default_expr: None,
                check_expr: None,
                references: None,
                numeric_precision: None,
                numeric_scale: None,
                type_display: None,
                is_domain: false,
                char_max_length: None,
                generated_expr: None,
                identity: None,
                sequence_options: None,
                missing: None,
                missing_value: None,
            })
            .collect();
        let schema = TableSchema::from_create(1, "t".into(), columns, Vec::new()).unwrap();
        let decoder = RowDecoder::new(&schema);

        let encoded = encode_row(&row);
        let decoded = decoder
            .decode(&encoded)
            .unwrap_or_else(|e| panic!("{dt:?}: decode: {e}"));
        assert_eq!(decoded.len(), row.len(), "{dt:?}: column count");

        for (idx, (orig, got)) in row.iter().zip(&decoded).enumerate() {
            assert_eq!(
                value_variant_tag(got),
                value_variant_tag(orig),
                "{dt:?} col {idx}: Value variant tag changed ({orig:?} -> {got:?})"
            );
            assert_eq!(got, orig, "{dt:?} col {idx}: value changed");
            if !orig.is_null() {
                assert_eq!(
                    got.to_column_text(&dt),
                    orig.to_column_text(&dt),
                    "{dt:?} col {idx}: formatted text changed"
                );
            }

            // Single-column projection decode must match full decode
            let single = decoder
                .decode_single(&encoded, idx)
                .unwrap_or_else(|e| panic!("{dt:?} col {idx}: decode_single: {e}"));
            assert_eq!(value_variant_tag(&single), value_variant_tag(orig));
            assert_eq!(&single, orig, "{dt:?} col {idx}: decode_single mismatch");
        }

        // Masked decode (every other column) must match full decode on selected columns.
        let mask: Vec<bool> = (0..row.len()).map(|i| i % 2 == 1).collect();
        let mut masked_out = vec![Value::Null; row.len()];
        decoder
            .decode_into_mask(&encoded, &mask, row.len(), &mut masked_out)
            .unwrap_or_else(|e| panic!("{dt:?}: decode_into_mask: {e}"));
        for (idx, (orig, got)) in row.iter().zip(&masked_out).enumerate() {
            if mask[idx] {
                assert_eq!(value_variant_tag(got), value_variant_tag(orig));
                assert_eq!(got, orig, "{dt:?} col {idx}: masked decode mismatch");
            }
        }
    }
}

fn run_rows(sess: &mut Session, sql: &str) -> Vec<Vec<String>> {
    let res = sess
        .execute_sql(sql)
        .unwrap_or_else(|e| panic!("SQL failed: {sql}\nerror: {e}"));
    let qr = &res[0];
    qr.rows
        .iter()
        .map(|r| {
            r.iter()
                .zip(&qr.columns)
                .map(|(v, col)| {
                    if v.is_null() {
                        "<NULL>".to_string()
                    } else {
                        format!(
                            "{}:{}",
                            col.data_type.pg_oid(),
                            v.to_column_text(&col.data_type)
                        )
                    }
                })
                .collect()
        })
        .collect()
}

fn explain_text(sess: &mut Session, sql: &str) -> String {
    let exp = sess
        .execute_sql(&format!("EXPLAIN {sql}"))
        .unwrap_or_else(|e| panic!("EXPLAIN failed: {sql}\nerror: {e}"));
    exp[0]
        .rows
        .iter()
        .map(|r| r[0].to_pg_text())
        .collect::<Vec<_>>()
        .join("\n")
}

fn assert_indexed_matches_seq(
    label: &str,
    sql_type: &str,
    setup: Option<&str>,
    literals: &[&str],
    expect_index_range_scan: bool,
    expect_ordered_limit_pushdown: bool,
) {
    let mut sess = test_session();
    if let Some(ddl) = setup {
        sess.execute_sql(ddl)
            .unwrap_or_else(|e| panic!("{label}: setup failed: {e}"));
    }
    sess.execute_sql(&format!(
        "CREATE TABLE seq_t (id INT4 PRIMARY KEY, v {sql_type});
         CREATE TABLE idx_t (id INT4 PRIMARY KEY, v {sql_type});
         CREATE INDEX idx_t_v ON idx_t (v);"
    ))
    .unwrap_or_else(|e| panic!("{label}: create tables failed: {e}"));

    for (i, lit) in literals.iter().enumerate() {
        let id = i as i32 + 1;
        for tbl in ["seq_t", "idx_t"] {
            sess.execute_sql(&format!("INSERT INTO {tbl} VALUES ({id}, {lit})"))
                .unwrap_or_else(|e| panic!("{label}: insert {lit} into {tbl} failed: {e}"));
        }
    }

    let non_null: Vec<&str> = literals
        .iter()
        .copied()
        .filter(|l| !l.eq_ignore_ascii_case("NULL"))
        .collect();

    // Verify EXPLAIN genuinely exercises the index on key-ordered types (never silently SeqScan vs SeqScan).
    if expect_index_range_scan {
        let eq_plan = explain_text(
            &mut sess,
            &format!("SELECT id, v FROM idx_t WHERE v = {}", non_null[0]),
        );
        assert!(
            eq_plan.contains("IndexScan") || eq_plan.contains("KeyLookup"),
            "{label}: expected IndexScan/KeyLookup for `v = {}`, got:\n{eq_plan}",
            non_null[0]
        );
        let range_plan = explain_text(
            &mut sess,
            &format!("SELECT id, v FROM idx_t WHERE v > {}", non_null[0]),
        );
        assert!(
            range_plan.contains("IndexRangeScan"),
            "{label}: expected IndexRangeScan for `v > {}`, got:\n{range_plan}",
            non_null[0]
        );
        if expect_ordered_limit_pushdown {
            let lim_plan =
                explain_text(&mut sess, "SELECT id, v FROM idx_t ORDER BY v ASC LIMIT 2");
            assert!(
                lim_plan.contains("IndexRangeScan") && lim_plan.contains("LIMIT pushdown"),
                "{label}: expected ordered IndexRangeScan LIMIT pushdown, got:\n{lim_plan}"
            );
        }
    }

    // Equality and range predicates for every sample literal
    for lit in &non_null {
        for op in ["=", "<", "<=", ">", ">="] {
            let q_seq = format!("SELECT id, v FROM seq_t WHERE v {op} {lit} ORDER BY id");
            let q_idx = format!("SELECT id, v FROM idx_t WHERE v {op} {lit} ORDER BY id");
            assert_eq!(
                run_rows(&mut sess, &q_idx),
                run_rows(&mut sess, &q_seq),
                "{label}: mismatch for `v {op} {lit}`"
            );
        }
    }

    // IN list (2-element list to exercise KeyLookup + full list)
    let in_list = non_null.join(", ");
    let two_in = non_null
        .iter()
        .take(2)
        .copied()
        .collect::<Vec<_>>()
        .join(", ");
    for q in [
        format!("SELECT id, v FROM {{T}} WHERE v IN ({in_list}) ORDER BY id"),
        format!("SELECT id, v FROM {{T}} WHERE v IN ({two_in}) ORDER BY id"),
        format!(
            "SELECT id, v FROM {{T}} WHERE v IN ({}) ORDER BY id",
            non_null
                .iter()
                .step_by(2)
                .copied()
                .collect::<Vec<_>>()
                .join(", ")
        ),
        "SELECT id, v FROM {T} WHERE v IS NULL ORDER BY id".into(),
        "SELECT id, v FROM {T} WHERE v IS NOT NULL ORDER BY id".into(),
        "SELECT id, v FROM {T} ORDER BY v ASC, id ASC".into(),
        "SELECT id, v FROM {T} ORDER BY v DESC, id ASC".into(),
        "SELECT id, v FROM {T} ORDER BY v ASC, id ASC LIMIT 3".into(),
        "SELECT id, v FROM {T} ORDER BY v DESC, id ASC LIMIT 3".into(),
    ] {
        let q_seq = q.replace("{T}", "seq_t");
        let q_idx = q.replace("{T}", "idx_t");
        assert_eq!(
            run_rows(&mut sess, &q_idx),
            run_rows(&mut sess, &q_seq),
            "{label}: mismatch for `{q}`"
        );
    }
}

#[test]
fn indexed_and_sequential_scans_are_identical_for_every_data_type() {
    for dt in all_data_types() {
        let spec = spec_for(&dt);
        let Some(sql_type) = spec.sql_type else {
            continue;
        };
        let expect_ordered_limit = spec.sort_key_order_preserving
            && !matches!(dt, DataType::Spatial(_) | DataType::Composite(_));
        assert_indexed_matches_seq(
            &format!("{dt:?}"),
            sql_type,
            spec.sql_setup,
            &spec.sql_literals,
            spec.sort_key_order_preserving,
            expect_ordered_limit,
        );
    }

    // Non-alphabetical ENUM ordering (#305): declaration order ('z_low' < 'a_high' < 'm_med')
    // disagrees with text sort ('a_high' < 'm_med' < 'z_low').
    assert_indexed_matches_seq(
        "ENUM(non-alphabetical)",
        "prio",
        Some("CREATE TYPE prio AS ENUM ('z_low', 'a_high', 'm_med')"),
        &["'z_low'::prio", "'a_high'::prio", "'m_med'::prio", "NULL"],
        false,
        false,
    );

    // Composite containing a non-key-ordered field (JSONB) must not use range-scan on sort keys.
    assert_indexed_matches_seq(
        "Composite(with JSONB)",
        "box_json",
        Some("CREATE TYPE box_json AS (j JSONB, k INT4)"),
        &[
            "ROW('1'::jsonb, 1)::box_json",
            "ROW('2'::jsonb, 1)::box_json",
            "ROW('10'::jsonb, 1)::box_json",
            "ROW('\"a\"'::jsonb, 1)::box_json",
            "NULL",
        ],
        false,
        false,
    );
}

#[test]
fn non_key_ordered_types_never_use_index_range_scan() {
    let mut sess = test_session();
    sess.execute_sql(
        "CREATE TYPE prio AS ENUM ('z_low', 'a_high', 'm_med');
         CREATE TYPE box_json AS (j JSONB, k INT4);
         CREATE TABLE t (
            id INT4 PRIMARY KEY,
            jb JSONB,
            vec VECTOR(3),
            tsv TSVECTOR,
            tsq TSQUERY,
            arr INT4[],
            p prio,
            bj box_json
        );
        CREATE INDEX idx_jb ON t (jb);
        CREATE INDEX idx_vec ON t (vec);
        CREATE INDEX idx_tsv ON t (tsv);
        CREATE INDEX idx_tsq ON t (tsq);
        CREATE INDEX idx_arr ON t (arr);
        CREATE INDEX idx_p ON t (p);
        CREATE INDEX idx_bj ON t (bj);",
    )
    .unwrap();

    for (col, predicate) in [
        ("jb", "jb > '1'::jsonb"),
        ("vec", "vec > '[2,0,0]'::vector(3)"),
        ("tsv", "tsv > 'b:1'::tsvector"),
        ("tsq", "tsq > 'b'::tsquery"),
        ("arr", "arr > ARRAY[2]::int4[]"),
        ("p", "p > 'a_high'::prio"),
        ("bj", "bj > '(1,1)'::box_json"),
    ] {
        let range_plan = explain_text(&mut sess, &format!("SELECT id FROM t WHERE {predicate}"));
        assert!(
            !range_plan.contains("IndexRangeScan"),
            "non-key-ordered predicate `{predicate}` must not use IndexRangeScan:\n{range_plan}"
        );
        let order_plan = explain_text(
            &mut sess,
            &format!("SELECT id FROM t ORDER BY {col} ASC LIMIT 2"),
        );
        assert!(
            !order_plan.contains("IndexRangeScan"),
            "non-key-ordered ORDER BY `{col}` LIMIT must not use IndexRangeScan:\n{order_plan}"
        );
    }
}
