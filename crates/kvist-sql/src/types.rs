use std::borrow::Cow;
use std::cmp::Ordering;
use std::fmt;

use chrono::NaiveDate;
use kvist_store::ValueReader;
use serde::{Deserialize, Serialize};
use uuid::Uuid;

use crate::clock::{PgTimeTz, Problem, clock, digits, parse_time, parse_timetz, zone_offset};
use crate::columns::LazyFilter;
use crate::composite::{CompositeSchema, Row, RowType, cast_to_row};
use crate::encoding::{encode_hex, parse_bytea};
use crate::error::{SqlError, SqlResult};
use crate::format;
use crate::geo::functions::to_spatial;
use crate::geo::{GeometryTypeConstraint, SpatialKind, SpatialValue};
use crate::interval::{MICROS_PER_DAY, PgInterval};
use crate::json_number;
use crate::net::{PGSQL_AF_INET, PGSQL_AF_INET6, PgInet};
use crate::numeric::PgNumeric;
use crate::time_zone;
use crate::tsearch::{TsQuery, TsVector};

/// PostgreSQL-compatible SQL data types (80/20 + JSONB + Vector + exact Numeric + Interval).
#[derive(Debug, Clone, PartialEq, Eq, Hash, Serialize, Deserialize)]
pub enum DataType {
    Bool,
    Int2,
    Int4,
    Int8,
    Float4,
    Float8,
    Numeric,
    Text,
    Bytea,
    Uuid,
    Inet,
    Cidr,
    Date,
    Time,
    Timetz,
    Timestamp,
    Timestamptz,
    Interval,
    Jsonb,
    Vector(usize),
    TsVector,
    TsQuery,
    /// `geometry` or `geography`, with its modifiers.
    Spatial(GeometryTypeConstraint),
    /// A type made with `CREATE TYPE ... AS (...)`, or `record`.
    Composite(RowType),
    Array(Box<DataType>),
    /// An unsigned `int4`: the number of a row in the catalog.
    Oid,
    /// A PostgreSQL transaction identifier (unsigned 32-bit).
    Xid,
    /// Never the type of a value: for finding out which columns of a query have a type of their
    /// own that is stored as `text`.
    #[serde(skip)]
    Shown(ShownType),
}

/// The OIDs of a type and of its array type.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub struct ShownType {
    pub oid: i32,
    pub array: i32,
}

impl ShownType {
    pub const VARCHAR: Self = Self {
        oid: 1043,
        array: 1015,
    };
    pub const VOID: Self = Self {
        oid: 2278,
        array: 0,
    };
    pub const INT2VECTOR: Self = Self {
        oid: 22,
        array: 1006,
    };
    pub const OIDVECTOR: Self = Self {
        oid: 30,
        array: 1013,
    };

    /// The type of a column of the catalog that is a list like `1 2`. Kvist has an array there.
    pub(crate) fn of_vector_column(name: &str) -> Option<Self> {
        let is_one_of = |names: &[&str]| names.iter().any(|n| n.eq_ignore_ascii_case(name));
        if is_one_of(&["indkey", "indoption", "tgattr", "stxkeys", "partattrs"]) {
            Some(Self::INT2VECTOR)
        } else if is_one_of(&[
            "indclass",
            "indcollation",
            "proargtypes",
            "partclass",
            "partcollation",
        ]) {
            Some(Self::OIDVECTOR)
        } else {
            None
        }
    }

    pub(crate) fn is_vector(self) -> bool {
        is_vector_oid(self.oid)
    }

    /// This type, or an array of it if `t` is one.
    #[deny(clippy::wildcard_enum_match_arm)]
    pub(crate) fn of(self, t: &DataType) -> DataType {
        match t {
            DataType::Array(_) => DataType::Array(Box::new(DataType::Shown(self))),
            DataType::Bool
            | DataType::Int2
            | DataType::Int4
            | DataType::Int8
            | DataType::Float4
            | DataType::Float8
            | DataType::Numeric
            | DataType::Text
            | DataType::Bytea
            | DataType::Uuid
            | DataType::Inet
            | DataType::Cidr
            | DataType::Date
            | DataType::Time
            | DataType::Timetz
            | DataType::Timestamp
            | DataType::Timestamptz
            | DataType::Interval
            | DataType::Jsonb
            | DataType::Vector(_)
            | DataType::TsVector
            | DataType::TsQuery
            | DataType::Spatial(_)
            | DataType::Composite(_)
            | DataType::Oid
            | DataType::Xid
            | DataType::Shown(_) => DataType::Shown(self),
        }
    }
}

/// Whether this is `int2vector` or `oidvector`. PostgreSQL shows them like `1 2`, and counts from 0.
pub fn is_vector_oid(oid: i32) -> bool {
    [ShownType::INT2VECTOR.oid, ShownType::OIDVECTOR.oid].contains(&oid)
}

/// The text of a list that is an `int2vector` or `oidvector` in PostgreSQL.
pub fn vector_text(items: &[Value]) -> String {
    let items: Vec<String> = items.iter().map(Value::to_pg_text).collect();
    items.join(" ")
}

/// PostGIS types have no fixed OIDs. These are below those of enums.
const GEOMETRY_OID: i32 = 499_000;
const GEOMETRY_ARRAY_OID: i32 = 499_001;
const GEOGRAPHY_OID: i32 = 499_002;
const GEOGRAPHY_ARRAY_OID: i32 = 499_003;

impl DataType {
    /// `geometry` without modifiers.
    pub const GEOMETRY: Self = Self::Spatial(GeometryTypeConstraint::any(SpatialKind::Geometry));
    /// `geography` without modifiers.
    pub const GEOGRAPHY: Self = Self::Spatial(GeometryTypeConstraint::any(SpatialKind::Geography));

    /// The PostGIS type that this one, or its items, are of.
    #[deny(clippy::wildcard_enum_match_arm)]
    pub fn spatial(&self) -> Option<&GeometryTypeConstraint> {
        match self {
            Self::Spatial(t) => Some(t),
            Self::Array(inner) => inner.spatial(),
            Self::Bool
            | Self::Int2
            | Self::Int4
            | Self::Int8
            | Self::Float4
            | Self::Float8
            | Self::Numeric
            | Self::Text
            | Self::Bytea
            | Self::Uuid
            | Self::Inet
            | Self::Cidr
            | Self::Date
            | Self::Time
            | Self::Timetz
            | Self::Timestamp
            | Self::Timestamptz
            | Self::Interval
            | Self::Jsonb
            | Self::Vector(_)
            | Self::TsVector
            | Self::TsQuery
            | Self::Composite(_)
            | Self::Oid
            | Self::Xid
            | Self::Shown(_) => None,
        }
    }

    /// The composite type that this one, or its items, are of.
    #[deny(clippy::wildcard_enum_match_arm)]
    pub fn composite(&self) -> Option<&RowType> {
        match self {
            Self::Composite(ty) => Some(ty),
            Self::Array(inner) => inner.composite(),
            Self::Bool
            | Self::Int2
            | Self::Int4
            | Self::Int8
            | Self::Float4
            | Self::Float8
            | Self::Numeric
            | Self::Text
            | Self::Bytea
            | Self::Uuid
            | Self::Inet
            | Self::Cidr
            | Self::Date
            | Self::Time
            | Self::Timetz
            | Self::Timestamp
            | Self::Timestamptz
            | Self::Interval
            | Self::Jsonb
            | Self::Vector(_)
            | Self::TsVector
            | Self::TsQuery
            | Self::Spatial(_)
            | Self::Oid
            | Self::Xid
            | Self::Shown(_) => None,
        }
    }

    /// The type as it is after a composite type has lost a field.
    #[deny(clippy::wildcard_enum_match_arm)]
    pub(crate) fn without_field(&self, of: &CompositeSchema, position: usize) -> Self {
        match self {
            Self::Composite(ty) => Self::Composite(ty.without_field(of, position)),
            Self::Array(item) => Self::Array(Box::new(item.without_field(of, position))),
            Self::Bool
            | Self::Int2
            | Self::Int4
            | Self::Int8
            | Self::Float4
            | Self::Float8
            | Self::Numeric
            | Self::Text
            | Self::Bytea
            | Self::Uuid
            | Self::Inet
            | Self::Cidr
            | Self::Date
            | Self::Time
            | Self::Timetz
            | Self::Timestamp
            | Self::Timestamptz
            | Self::Interval
            | Self::Jsonb
            | Self::Vector(_)
            | Self::TsVector
            | Self::TsQuery
            | Self::Spatial(_)
            | Self::Oid
            | Self::Xid
            | Self::Shown(_) => self.clone(),
        }
    }

    /// For comparisons, where the modifiers of a PostGIS type do not matter.
    #[deny(clippy::wildcard_enum_match_arm)]
    pub fn without_spatial_modifiers(&self) -> Self {
        match self {
            Self::Spatial(t) => Self::Spatial(GeometryTypeConstraint::any(t.kind)),
            Self::Array(inner) => Self::Array(Box::new(inner.without_spatial_modifiers())),
            Self::Bool
            | Self::Int2
            | Self::Int4
            | Self::Int8
            | Self::Float4
            | Self::Float8
            | Self::Numeric
            | Self::Text
            | Self::Bytea
            | Self::Uuid
            | Self::Inet
            | Self::Cidr
            | Self::Date
            | Self::Time
            | Self::Timetz
            | Self::Timestamp
            | Self::Timestamptz
            | Self::Interval
            | Self::Jsonb
            | Self::Vector(_)
            | Self::TsVector
            | Self::TsQuery
            | Self::Composite(_)
            | Self::Oid
            | Self::Xid
            | Self::Shown(_) => self.clone(),
        }
    }

    /// Standard PostgreSQL type OID from `pg_type.dat`.
    #[deny(clippy::wildcard_enum_match_arm)]
    pub fn pg_oid(&self) -> i32 {
        match self {
            Self::Bool => 16,
            Self::Bytea => 17,
            Self::Int8 => 20,
            Self::Int2 => 21,
            Self::Int4 => 23,
            Self::Oid => 26,
            Self::Xid => 28,
            Self::Text => 25,
            Self::Shown(t) => t.oid,
            Self::Cidr => 650,
            Self::Float4 => 700,
            Self::Float8 => 701,
            Self::Inet => 869,
            Self::Date => 1082,
            Self::Time => 1083,
            Self::Timetz => 1266,
            Self::Timestamp => 1114,
            Self::Timestamptz => 1184,
            Self::Interval => 1186,
            Self::Numeric => 1700,
            Self::Uuid => 2950,
            Self::Jsonb => 3802,
            Self::TsVector => 3614,
            Self::TsQuery => 3615,
            Self::Spatial(t) => match t.kind {
                SpatialKind::Geometry => GEOMETRY_OID,
                SpatialKind::Geography => GEOGRAPHY_OID,
            },
            Self::Composite(ty) => crate::pg_catalog::composite_type_oid(ty) as i32,
            Self::Vector(_) => 25, // Transmitted as PG text `[0.1,0.2,...]` for zero-driver-setup compatibility
            Self::Array(inner) => match inner.as_ref() {
                Self::Bool => 1000,
                Self::Bytea => 1001,
                Self::Cidr => 651,
                Self::Int2 => 1005,
                Self::Int4 => 1007,
                Self::Oid => 1028,
                Self::Xid => 1011,
                Self::Text => 1009,
                Self::Int8 => 1016,
                Self::Float4 => 1021,
                Self::Float8 => 1022,
                Self::Inet => 1041,
                Self::Date => 1182,
                Self::Time => 1183,
                Self::Timetz => 1270,
                Self::Timestamp => 1115,
                Self::Timestamptz => 1185,
                Self::Interval => 1187,
                Self::Numeric => 1231,
                Self::Uuid => 2951,
                Self::Jsonb => 3807,
                Self::TsVector => 3643,
                Self::TsQuery => 3645,
                Self::Spatial(t) => match t.kind {
                    SpatialKind::Geometry => GEOMETRY_ARRAY_OID,
                    SpatialKind::Geography => GEOGRAPHY_ARRAY_OID,
                },
                Self::Composite(ty) => crate::pg_catalog::composite_array_type_oid(ty) as i32,
                Self::Shown(_) | Self::Vector(_) | Self::Array(_) => 1009,
            },
        }
    }

    #[deny(clippy::wildcard_enum_match_arm)]
    pub fn pg_type_size(&self) -> i16 {
        match self {
            Self::Bool => 1,
            Self::Int2 => 2,
            Self::Int4 | Self::Oid | Self::Xid | Self::Float4 | Self::Date => 4,
            Self::Int8 | Self::Float8 | Self::Time | Self::Timestamp | Self::Timestamptz => 8,
            Self::Timetz => 12,
            Self::Uuid | Self::Interval => 16,
            Self::Numeric
            | Self::Text
            | Self::Bytea
            | Self::Inet
            | Self::Cidr
            | Self::Jsonb
            | Self::Vector(_)
            | Self::TsVector
            | Self::TsQuery
            | Self::Spatial(_)
            | Self::Composite(_)
            | Self::Array(_)
            | Self::Shown(_) => -1,
        }
    }

    #[deny(clippy::wildcard_enum_match_arm)]
    pub fn pg_name(&self) -> String {
        match self {
            Self::Bool => "bool".into(),
            Self::Int2 => "int2".into(),
            Self::Int4 => "int4".into(),
            Self::Oid => "oid".into(),
            Self::Xid => "xid".into(),
            Self::Int8 => "int8".into(),
            Self::Float4 => "float4".into(),
            Self::Float8 => "float8".into(),
            Self::Numeric => "numeric".into(),
            Self::Text | Self::Shown(_) => "text".into(),
            Self::Bytea => "bytea".into(),
            Self::Uuid => "uuid".into(),
            Self::Inet => "inet".into(),
            Self::Cidr => "cidr".into(),
            Self::Date => "date".into(),
            Self::Time => "time".into(),
            Self::Timetz => "timetz".into(),
            Self::Timestamp => "timestamp".into(),
            Self::Timestamptz => "timestamptz".into(),
            Self::Interval => "interval".into(),
            Self::Jsonb => "jsonb".into(),
            Self::TsVector => "tsvector".into(),
            Self::TsQuery => "tsquery".into(),
            Self::Vector(0) => "vector".into(),
            Self::Vector(d) => format!("vector({d})"),
            Self::Spatial(t) => t.kind.name().into(),
            Self::Composite(ty) => ty.name().into(),
            Self::Array(inner) => format!("_{}", inner.pg_name()),
        }
    }

    #[deny(clippy::wildcard_enum_match_arm)]
    pub fn pg_display_name(&self) -> String {
        match self {
            Self::Bool => "boolean".into(),
            Self::Int2 => "smallint".into(),
            Self::Int4 => "integer".into(),
            Self::Oid => "oid".into(),
            Self::Xid => "xid".into(),
            Self::Int8 => "bigint".into(),
            Self::Float4 => "real".into(),
            Self::Float8 => "double precision".into(),
            Self::Numeric => "numeric".into(),
            Self::Shown(ShownType::VARCHAR) => "character varying".into(),
            Self::Text | Self::Shown(_) => "text".into(),
            Self::Bytea => "bytea".into(),
            Self::Uuid => "uuid".into(),
            Self::Inet => "inet".into(),
            Self::Cidr => "cidr".into(),
            Self::Date => "date".into(),
            Self::Time => "time without time zone".into(),
            Self::Timetz => "time with time zone".into(),
            Self::Timestamp => "timestamp without time zone".into(),
            Self::Timestamptz => "timestamp with time zone".into(),
            Self::Interval => "interval".into(),
            Self::Jsonb => "jsonb".into(),
            Self::TsVector => "tsvector".into(),
            Self::TsQuery => "tsquery".into(),
            Self::Vector(0) => "vector".into(),
            Self::Vector(d) => format!("vector({d})"),
            // Like that of NUMERIC, this is without modifiers.
            Self::Spatial(t) => t.kind.name().into(),
            Self::Composite(ty) => ty.display_name(),
            Self::Array(inner) => format!("{}[]", inner.pg_display_name()),
        }
    }

    pub fn from_pg_oid(oid: i32) -> Self {
        match oid {
            16 => Self::Bool,
            17 => Self::Bytea,
            20 => Self::Int8,
            21 => Self::Int2,
            23 => Self::Int4,
            26 => Self::Oid,
            28 => Self::Xid,
            650 => Self::Cidr,
            700 => Self::Float4,
            701 => Self::Float8,
            869 => Self::Inet,
            1082 => Self::Date,
            1083 => Self::Time,
            1266 => Self::Timetz,
            1114 => Self::Timestamp,
            1184 => Self::Timestamptz,
            1186 => Self::Interval,
            1700 => Self::Numeric,
            2950 => Self::Uuid,
            3802 | 114 => Self::Jsonb,
            3614 => Self::TsVector,
            3615 => Self::TsQuery,
            651 => Self::Array(Box::new(Self::Cidr)),
            1000 => Self::Array(Box::new(Self::Bool)),
            1001 => Self::Array(Box::new(Self::Bytea)),
            1005 => Self::Array(Box::new(Self::Int2)),
            1007 => Self::Array(Box::new(Self::Int4)),
            1009 | 1015 | 4073 => Self::Array(Box::new(Self::Text)),
            1016 => Self::Array(Box::new(Self::Int8)),
            1021 => Self::Array(Box::new(Self::Float4)),
            1022 => Self::Array(Box::new(Self::Float8)),
            1041 => Self::Array(Box::new(Self::Inet)),
            1115 => Self::Array(Box::new(Self::Timestamp)),
            1182 => Self::Array(Box::new(Self::Date)),
            1183 => Self::Array(Box::new(Self::Time)),
            1270 => Self::Array(Box::new(Self::Timetz)),
            1185 => Self::Array(Box::new(Self::Timestamptz)),
            1187 => Self::Array(Box::new(Self::Interval)),
            1231 => Self::Array(Box::new(Self::Numeric)),
            2951 => Self::Array(Box::new(Self::Uuid)),
            199 | 3807 => Self::Array(Box::new(Self::Jsonb)),
            1028 => Self::Array(Box::new(Self::Oid)),
            1011 => Self::Array(Box::new(Self::Xid)),
            3643 => Self::Array(Box::new(Self::TsVector)),
            3645 => Self::Array(Box::new(Self::TsQuery)),
            GEOMETRY_OID => Self::GEOMETRY,
            GEOGRAPHY_OID => Self::GEOGRAPHY,
            GEOMETRY_ARRAY_OID => Self::Array(Box::new(Self::GEOMETRY)),
            GEOGRAPHY_ARRAY_OID => Self::Array(Box::new(Self::GEOGRAPHY)),
            _ => Self::Text,
        }
    }
}

/// Runtime SQL value.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub enum Value {
    Null,
    Bool(bool),
    Int64(i64),
    Float64(f64),
    Numeric(PgNumeric),
    Text(String),
    Bytea(Vec<u8>),
    Uuid(Uuid),
    Inet(PgInet),
    /// `TIMESTAMPTZ`: microseconds since the UNIX epoch (UTC). Rows written by older versions
    /// also use it for `TIMESTAMP` columns.
    Timestamp(i64),
    /// `TIMESTAMP` without a time zone: the wall clock as microseconds since 1970-01-01.
    LocalTimestamp(i64),
    /// Days since 1970-01-01.
    Date(i32),
    /// `TIME`: microseconds since midnight, up to 24:00.
    Time(i64),
    Timetz(PgTimeTz),
    Interval(PgInterval),
    Jsonb(serde_json::Value),
    Vector(Vec<f32>),
    TsVector(TsVector),
    TsQuery(Box<TsQuery>),
    Spatial(SpatialValue),
    /// A value of a composite type.
    Row(Box<Row>),
    Array(Vec<Value>),
    /// A column that the statement does not use, so it was not read. Using it anyway is a bug, and
    /// never gives a wrong result: see [`Value::loaded`].
    NotLoaded {
        table_id: u32,
        column: u16,
    },
}

impl Value {
    /// Fails if this column was left out when its row was read.
    #[inline]
    pub fn loaded(&self) -> SqlResult<&Self> {
        match *self {
            Self::NotLoaded { table_id, column } => {
                Err(SqlError::ColumnNotRead { table_id, column })
            }
            _ => Ok(self),
        }
    }

    pub fn is_null(&self) -> bool {
        matches!(self, Self::Null)
    }

    #[deny(clippy::wildcard_enum_match_arm)]
    pub fn data_type(&self) -> DataType {
        match self {
            Self::Null | Self::NotLoaded { .. } => DataType::Text,
            Self::Bool(_) => DataType::Bool,
            Self::Int64(_) => DataType::Int8,
            Self::Float64(_) => DataType::Float8,
            Self::Numeric(_) => DataType::Numeric,
            Self::Text(_) => DataType::Text,
            Self::Bytea(_) => DataType::Bytea,
            Self::Uuid(_) => DataType::Uuid,
            Self::Inet(net) => {
                if net.is_cidr {
                    DataType::Cidr
                } else {
                    DataType::Inet
                }
            }
            Self::Timestamp(_) => DataType::Timestamptz,
            Self::LocalTimestamp(_) => DataType::Timestamp,
            Self::Date(_) => DataType::Date,
            Self::Time(_) => DataType::Time,
            Self::Timetz(_) => DataType::Timetz,
            Self::Interval(_) => DataType::Interval,
            Self::Jsonb(_) => DataType::Jsonb,
            Self::Vector(v) => DataType::Vector(v.len()),
            Self::TsVector(_) => DataType::TsVector,
            Self::TsQuery(_) => DataType::TsQuery,
            Self::Spatial(s) => DataType::Spatial(GeometryTypeConstraint::any(s.kind())),
            Self::Row(row) => DataType::Composite(row.row_type().clone()),
            Self::Array(items) => {
                let inner = items
                    .iter()
                    .find(|x| !x.is_null())
                    .map(|x| x.data_type())
                    .unwrap_or(DataType::Text);
                DataType::Array(Box::new(inner))
            }
        }
    }

    pub fn as_bool(&self) -> SqlResult<Option<bool>> {
        match self {
            Self::Null => Ok(None),
            Self::Bool(b) => Ok(Some(*b)),
            Self::Text(s) => match s.trim().to_ascii_lowercase().as_str() {
                "t" | "tr" | "tru" | "true" | "1" | "y" | "ye" | "yes" | "on" => Ok(Some(true)),
                "f" | "fa" | "fal" | "fals" | "false" | "0" | "n" | "no" | "of" | "off" => {
                    Ok(Some(false))
                }
                _ => Err(SqlError::invalid_value(format!(
                    "invalid input syntax for type boolean: \"{s}\""
                ))),
            },
            other => Err(SqlError::invalid_value(format!(
                "cannot convert {other} to boolean"
            ))),
        }
    }

    pub fn as_i64(&self) -> SqlResult<Option<i64>> {
        match self {
            Self::Null => Ok(None),
            Self::Int64(i) => Ok(Some(*i)),
            Self::Float64(f) => Ok(Some(*f as i64)),
            Self::Numeric(n) => n.to_i64().map(Some),
            Self::Bool(b) => Ok(Some(if *b { 1 } else { 0 })),
            Self::Text(s) => parse_int(s).map(Some),
            other => Err(SqlError::invalid_value(format!(
                "cannot convert {other} to integer"
            ))),
        }
    }

    pub fn as_f64(&self) -> SqlResult<Option<f64>> {
        match self {
            Self::Null => Ok(None),
            Self::Float64(f) => Ok(Some(*f)),
            Self::Numeric(n) => Ok(Some(n.to_f64())),
            Self::Int64(i) => Ok(Some(*i as f64)),
            Self::Text(s) => parse_float(s).map(Some),
            other => Err(SqlError::invalid_value(format!(
                "cannot convert {other} to float"
            ))),
        }
    }

    pub fn as_numeric(&self) -> SqlResult<Option<PgNumeric>> {
        match self {
            Self::Null => Ok(None),
            Self::Numeric(n) => Ok(Some(n.clone())),
            Self::Int64(i) => Ok(Some(PgNumeric::from_i64(*i))),
            Self::Float64(f) => PgNumeric::from_f64(*f).map(Some),
            Self::Text(s) => PgNumeric::parse(s).map(Some),
            other => Err(SqlError::invalid_value(format!(
                "cannot convert {other} to numeric"
            ))),
        }
    }

    pub fn as_interval(&self) -> SqlResult<Option<PgInterval>> {
        match self {
            Self::Null => Ok(None),
            Self::Interval(iv) => Ok(Some(*iv)),
            Self::Time(us) => Ok(Some(PgInterval::new(0, 0, *us))),
            Self::Text(s) => PgInterval::parse(s).map(Some),
            other => Err(SqlError::invalid_value(format!(
                "cannot convert {other} to interval"
            ))),
        }
    }

    /// Microseconds since 1970-01-01 of a date or timestamp.
    pub fn as_timestamp_us(&self) -> Option<i64> {
        match self {
            Self::Timestamp(us) | Self::LocalTimestamp(us) => Some(*us),
            Self::Date(d) => Some(match format::infinity_of_days(*d) {
                Some(true) => i64::MAX,
                Some(false) => i64::MIN,
                // Dates reach further than timestamps, but not as far as infinity.
                None => (i64::from(*d).saturating_mul(86_400_000_000)).min(i64::MAX - 1),
            }),
            _ => None,
        }
    }

    /// The order of two dates or timestamps. `None` if one is something else.
    fn cmp_times(&self, other: &Self) -> Option<Ordering> {
        let zoned = matches!(self, Self::Timestamp(_)) || matches!(other, Self::Timestamp(_));
        Some(self.time_point(zoned)?.cmp(&other.time_point(zoned)?))
    }

    /// A date or a timestamp as a number to compare with others: if one of them has a time zone, as
    /// a point in time, where the session starts its days.
    pub(crate) fn time_point(&self, zoned: bool) -> Option<i64> {
        let us = self.as_timestamp_us()?;
        let is_local = zoned && !matches!(self, Self::Timestamp(_));
        Some(if is_local {
            time_zone::instant_of_local(us)
        } else {
            us
        })
    }

    /// `Some(true)` if this is the date, timestamp or interval `infinity`, and `Some(false)` if it
    /// is `-infinity`.
    pub fn infinity(&self) -> Option<bool> {
        match self {
            Self::Timestamp(us) | Self::LocalTimestamp(us) => format::infinity_of_micros(*us),
            Self::Date(d) => format::infinity_of_days(*d),
            Self::Interval(iv) => iv.infinity(),
            _ => None,
        }
    }

    pub fn as_str(&self) -> Option<&str> {
        match self {
            Self::Text(s) => Some(s.as_str()),
            _ => None,
        }
    }

    /// Integer value for a cast. Unlike [`Self::as_i64`], floats round to the nearest integer
    /// (ties to even, as in PostgreSQL) and out-of-range values are an error.
    fn cast_i64(&self) -> SqlResult<i64> {
        if let Self::Float64(f) = self {
            let r = f.round_ties_even();
            // `i64::MAX as f64` rounds up to 2^63, which is already out of range.
            if !(r >= i64::MIN as f64 && r < i64::MAX as f64) {
                return Err(SqlError::out_of_range("bigint"));
            }
            return Ok(r as i64);
        }
        Ok(self.as_i64()?.unwrap_or_default())
    }

    /// Like `cast_i64`, with the name of the integer type for errors.
    fn cast_int(&self, ty: &str) -> SqlResult<i64> {
        self.cast_i64().map_err(|e| match (self, e.sqlstate()) {
            (Self::Text(_), "22003") => self.int_out_of_range(ty),
            (Self::Text(s), "22P02") => {
                SqlError::invalid_value(format!("invalid input syntax for type {ty}: \"{s}\""))
            }
            _ => e,
        })
    }

    fn int_out_of_range(&self, ty: &str) -> SqlError {
        match self {
            Self::Text(s) => SqlError::Pg {
                code: "22003",
                message: format!("value \"{s}\" is out of range for type {ty}"),
            },
            _ => SqlError::out_of_range(ty),
        }
    }

    /// Like [`Self::cast_to`], but moves values that already have the right type.
    pub fn into_type(self, target: &DataType) -> SqlResult<Value> {
        match (&self, target) {
            (Self::Int64(_), DataType::Int8)
            | (Self::Float64(_), DataType::Float8)
            | (Self::Numeric(_), DataType::Numeric)
            | (Self::Bool(_), DataType::Bool)
            | (Self::Text(_), DataType::Text)
            | (Self::Timestamp(_), DataType::Timestamptz)
            | (Self::LocalTimestamp(_), DataType::Timestamp) => Ok(self),
            (Self::Inet(net), DataType::Inet) if !net.is_cidr => Ok(self),
            (Self::Inet(net), DataType::Cidr) if net.is_cidr => Ok(self),
            _ => self.cast_to(target),
        }
    }

    /// Coerce a value to the target column `DataType`.
    pub fn cast_to(&self, target: &DataType) -> SqlResult<Value> {
        if self.is_null() {
            return Ok(Value::Null);
        }
        if let Self::Jsonb(j) = self {
            let expected = match target {
                DataType::Bool => "boolean",
                DataType::Int2
                | DataType::Int4
                | DataType::Int8
                | DataType::Float4
                | DataType::Float8
                | DataType::Numeric => "numeric",
                _ => "",
            };
            let value = match (j, expected) {
                (_, "") => None,
                (serde_json::Value::Null, _) => return Ok(Value::Null),
                (serde_json::Value::Bool(b), "boolean") => Some(Value::Bool(*b)),
                (j, "numeric") if let Some(n) = json_number::to_numeric(j)? => {
                    Some(Value::Numeric(n))
                }
                _ => {
                    return Err(SqlError::Pg {
                        code: "22023",
                        message: format!("cannot cast jsonb value to type {expected}"),
                    });
                }
            };
            if let Some(v) = value {
                return v.cast_to(target);
            }
        }
        match target {
            DataType::Bool => match self {
                Self::Int64(i) => Ok(Value::Bool(*i != 0)),
                _ => Ok(Value::Bool(self.as_bool()?.unwrap())),
            },
            DataType::Int2 => {
                let v = self.cast_int("smallint")?;
                if !(i16::MIN as i64..=i16::MAX as i64).contains(&v) {
                    return Err(self.int_out_of_range("smallint"));
                }
                Ok(Value::Int64(v))
            }
            DataType::Int4 => {
                let v = self.cast_int("integer")?;
                if !(i32::MIN as i64..=i32::MAX as i64).contains(&v) {
                    return Err(self.int_out_of_range("integer"));
                }
                Ok(Value::Int64(v))
            }
            DataType::Int8 => Ok(Value::Int64(self.cast_int("bigint")?)),
            DataType::Oid | DataType::Xid => {
                let v = self.cast_int(if *target == DataType::Xid {
                    "xid"
                } else {
                    "oid"
                })?;
                // As in PostgreSQL, those that an `int4` has below zero are the upper half.
                (i32::try_from(v).map(|n| n as u32))
                    .or_else(|_| u32::try_from(v))
                    .map(|n| Value::Int64(n.into()))
                    .map_err(|_| match self {
                        Self::Text(_) => self.int_out_of_range("oid"),
                        _ => SqlError::Pg {
                            code: "22003",
                            message: "OID out of range".into(),
                        },
                    })
            }
            DataType::Float4 => {
                let f = self.as_f64()?.unwrap_or_default();
                match self {
                    Self::Numeric(n)
                        if n.is_finite() && (f.is_infinite() || (f == 0.0 && !n.is_zero())) =>
                    {
                        Err(SqlError::out_of_range("real"))
                    }
                    _ => to_float4(f).map(Value::Float64),
                }
            }
            DataType::Float8 => {
                let f = self.as_f64()?.unwrap_or_default();
                match self {
                    Self::Numeric(n)
                        if n.is_finite() && (f.is_infinite() || (f == 0.0 && !n.is_zero())) =>
                    {
                        Err(SqlError::out_of_range("double precision"))
                    }
                    _ => Ok(Value::Float64(f)),
                }
            }
            DataType::Numeric => Ok(Value::Numeric(self.as_numeric()?.unwrap())),
            DataType::Interval => Ok(Value::Interval(self.as_interval()?.unwrap())),
            DataType::Text | DataType::Shown(_) => Ok(Value::Text(match self {
                // A cast spells booleans out; plain output does not.
                Self::Bool(b) => b.to_string(),
                // PostgreSQL `inet::text` (`network_show`) always includes `/prefixlen`.
                Self::Inet(net) => net.to_text_cast(),
                _ => self.to_pg_text(),
            })),
            DataType::Bytea => match self {
                Self::Bytea(b) => Ok(Self::Bytea(b.clone())),
                Self::Text(s) => parse_bytea(s).map(Self::Bytea),
                Self::Spatial(s) => Ok(Self::Bytea(s.to_ewkb())),
                _ => Err(SqlError::invalid_value("cannot cast to bytea")),
            },
            DataType::Uuid => match self {
                Self::Uuid(u) => Ok(Self::Uuid(*u)),
                Self::Text(s) => Uuid::parse_str(s.trim()).map(Self::Uuid).map_err(|_| {
                    SqlError::invalid_value(format!("invalid input syntax for type uuid: \"{s}\""))
                }),
                _ => Err(SqlError::invalid_value("cannot cast to uuid")),
            },
            DataType::Inet => match self {
                Self::Inet(net) => Ok(Self::Inet(net.as_inet())),
                Self::Text(s) => PgInet::parse_inet(s).map(Self::Inet),
                _ => Err(self.cannot_cast(target)),
            },
            DataType::Cidr => match self {
                Self::Inet(net) => Ok(Self::Inet(net.as_cidr())),
                Self::Text(s) => PgInet::parse_cidr(s).map(Self::Inet),
                _ => Err(self.cannot_cast(target)),
            },
            DataType::Date => match self {
                Self::Date(d) => Ok(Self::Date(*d)),
                Self::Timestamp(us) => {
                    Self::LocalTimestamp(time_zone::to_local(*us)?).cast_to(target)
                }
                Self::LocalTimestamp(us) => Ok(Self::Date(match self.infinity() {
                    Some(true) => i32::MAX,
                    Some(false) => i32::MIN,
                    None => us.div_euclid(MICROS_PER_DAY) as i32,
                })),
                Self::Text(s) => parse_date(s).map(Self::Date),
                _ => Err(SqlError::invalid_value("cannot cast to date")),
            },
            DataType::Time | DataType::Timetz
                if self.as_timestamp_us().is_some() && self.infinity().is_some() =>
            {
                Ok(Self::Null)
            }
            DataType::Time => match self {
                Self::Time(us) => Ok(Self::Time(*us)),
                Self::Timetz(t) => Ok(Self::Time(t.micros)),
                Self::Timestamp(us) => {
                    Self::LocalTimestamp(time_zone::to_local(*us)?).cast_to(target)
                }
                Self::LocalTimestamp(us) => Ok(Self::Time(us.rem_euclid(MICROS_PER_DAY))),
                Self::Interval(iv) if iv.infinity().is_some() => Err(SqlError::datetime_range(
                    "cannot convert infinite interval to time",
                )),
                Self::Interval(iv) => Ok(Self::Time(iv.micros.rem_euclid(MICROS_PER_DAY))),
                Self::Text(s) => parse_time(s).map(Self::Time),
                _ => Err(self.cannot_cast(target)),
            },
            DataType::Timetz => match self {
                Self::Timetz(t) => Ok(Self::Timetz(*t)),
                Self::Time(us) => Ok(Self::Timetz(PgTimeTz::of_today(*us))),
                Self::Timestamp(us) => Ok(Self::Timetz(PgTimeTz {
                    micros: time_zone::to_local(*us)?.rem_euclid(MICROS_PER_DAY),
                    offset: time_zone::session_offset(*us) as i32,
                })),
                Self::Text(s) => parse_timetz(s).map(Self::Timetz),
                _ => Err(self.cannot_cast(target)),
            },
            DataType::Timestamp | DataType::Timestamptz => {
                let zoned = *target == DataType::Timestamptz;
                let us = match self {
                    Self::Timestamp(us) if !zoned => time_zone::to_local(*us)?,
                    Self::LocalTimestamp(us) if zoned => time_zone::from_local(*us)?,
                    Self::Timestamp(us) | Self::LocalTimestamp(us) | Self::Int64(us) => *us,
                    Self::Date(_) if self.infinity().is_some() => {
                        self.as_timestamp_us().unwrap_or_default()
                    }
                    Self::Date(d) => {
                        let midnight = (i64::from(*d).checked_mul(MICROS_PER_DAY))
                            .ok_or_else(|| SqlError::datetime_range("timestamp out of range"))?;
                        match zoned {
                            true => time_zone::from_local(midnight)?,
                            false => midnight,
                        }
                    }
                    Self::Text(s) if zoned => parse_timestamp(s)?,
                    // The offset of a `TIMESTAMP` literal is ignored.
                    Self::Text(s) => parse_datetime(s, "timestamp")?.local,
                    _ => return Err(SqlError::invalid_value("cannot cast to timestamp")),
                };
                Ok(if zoned {
                    Self::Timestamp(us)
                } else {
                    Self::LocalTimestamp(us)
                })
            }
            DataType::Jsonb => match self {
                Self::Jsonb(j) => Ok(Self::Jsonb(j.clone())),
                Self::Text(s) => {
                    if s.len() > INLINE_MAX_ROW_BYTES && kvist_store::is_inline_attempt() {
                        return Err(SqlError::needs_offload());
                    }
                    format::parse_jsonb(s).map(Self::Jsonb)
                }
                _ => Self::jsonb(crate::eval::value_to_json(self.clone())),
            },
            DataType::Vector(dim) => {
                let vec = match self {
                    Self::Vector(v) => v.clone(),
                    Self::Text(s) => parse_vector_text(s)?,
                    Self::Array(items) => {
                        let mut out = Vec::with_capacity(items.len());
                        for it in items {
                            let x = it.as_f64()?.ok_or_else(|| SqlError::Pg {
                                code: "22004",
                                message: "array must not contain nulls".into(),
                            })?;
                            out.push(x as f32);
                        }
                        checked_vector(out)?
                    }
                    _ => return Err(SqlError::invalid_value("cannot cast to vector")),
                };
                if *dim > 0 && vec.len() != *dim {
                    return Err(SqlError::invalid_value(format!(
                        "expected vector({dim}), got {} dimensions",
                        vec.len()
                    )));
                }
                Ok(Self::Vector(vec))
            }
            DataType::TsVector => match self {
                Self::TsVector(v) => Ok(Self::TsVector(v.clone())),
                Self::Text(s) => TsVector::parse(s).map(Self::TsVector),
                _ => Err(self.cannot_cast(target)),
            },
            DataType::TsQuery => match self {
                Self::TsQuery(q) => Ok(Self::TsQuery(q.clone())),
                Self::Text(s) => TsQuery::parse(s).map(|q| Self::TsQuery(Box::new(q))),
                _ => Err(self.cannot_cast(target)),
            },
            DataType::Spatial(t) => to_spatial(self, t).map(Self::Spatial),
            DataType::Composite(ty) => cast_to_row(self, ty),
            DataType::Array(inner) => match self {
                Self::Array(items) => {
                    let mut out = Vec::with_capacity(items.len());
                    for it in items {
                        // `INT[]` holds arrays of any depth.
                        out.push(match (it, inner.as_ref()) {
                            (Self::Array(_), t) if !matches!(t, DataType::Array(_)) => {
                                it.cast_to(target)?
                            }
                            _ => it.cast_to(inner)?,
                        });
                    }
                    Ok(Self::Array(out))
                }
                Self::Text(s) => parse_pg_array_text(s, inner),
                _ => Ok(Self::Array(vec![self.cast_to(inner)?])),
            },
        }
    }

    pub(crate) fn cannot_cast(&self, target: &DataType) -> SqlError {
        SqlError::Pg {
            code: "42846",
            message: format!(
                "cannot cast type {} to {}",
                self.data_type().pg_display_name(),
                target.pg_display_name()
            ),
        }
    }

    /// Borrow as `&str` when this is already `Value::Text`, otherwise format as PostgreSQL text.
    #[inline]
    pub(crate) fn as_pg_text(&self) -> Cow<'_, str> {
        match self {
            Self::Text(s) => Cow::Borrowed(s.as_str()),
            other => Cow::Owned(other.to_pg_text()),
        }
    }

    /// Format as PostgreSQL Wire Protocol v3 text representation.
    #[deny(clippy::wildcard_enum_match_arm)]
    pub fn to_pg_text(&self) -> String {
        match self {
            Self::Null => String::new(),
            // Rows are checked with `loaded` where their values leave the scan.
            Self::NotLoaded { .. } => unreachable!("a column was used but not read"),
            Self::Bool(b) => if *b { "t" } else { "f" }.into(),
            Self::Int64(i) => i.to_string(),
            Self::Float64(f) => format::float8_text(*f),
            Self::Numeric(n) => n.to_pg_text(),
            Self::Text(s) => s.clone(),
            Self::Bytea(b) => format!("\\x{}", encode_hex(b)),
            Self::Uuid(u) => u.to_string(),
            Self::Inet(net) => net.to_pg_text(),
            Self::Date(days) => format::date_text(*days),
            Self::Time(us) => format::time_text(*us),
            Self::Timetz(t) => t.to_pg_text(),
            Self::Interval(iv) => iv.to_pg_text(),
            Self::Timestamp(us) => time_zone::timestamptz_text(*us),
            Self::LocalTimestamp(us) => format::timestamp_text(*us, ""),
            Self::Jsonb(j) => format::jsonb_text(j),
            Self::Vector(v) => {
                let parts: Vec<String> = v.iter().map(|x| format!("{x}")).collect();
                format!("[{}]", parts.join(","))
            }
            Self::TsVector(v) => v.to_string(),
            Self::TsQuery(q) => q.to_string(),
            Self::Spatial(s) => s.to_hex(),
            Self::Row(row) => row.to_text(row.row_type()),
            Self::Array(items) => array_text(items, &Self::to_pg_text),
        }
    }

    /// Text sent to a client for a column of type `ty`. The value alone does not say whether it
    /// is a `REAL`, and old rows do not say whether a timestamp has a time zone.
    #[deny(clippy::wildcard_enum_match_arm)]
    pub fn to_column_text(&self, ty: &DataType) -> String {
        match ty {
            DataType::Float4 => {
                if let Self::Float64(f) = self {
                    return format::float4_text(*f as f32);
                }
            }
            DataType::Timestamp => {
                if let Self::Timestamp(us) | Self::LocalTimestamp(us) = self {
                    return format::timestamp_text(*us, "");
                }
            }
            DataType::Timestamptz => {
                if let Self::Timestamp(us) | Self::LocalTimestamp(us) = self {
                    return time_zone::timestamptz_text(*us);
                }
            }
            DataType::Inet => {
                if let Self::Inet(net) = self {
                    return net.as_inet().to_pg_text();
                }
            }
            DataType::Cidr => {
                if let Self::Inet(net) = self {
                    return net.as_cidr().to_pg_text();
                }
            }
            DataType::Array(inner) => {
                if let Self::Array(items) = self {
                    return array_text(items, &|v| v.to_column_text(inner));
                }
            }
            DataType::Composite(row_ty) => {
                if let Self::Row(row) = self {
                    return row.to_text(row_ty);
                }
            }
            DataType::Bool
            | DataType::Int2
            | DataType::Int4
            | DataType::Int8
            | DataType::Float8
            | DataType::Numeric
            | DataType::Text
            | DataType::Bytea
            | DataType::Uuid
            | DataType::Date
            | DataType::Time
            | DataType::Timetz
            | DataType::Interval
            | DataType::Jsonb
            | DataType::Vector(_)
            | DataType::TsVector
            | DataType::TsQuery
            | DataType::Spatial(_)
            | DataType::Oid
            | DataType::Xid
            | DataType::Shown(_) => {}
        }
        self.to_pg_text()
    }

    /// JSON built from other values. Fails if it is nested deeper than JSON input may be.
    pub(crate) fn jsonb(j: serde_json::Value) -> SqlResult<Self> {
        match format::is_nested_deeper(&j, format::MAX_JSON_DEPTH) {
            true => Err(format::json_too_deep()),
            false => Ok(Self::Jsonb(j)),
        }
    }

    /// An array of `items`, which may be arrays themselves, but then all of the same size.
    pub(crate) fn array(items: Vec<Self>) -> SqlResult<Self> {
        match array_dimensions(&items) {
            Some(dims) if dims.is_empty() => Ok(Self::Array(Vec::new())),
            Some(dims) if dims.len() > MAX_DIMENSIONS => Err(too_many_dimensions()),
            Some(_) => Ok(Self::Array(items)),
            None => Err(uneven_array()),
        }
    }

    /// Can an equal value have another index key? The keys of JSON and of arrays are texts, which
    /// tell `1` from `1.0`.
    #[deny(clippy::wildcard_enum_match_arm)]
    pub(crate) fn has_other_keys(&self) -> bool {
        fn has_whole_number(j: &serde_json::Value) -> bool {
            match j {
                serde_json::Value::Number(n) => n.as_f64().is_none_or(|f| f.fract() == 0.0),
                j if let Some(digits) = json_number::digits(j) => {
                    !json_number::strip_zeros(digits).contains('.')
                }
                serde_json::Value::Array(items) => items.iter().any(has_whole_number),
                serde_json::Value::Object(map) => map.values().any(has_whole_number),
                serde_json::Value::Null
                | serde_json::Value::Bool(_)
                | serde_json::Value::String(_) => false,
            }
        }
        match self {
            Self::Jsonb(j) => has_whole_number(j),
            // Older versions kept -0.
            Self::Vector(v) => v.contains(&0.0),
            Self::Array(items) => items.iter().any(|item| match item {
                // `1` and `1.0`, `1 day` and `24:00:00`, `0` and `-0`.
                Self::Numeric(_) | Self::Interval(_) => true,
                Self::Float64(f) => *f == 0.0,
                Self::Jsonb(_) | Self::Vector(_) | Self::Array(_) | Self::Row(_) => {
                    item.has_other_keys()
                }
                Self::Null
                | Self::Bool(_)
                | Self::Int64(_)
                | Self::Text(_)
                | Self::Bytea(_)
                | Self::Uuid(_)
                | Self::Inet(_)
                | Self::Timestamp(_)
                | Self::LocalTimestamp(_)
                | Self::Date(_)
                | Self::Time(_)
                | Self::Timetz(_)
                | Self::TsVector(_)
                | Self::TsQuery(_)
                | Self::Spatial(_)
                | Self::NotLoaded { .. } => false,
            }),
            Self::Row(row) => row.values().iter().any(Self::has_other_keys),
            Self::Null
            | Self::Bool(_)
            | Self::Int64(_)
            | Self::Float64(_)
            | Self::Numeric(_)
            | Self::Text(_)
            | Self::Bytea(_)
            | Self::Uuid(_)
            | Self::Inet(_)
            | Self::Timestamp(_)
            | Self::LocalTimestamp(_)
            | Self::Date(_)
            | Self::Time(_)
            | Self::Timetz(_)
            | Self::Interval(_)
            | Self::TsVector(_)
            | Self::TsQuery(_)
            | Self::Spatial(_)
            | Self::NotLoaded { .. } => false,
        }
    }

    /// Text inside index keys. It must never change: existing indexes contain it.
    #[deny(clippy::wildcard_enum_match_arm)]
    fn index_key_text(&self) -> String {
        match self {
            Self::Float64(f) => format!("{f}"),
            Self::Timestamp(us) | Self::LocalTimestamp(us) => {
                chrono::DateTime::from_timestamp_micros(*us)
                    .map(|dt| dt.format("%Y-%m-%d %H:%M:%S%.6f+00").to_string())
                    .unwrap_or_else(|| us.to_string())
            }
            Self::Interval(iv) => iv.index_key_text(),
            Self::Inet(net) => net.to_text_cast(),
            Self::Jsonb(j) => {
                let mut out = String::new();
                json_number::write_plain(j, &json_number::key_text, &mut out);
                out
            }
            Self::Array(items) => array_text(items, &Self::index_key_text),
            Self::Null
            | Self::Bool(_)
            | Self::Int64(_)
            | Self::Numeric(_)
            | Self::Text(_)
            | Self::Bytea(_)
            | Self::Uuid(_)
            | Self::Date(_)
            | Self::Time(_)
            | Self::Timetz(_)
            | Self::Vector(_)
            | Self::TsVector(_)
            | Self::TsQuery(_)
            | Self::Spatial(_)
            | Self::NotLoaded { .. } => self.to_pg_text(),
            Self::Row(_) => time_zone::in_utc(|| self.to_pg_text()),
        }
    }

    /// Compare two non-null values with SQL semantics (int/float promotion supported).
    #[deny(clippy::wildcard_enum_match_arm)]
    pub fn cmp_sql(&self, other: &Self) -> Option<Ordering> {
        if self.is_null() || other.is_null() {
            return None;
        }
        // Exhaustive dispatch on `self` so any new `Value` variant must define its ordering here
        // instead of silently falling back to text comparison.
        match self {
            Self::Null => return None,
            Self::NotLoaded { .. } => unreachable!("a column was used but not read"),
            Self::Bool(a) => {
                if let Self::Bool(b) = other {
                    return Some(a.cmp(b));
                }
            }
            Self::Int64(a) => {
                if let Self::Int64(b) = other {
                    return Some(a.cmp(b));
                } else if let Self::Float64(b) = other {
                    return Some(cmp_f64(*a as f64, *b));
                } else if let Self::Numeric(b) = other {
                    return Some(PgNumeric::from_i64(*a).cmp(b));
                }
            }
            Self::Float64(a) => {
                if let Self::Float64(b) = other {
                    return Some(cmp_f64(*a, *b));
                } else if let Self::Int64(b) = other {
                    return Some(cmp_f64(*a, *b as f64));
                } else if let Self::Numeric(b) = other {
                    return Some(cmp_f64(*a, b.to_f64()));
                }
            }
            Self::Numeric(a) => {
                if let Self::Numeric(b) = other {
                    return Some(a.cmp(b));
                } else if let Self::Int64(b) = other {
                    return Some(a.cmp(&PgNumeric::from_i64(*b)));
                } else if let Self::Float64(b) = other {
                    return Some(cmp_f64(a.to_f64(), *b));
                }
            }
            Self::Interval(a) => {
                if let Self::Interval(b) = other {
                    return Some(a.cmp(b));
                }
            }
            Self::Text(a) => {
                if let Self::Text(b) = other {
                    return Some(a.cmp(b));
                }
                return other.cmp_literal(a).map(Ordering::reverse);
            }
            Self::Bytea(a) => {
                if let Self::Bytea(b) = other {
                    return Some(a.cmp(b));
                }
            }
            Self::Uuid(a) => {
                if let Self::Uuid(b) = other {
                    return Some(a.cmp(b));
                }
            }
            Self::Inet(a) => {
                if let Self::Inet(b) = other {
                    return Some(a.cmp(b));
                }
            }
            Self::Date(a) => {
                if let Self::Date(b) = other {
                    return Some(a.cmp(b));
                }
            }
            Self::Time(a) => {
                if let Self::Time(b) = other {
                    return Some(a.cmp(b));
                } else if let Self::Timetz(b) = other {
                    return Some(PgTimeTz::of_today(*a).cmp(b));
                }
            }
            Self::Timetz(a) => {
                if let Self::Timetz(b) = other {
                    return Some(a.cmp(b));
                } else if let Self::Time(b) = other {
                    return Some(a.cmp(&PgTimeTz::of_today(*b)));
                }
            }
            Self::Timestamp(_) | Self::LocalTimestamp(_) => {
                if let Some(order) = self.cmp_times(other) {
                    return Some(order);
                }
            }
            Self::TsVector(a) => {
                if let Self::TsVector(b) = other {
                    return Some(a.cmp(b));
                }
            }
            Self::TsQuery(a) => {
                if let Self::TsQuery(b) = other {
                    return Some(a.cmp(b));
                }
            }
            Self::Spatial(a) => {
                if let Self::Spatial(b) = other {
                    return Some(a.cmp_bytes(b));
                }
            }
            Self::Jsonb(a) => {
                if let Self::Jsonb(b) = other {
                    return Some(format::cmp_jsonb(a, b));
                }
            }
            Self::Vector(a) => {
                if let Self::Vector(b) = other {
                    return Some(cmp_vectors(a, b));
                }
            }
            // `NULL` items are equal to each other and larger than any value.
            Self::Array(a) => {
                if let Self::Array(b) = other {
                    return Some(cmp_arrays(a, b));
                }
            }
            Self::Row(a) => {
                if let Self::Row(b) = other {
                    return Some(a.compare(b));
                }
            }
        }
        if let Self::Text(b) = other {
            return self.cmp_literal(b);
        }
        if let Some(order) = self.cmp_times(other) {
            return Some(order);
        }
        Some(self.to_pg_text().cmp(&other.to_pg_text()))
    }
}

/// PostgreSQL's order: NaN equals itself and is larger than anything else.
fn cmp_f64(a: f64, b: f64) -> Ordering {
    (a.partial_cmp(&b)).unwrap_or_else(|| a.is_nan().cmp(&b.is_nan()))
}

/// By all items, however they are nested, then by the number of them, and then by the shape.
fn cmp_arrays(a: &[Value], b: &[Value]) -> Ordering {
    let is_nested = |items: &[Value]| matches!(items.first(), Some(Value::Array(_)));
    if !is_nested(a) && !is_nested(b) {
        return a.cmp(b);
    }
    let dimensions = |items| array_dimensions(items).unwrap_or_default();
    (flat_items(a).cmp(flat_items(b))).then_with(|| {
        let (a, b) = (dimensions(a), dimensions(b));
        a.len().cmp(&b.len()).then_with(|| a.cmp(&b))
    })
}

/// The items of an array of any number of dimensions.
fn flat_items<'a>(items: &'a [Value]) -> Box<dyn Iterator<Item = &'a Value> + 'a> {
    Box::new(items.iter().flat_map(|item| match item {
        Value::Array(inner) => flat_items(inner),
        item => Box::new(std::iter::once(item)),
    }))
}

/// By component, and then by the number of dimensions.
fn cmp_vectors(a: &[f32], b: &[f32]) -> Ordering {
    (a.iter().zip(b))
        .map(|(a, b)| cmp_f64(f64::from(*a), f64::from(*b)))
        .find(|o| o.is_ne())
        .unwrap_or_else(|| a.len().cmp(&b.len()))
}

impl Value {
    /// Compare with a string like PostgreSQL does with an untyped literal: as this value's type.
    fn cmp_literal(&self, literal: &str) -> Option<Ordering> {
        match self.parse_literal(literal) {
            Some(v) => self.cmp_sql(&v),
            None => Some(self.to_pg_text().as_str().cmp(literal)),
        }
    }

    /// The literal as a value of the type of `self`. `None` if the two are compared as text.
    #[deny(clippy::wildcard_enum_match_arm)]
    fn parse_literal(&self, literal: &str) -> Option<Self> {
        match self {
            Self::Int64(_) | Self::Numeric(_) => PgNumeric::parse(literal).map(Self::Numeric).ok(),
            Self::Float64(_)
            | Self::Bool(_)
            | Self::Uuid(_)
            | Self::Inet(_)
            | Self::Date(_)
            | Self::Time(_)
            | Self::Timetz(_)
            | Self::Timestamp(_)
            | Self::LocalTimestamp(_)
            | Self::Jsonb(_)
            | Self::Array(_)
            | Self::Interval(_)
            | Self::TsVector(_)
            | Self::TsQuery(_)
            | Self::Spatial(_)
            | Self::Row(_) => {
                let text = Self::Text(literal.to_string());
                text.cast_to(&self.data_type()).ok()
            }
            // The literal may have another number of dimensions.
            Self::Vector(_) => Self::Text(literal.to_string())
                .cast_to(&DataType::Vector(0))
                .ok(),
            Self::Null | Self::Text(_) | Self::Bytea(_) | Self::NotLoaded { .. } => None,
        }
    }

    /// If this is a string: what [`Self::cmp_sql`] reads it as when it is compared with `other`.
    pub(crate) fn parse_literal_for(&self, other: &Self) -> Option<Self> {
        match self {
            Self::Text(s) => other.parse_literal(s),
            _ => None,
        }
    }
}

impl PartialEq for Value {
    fn eq(&self, other: &Self) -> bool {
        match (self, other) {
            (Self::Null, Self::Null) => true,
            (Self::Null, _) | (_, Self::Null) => false,
            _ => self.cmp_sql(other) == Some(Ordering::Equal),
        }
    }
}

impl Eq for Value {}

impl PartialOrd for Value {
    fn partial_cmp(&self, other: &Self) -> Option<Ordering> {
        Some(self.cmp(other))
    }
}

impl Ord for Value {
    fn cmp(&self, other: &Self) -> Ordering {
        match (self, other) {
            (Self::Null, Self::Null) => Ordering::Equal,
            (Self::Null, _) => Ordering::Greater, // NULLS LAST by default (Postgres standard)
            (_, Self::Null) => Ordering::Less,
            _ => self.cmp_sql(other).unwrap_or(Ordering::Equal),
        }
    }
}

impl fmt::Display for Value {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        if self.is_null() {
            write!(f, "NULL")
        } else {
            write!(f, "{}", self.to_pg_text())
        }
    }
}

/// Order-preserving binary key encoder so `kvist-store`'s B+Tree natively sorts composite keys!
#[deny(clippy::wildcard_enum_match_arm)]
pub fn encode_sort_key(values: &[Value], out: &mut Vec<u8>) {
    for v in values {
        match v {
            Value::Null => out.push(0xFF),
            Value::Bool(b) => {
                out.push(0x01);
                out.push(if *b { 1 } else { 0 });
            }
            Value::Int64(i) => {
                out.push(0x02);
                let u = (*i as u64) ^ (1u64 << 63);
                out.extend_from_slice(&u.to_be_bytes());
            }
            Value::Float64(f) => {
                out.push(0x03);
                // -0 equals 0, and all NaNs are equal.
                let bits = match *f {
                    0.0 => 0,
                    f if f.is_nan() => f64::NAN.abs().to_bits(),
                    f => f.to_bits(),
                };
                let enc = if bits & (1u64 << 63) != 0 {
                    !bits
                } else {
                    bits ^ (1u64 << 63)
                };
                out.extend_from_slice(&enc.to_be_bytes());
            }
            Value::Text(s) => {
                out.push(0x04);
                encode_escaped_bytes(s.as_bytes(), out);
            }
            Value::Bytea(b) => {
                out.push(0x05);
                encode_escaped_bytes(b, out);
            }
            Value::Uuid(u) => {
                out.push(0x06);
                out.extend_from_slice(u.as_bytes());
            }
            Value::Date(d) => {
                out.push(0x07);
                let u = (*d as u32) ^ (1u32 << 31);
                out.extend_from_slice(&u.to_be_bytes());
            }
            Value::Timestamp(us) | Value::LocalTimestamp(us) => {
                out.push(0x08);
                let u = (*us as u64) ^ (1u64 << 63);
                out.extend_from_slice(&u.to_be_bytes());
            }
            Value::Numeric(n) => {
                out.push(0x0A);
                n.encode_sort_key(out);
            }
            Value::Interval(iv) => {
                out.push(0x0B);
                iv.encode_sort_key(out);
            }
            Value::Time(us) => {
                out.push(0x0C);
                let u = (*us as u64) ^ (1u64 << 63);
                out.extend_from_slice(&u.to_be_bytes());
            }
            Value::Timetz(t) => {
                out.push(0x0D);
                t.encode_sort_key(out);
            }
            Value::Inet(net) => {
                out.push(0x0E);
                net.encode_sort_key(out);
            }
            Value::Row(row) => {
                out.push(0x09);
                let mut fields = Vec::new();
                encode_sort_key(row.values(), &mut fields);
                encode_escaped_bytes(&fields, out);
            }
            Value::Jsonb(_)
            | Value::Vector(_)
            | Value::TsVector(_)
            | Value::TsQuery(_)
            | Value::Spatial(_)
            | Value::Array(_)
            | Value::NotLoaded { .. } => {
                out.push(0x09);
                encode_escaped_bytes(v.index_key_text().as_bytes(), out);
            }
        }
    }
}

fn encode_escaped_bytes(bytes: &[u8], out: &mut Vec<u8>) {
    for &b in bytes {
        if b == 0x00 {
            out.push(0x00);
            out.push(0xFF);
        } else {
            out.push(b);
        }
    }
    out.push(0x00);
    out.push(0x00);
}

/// Encode a text prefix for B-Tree prefix range bounds without the `[0x00, 0x00]` terminator.
///
/// Every key encoded by [`encode_sort_key`] for `Value::Text(s)` starts with this prefix iff
/// `s.starts_with(prefix)`. Taking `next_prefix` on the resulting bytes yields the exact
/// exclusive upper bound, strictly below `0xFF` (`NULL`) even for high UTF-8 bytes or `\0`.
pub fn encode_text_sort_prefix(prefix: &str, out: &mut Vec<u8>) {
    out.push(0x04);
    for &b in prefix.as_bytes() {
        if b == 0x00 {
            out.push(0x00);
            out.push(0xFF);
        } else {
            out.push(b);
        }
    }
}

/// Length of the first value in `key`, as written by [`encode_sort_key`].
pub fn sort_key_value_len(key: &[u8]) -> Option<usize> {
    let len = match key.first()? {
        0xFF => 1,
        0x01 => 2,
        0x07 => 5,
        0x02 | 0x03 | 0x08 | 0x0C => 9,
        0x0D => 13,
        0x0E => match *key.get(1)? {
            PGSQL_AF_INET => 11,
            PGSQL_AF_INET6 => 35,
            _ => return None,
        },
        0x06 => 17,
        0x0A => match key.get(1)? {
            // Weight and digits, up to the end mark.
            tag @ (0x10 | 0x30) => {
                let end = if *tag == 0x30 { [0; 2] } else { [0xFF; 2] };
                let digits = key.get(4..)?.as_chunks::<2>().0;
                4 + 2 * (digits.iter().take_while(|d| **d != end).count() + 1)
            }
            _ => 2,
        },
        0x0B => 17,
        0x04 | 0x05 | 0x09 => {
            let mut i = 1;
            loop {
                match (key.get(i)?, key.get(i + 1)) {
                    (0x00, Some(0x00)) => break i + 2,
                    (0x00, _) => i += 2,
                    _ => i += 1,
                }
            }
        }
        _ => return None,
    };
    (len <= key.len()).then_some(len)
}

/// Stands for a column that was left out of a row while reading it. Never stored.
const NOT_LOADED: u8 = 0xFF;

/// Stands for a wanted trailing column not yet present in a short row, so [`RowDecoder`] fills
/// it from the table's catalog `missing` value (or `NULL`). Never stored.
const MISSING_COL: u8 = 0xFE;

/// In front of a row that may have [`NOT_LOADED`] or [`MISSING_COL`] columns, with the id of the
/// table after it. No stored row starts like this, so a damaged one is still an error.
const SHORTENED: [u8; 2] = [0xFF; 2];

/// The row without the mark of [`Columns::shorten`], and the id of its table if it had one.
#[inline]
pub(crate) fn split_shortened(row: &[u8]) -> (&[u8], Option<u32>) {
    match (row.strip_prefix(&SHORTENED)).and_then(<[u8]>::split_first_chunk) {
        Some((table_id, row)) => (row, Some(u32::from_le_bytes(*table_id))),
        None => (row, None),
    }
}

/// A row of which nothing was read so far.
pub(crate) fn row_not_loaded(table_id: u32, columns: usize) -> Vec<Value> {
    (0..columns as u16)
        .map(|column| Value::NotLoaded { table_id, column })
        .collect()
}

/// Move past a column that was left out, if there is one at `pos` of a shortened row.
#[inline]
fn skip_not_loaded(src: &[u8], pos: &mut usize) -> bool {
    let found = src.get(*pos) == Some(&NOT_LOADED);
    *pos += usize::from(found);
    found
}

/// Move past a wanted missing trailing column marker at `pos` of a shortened row.
#[inline]
fn skip_missing_col(src: &[u8], pos: &mut usize) -> bool {
    let found = src.get(*pos) == Some(&MISSING_COL);
    *pos += usize::from(found);
    found
}

/// The columns of a table that a statement uses. Reading a row stops after the last one, so a large
/// value behind it costs nothing.
pub struct Columns<'a> {
    pub(crate) table_id: u32,
    pub(crate) wanted: Vec<bool>,
    /// One past the last wanted column.
    pub(crate) end: usize,
    pub(crate) filter: Option<LazyFilter<'a>>,
}

impl<'a> Columns<'a> {
    pub fn new(table_id: u32, wanted: Vec<bool>) -> Self {
        let end = wanted.iter().rposition(|&w| w).map_or(0, |i| i + 1);
        Self {
            table_id,
            wanted,
            end,
            filter: None,
        }
    }

    /// Large rows that `filter` rejects may only have the columns that it uses.
    pub(crate) fn with_filter(mut self, filter: LazyFilter<'a>) -> Self {
        self.filter = Some(filter);
        self
    }

    /// Copy a stored row, with [`Value::NotLoaded`] in the place of the columns that are not wanted.
    /// `None` if all of the row is needed, or if it is corrupt: decoding all of it reports that.
    pub fn shorten(&self, row: &mut ValueReader<'_>) -> kvist_store::Result<Option<Vec<u8>>> {
        if row.is_large()
            && let Some(filter) = self.filter.as_ref().and_then(|f| f.get(&self.wanted))
            && filter.is_useful()
        {
            if let Some(short) = filter.columns.shorten(row)?
                && filter.rejects(&short)
            {
                return Ok(Some(short));
            }
            row.rewind();
        }
        if !self.wanted.contains(&false) {
            return Ok(None);
        }
        let mut out = Vec::with_capacity(64);
        out.extend_from_slice(&SHORTENED);
        out.extend_from_slice(&self.table_id.to_le_bytes());
        if self.end == 0 && row.is_large() {
            // Not even the first page is needed.
            out.extend_from_slice(&(self.wanted.len() as u16).to_le_bytes());
            out.resize(out.len() + self.wanted.len(), NOT_LOADED);
            return Ok(Some(out));
        }
        let Some(count) = row.array::<2>()? else {
            return Ok(None);
        };
        // Merges of older versions could leave out the last columns.
        let count = u16::from_le_bytes(count) as usize;
        if count > self.wanted.len() {
            return Ok(None);
        }
        out.extend_from_slice(&(self.wanted.len() as u16).to_le_bytes());
        // Stop after the last wanted column that is actually present in this row so trailing
        // unindexed overflow columns (e.g. after ADD COLUMN without rewrite) are not walked.
        let end = self.wanted[..count.min(self.end)]
            .iter()
            .rposition(|&w| w)
            .map_or(0, |i| i + 1);
        for run in self.wanted[..end].chunk_by(|a, b| a == b) {
            let wanted = run[0];
            if !copy_values(row, run.len(), wanted.then_some(&mut out))? {
                return Ok(None);
            }
            if !wanted {
                out.resize(out.len() + run.len(), NOT_LOADED);
            }
        }
        out.resize(out.len() + count - end, NOT_LOADED);
        for &wanted in &self.wanted[count..] {
            out.push(if wanted { MISSING_COL } else { NOT_LOADED });
        }
        Ok(Some(out))
    }
}

/// What comes after the tag of a stored value.
enum Size {
    Fixed(usize),
    /// A count, and this many bytes for each.
    Counted(usize),
    /// A count, and as many values.
    Items,
}

#[inline]
const fn size_of_value(tag: u8) -> Option<Size> {
    Some(match tag {
        0 => Size::Fixed(0),
        1 => Size::Fixed(1),
        2 | 3 | 7 | 16 | 19 => Size::Fixed(8),
        6 | 13 => Size::Fixed(16),
        8 => Size::Fixed(4),
        20 => Size::Fixed(12),
        4 | 5 | 9 | 12 | 14 | 15 | 17 | 18 | 22 => Size::Counted(1),
        10 => Size::Counted(4),
        11 | 21 => Size::Items,
        _ => return None,
    })
}

// Keep in-memory shortened-row markers disjoint from all stored value tags.
const _: () = {
    assert!(size_of_value(MISSING_COL).is_none());
    assert!(size_of_value(NOT_LOADED).is_none());
};

/// Where the value at `pos` ends. `None` if that is not in `page`, or for an array.
#[inline]
fn end_of_value(page: &[u8], pos: usize) -> Option<usize> {
    let start = pos + 1;
    let end = match size_of_value(*page.get(pos)?)? {
        Size::Fixed(len) => start + len,
        Size::Counted(bytes) => {
            let count = u32::from_le_bytes(*page.get(start..)?.first_chunk()?);
            start + 4 + count as usize * bytes
        }
        Size::Items => return None,
    };
    (end <= page.len()).then_some(end)
}

/// Move past `n` encoded values, and append them to `keep`. `false` if one is corrupt.
fn copy_values(
    src: &mut ValueReader<'_>,
    mut n: usize,
    mut keep: Option<&mut Vec<u8>>,
) -> kvist_store::Result<bool> {
    while n > 0 {
        // Those that end in this page are copied at once.
        let page = src.buffered();
        let mut end = 0;
        while n > 0
            && let Some(next) = end_of_value(page, end)
        {
            end = next;
            n -= 1;
        }
        if let Some(out) = &mut keep {
            out.extend_from_slice(&page[..end]);
        }
        src.skip(end)?;
        if n > 0 {
            if !copy_split_value(src, keep.as_deref_mut())? {
                return Ok(false);
            }
            n -= 1;
        }
    }
    Ok(true)
}

/// Like [`copy_values`], for one value that may go on in the next pages, or an array.
fn copy_split_value(
    src: &mut ValueReader<'_>,
    mut keep: Option<&mut Vec<u8>>,
) -> kvist_store::Result<bool> {
    let Some([tag]) = src.array()? else {
        return Ok(false);
    };
    if let Some(out) = &mut keep {
        out.push(tag);
    }
    let Some(size) = size_of_value(tag) else {
        return Ok(false);
    };
    let len = if let Size::Fixed(len) = size {
        len
    } else {
        let Some(count) = src.array::<4>()? else {
            return Ok(false);
        };
        if let Some(out) = &mut keep {
            out.extend_from_slice(&count);
        }
        let count = u32::from_le_bytes(count) as usize;
        match size {
            Size::Counted(bytes) => count * bytes,
            _ => return copy_values(src, count, keep),
        }
    };
    match keep {
        Some(out) => src.read(len, out),
        None => src.skip(len),
    }
}

/// Fast binary row encoding stored as the B+Tree leaf value.
pub fn encode_row(values: &[Value]) -> Vec<u8> {
    let mut out = Vec::with_capacity(values.len() * 12);
    out.extend_from_slice(&(values.len() as u16).to_le_bytes());
    for v in values {
        encode_value(v, &mut out);
    }
    out
}

/// Stored rows are count-prefixed. The optional bytes after the last value
/// are the creating transaction ID. Older rows have PostgreSQL's FrozenTransactionId.
pub(crate) fn row_payload_len(raw: &[u8]) -> SqlResult<usize> {
    let count = raw
        .first_chunk()
        .copied()
        .map(u16::from_le_bytes)
        .ok_or_else(|| SqlError::internal("corrupt row payload"))?;
    let mut pos = 2;
    for _ in 0..count {
        skip_value(raw, &mut pos)?;
    }
    if pos > raw.len() {
        return Err(SqlError::internal("truncated row payload"));
    }
    Ok(pos)
}

/// The end of the row delimits the xid, so omit high zero bytes.
/// Normal SQL transaction IDs are >= 3 (0 = invalid, 1 = bootstrap, 2 = frozen);
/// an absent trailer decodes as FrozenTransactionId (2).
pub(crate) fn append_xmin(raw: &mut Vec<u8>, xid: u32) {
    debug_assert!(xid >= 3);
    let len = 4 - xid.leading_zeros() as usize / 8;
    raw.extend_from_slice(&xid.to_le_bytes()[..len]);
}

pub(crate) fn row_xmin(raw: &[u8]) -> SqlResult<u32> {
    let Ok(len) = row_payload_len(raw) else {
        return Ok(2);
    };
    let trailer = &raw[len..];
    if trailer.is_empty() {
        return Ok(2);
    }
    let mut bytes = [0; 4];
    bytes
        .get_mut(..trailer.len())
        .ok_or_else(|| SqlError::internal("corrupt row version"))?
        .copy_from_slice(trailer);
    Ok(u32::from_le_bytes(bytes))
}

/// Whether two stored row values hold identical column payloads (ignoring any trailing xmin).
pub(crate) fn row_payloads_equal(a: &[u8], b: &[u8]) -> bool {
    if a == b {
        return true;
    }
    if a.len().abs_diff(b.len()) > 4 {
        return false;
    }
    match (row_payload_len(a), row_payload_len(b)) {
        (Ok(la), Ok(lb)) => a[..la] == b[..lb],
        _ => false,
    }
}

/// Encode a single value as lowercase hex of `encode_value` bytes for `ColumnDef.missing`.
pub(crate) fn encode_missing_value(v: &Value) -> String {
    let mut raw = Vec::new();
    encode_value(v, &mut raw);
    let mut hex = String::with_capacity(raw.len() * 2);
    for b in raw {
        use std::fmt::Write;
        let _ = write!(&mut hex, "{b:02x}");
    }
    hex
}

/// Decode `ColumnDef.missing` hex back into a runtime `Value`.
pub(crate) fn decode_missing_value(hex: &str) -> SqlResult<Value> {
    let (pairs, rem) = hex.as_bytes().as_chunks::<2>();
    if !rem.is_empty() {
        return Err(SqlError::internal("corrupt missing column value"));
    }
    let mut raw = Vec::with_capacity(pairs.len());
    for pair in pairs {
        let s = std::str::from_utf8(pair)
            .map_err(|_| SqlError::internal("corrupt missing column value"))?;
        let b = u8::from_str_radix(s, 16)
            .map_err(|_| SqlError::internal("corrupt missing column value"))?;
        raw.push(b);
    }
    let mut pos = 0;
    let val = decode_value(&raw, &mut pos)?;
    if pos != raw.len() {
        return Err(SqlError::internal("corrupt missing column value"));
    }
    Ok(val)
}

/// Decode a stored row when no `TableSchema` is available (e.g. a dropped table in CDC).
/// All schema-aware readers must use [`crate::catalog::RowDecoder`] so missing trailing
/// columns get their catalog default.
pub fn decode_row_without_schema(src: &[u8]) -> SqlResult<Vec<Value>> {
    decode_row_with_capacity(src, 0, &[])
}

/// Maximum raw stored row or JSONB text size allowed during an inline attempt on a Tokio worker.
const INLINE_MAX_ROW_BYTES: usize = 32 * 1024;

#[cfg(test)]
pub(crate) fn decode_row(src: &[u8]) -> SqlResult<Vec<Value>> {
    decode_row_with_capacity(src, 0, &[])
}

pub(crate) fn decode_row_with_capacity(
    src: &[u8],
    min_capacity: usize,
    missing: &[Value],
) -> SqlResult<Vec<Value>> {
    if src.len() > INLINE_MAX_ROW_BYTES && kvist_store::is_inline_attempt() {
        return Err(SqlError::needs_offload());
    }
    let (src, shortened) = split_shortened(src);
    if src.len() < 2 {
        return Err(SqlError::internal("corrupt row payload"));
    }
    let count = u16::from_le_bytes([src[0], src[1]]) as usize;
    let mut pos = 2usize;
    let mut out = Vec::with_capacity(count.max(min_capacity));
    for column in 0..count as u16 {
        out.push(match shortened {
            Some(table_id) if skip_not_loaded(src, &mut pos) => {
                Value::NotLoaded { table_id, column }
            }
            Some(_) if skip_missing_col(src, &mut pos) => {
                missing.get(column as usize).cloned().unwrap_or(Value::Null)
            }
            _ => decode_value(src, &mut pos)?,
        });
    }
    Ok(out)
}

/// Zero-allocation projection-pushdown decoder: ONLY decodes columns where `mask[i] == true`,
/// stopping immediately after `max_col` (skipping trailing columns completely!).
/// Returns whether any of the values is a float.
#[inline]
pub(crate) fn decode_row_into_mask(
    src: &[u8],
    mask: &[bool],
    max_col: usize,
    out: &mut [Value],
    missing: &[Value],
) -> SqlResult<bool> {
    if src.len() > INLINE_MAX_ROW_BYTES && kvist_store::is_inline_attempt() {
        return Err(SqlError::needs_offload());
    }
    let (src, shortened) = split_shortened(src);
    if src.len() < 2 {
        return Err(SqlError::internal("corrupt row payload"));
    }
    let count = u16::from_le_bytes([src[0], src[1]]) as usize;
    let mut pos = 2usize;
    let mut has_floats = false;
    let limit = count.min(out.len()).min(max_col);
    for i in 0..limit {
        if let Some(table_id) = shortened {
            if skip_not_loaded(src, &mut pos) {
                if mask[i] {
                    let column = i as u16;
                    out[i] = Value::NotLoaded { table_id, column };
                }
                continue;
            }
            if skip_missing_col(src, &mut pos) {
                if mask[i] {
                    out[i] = missing.get(i).cloned().unwrap_or(Value::Null);
                }
                continue;
            }
        }
        if mask[i] {
            has_floats |= src.get(pos) == Some(&FLOAT64);
            out[i] = decode_value(src, &mut pos)?;
        } else {
            skip_value(src, &mut pos)?;
        }
    }
    Ok(has_floats)
}

/// Is any of the values a float?
pub(crate) fn row_has_floats(src: &[u8]) -> SqlResult<bool> {
    let (src, shortened) = split_shortened(src);
    let count = src.first_chunk().map_or(0, |n| u16::from_le_bytes(*n));
    let mut pos = 2;
    for _ in 0..count {
        if shortened.is_some()
            && (skip_not_loaded(src, &mut pos) || skip_missing_col(src, &mut pos))
        {
            continue;
        }
        if src.get(pos) == Some(&FLOAT64) {
            return Ok(true);
        }
        skip_value(src, &mut pos)?;
    }
    Ok(false)
}

/// Decode a single column `target_idx` from a raw binary (possibly shortened) row slice without
/// decoding any other column!
#[inline]
pub(crate) fn decode_row_single(
    src: &[u8],
    target_idx: usize,
    missing: &[Value],
) -> SqlResult<Value> {
    if src.len() > INLINE_MAX_ROW_BYTES && kvist_store::is_inline_attempt() {
        return Err(SqlError::needs_offload());
    }
    let (src, shortened) = split_shortened(src);
    if src.len() < 2 {
        return Err(SqlError::internal("corrupt row payload"));
    }
    let count = u16::from_le_bytes([src[0], src[1]]) as usize;
    if target_idx >= count {
        return Ok(missing.get(target_idx).cloned().unwrap_or(Value::Null));
    }
    if let Some(table_id) = shortened {
        return decode_row_single_shortened(src, table_id, target_idx, missing);
    }
    let mut pos = 2usize;
    for _ in 0..target_idx {
        skip_value(src, &mut pos)?;
    }
    decode_value(src, &mut pos)
}

#[cold]
fn decode_row_single_shortened(
    src: &[u8],
    table_id: u32,
    target_idx: usize,
    missing: &[Value],
) -> SqlResult<Value> {
    let mut pos = 2usize;
    for _ in 0..target_idx {
        if skip_not_loaded(src, &mut pos) || skip_missing_col(src, &mut pos) {
            continue;
        }
        skip_value(src, &mut pos)?;
    }
    if skip_not_loaded(src, &mut pos) {
        return Ok(Value::NotLoaded {
            table_id,
            column: target_idx as u16,
        });
    }
    if skip_missing_col(src, &mut pos) {
        return Ok(missing.get(target_idx).cloned().unwrap_or(Value::Null));
    }
    decode_value(src, &mut pos)
}

/// Whether `target_idx` in an encoded (possibly shortened) row is stored as NULL, without
/// decoding any column value. Missing trailing columns use `missing` (or `NULL`).
#[inline]
pub(crate) fn row_column_is_null(
    src: &[u8],
    target_idx: usize,
    missing: &[Value],
) -> SqlResult<bool> {
    let (src, shortened) = split_shortened(src);
    if src.len() < 2 {
        return Err(SqlError::internal("corrupt row payload"));
    }
    let count = u16::from_le_bytes([src[0], src[1]]) as usize;
    if target_idx >= count {
        return Ok(missing.get(target_idx).is_none_or(Value::is_null));
    }
    let mut pos = 2usize;
    for _ in 0..target_idx {
        if shortened.is_some()
            && (skip_not_loaded(src, &mut pos) || skip_missing_col(src, &mut pos))
        {
            continue;
        }
        skip_value(src, &mut pos)?;
    }
    if let Some(table_id) = shortened {
        if skip_not_loaded(src, &mut pos) {
            return Err(SqlError::ColumnNotRead {
                table_id,
                column: target_idx as u16,
            });
        }
        if skip_missing_col(src, &mut pos) {
            return Ok(missing.get(target_idx).is_none_or(Value::is_null));
        }
    }
    let tag = *src
        .get(pos)
        .ok_or_else(|| SqlError::internal("corrupt value: EOF"))?;
    if tag == 0 {
        return Ok(true);
    }
    if size_of_value(tag).is_none() {
        return Err(SqlError::internal("unknown row tag"));
    }
    Ok(false)
}

/// Fails with SQLSTATE `22003` if `val` does not fit into an `INT2` or `INT4`.
#[deny(clippy::wildcard_enum_match_arm)]
pub fn check_int_range(val: i64, dt: &DataType) -> SqlResult<()> {
    let fits = match dt {
        DataType::Int2 => i16::try_from(val).is_ok(),
        DataType::Int4 => i32::try_from(val).is_ok(),
        DataType::Oid | DataType::Xid => u32::try_from(val).is_ok(),
        DataType::Bool
        | DataType::Int8
        | DataType::Float4
        | DataType::Float8
        | DataType::Numeric
        | DataType::Text
        | DataType::Bytea
        | DataType::Uuid
        | DataType::Inet
        | DataType::Cidr
        | DataType::Date
        | DataType::Time
        | DataType::Timetz
        | DataType::Timestamp
        | DataType::Timestamptz
        | DataType::Interval
        | DataType::Jsonb
        | DataType::Vector(_)
        | DataType::TsVector
        | DataType::TsQuery
        | DataType::Spatial(_)
        | DataType::Composite(_)
        | DataType::Array(_)
        | DataType::Shown(_) => true,
    };
    if fits {
        Ok(())
    } else {
        Err(SqlError::out_of_range(&dt.pg_display_name()))
    }
}

/// Zero-decode in-place `i64` patch on a raw binary row slice: computes `col = col +/- rhs`
/// (when `is_add`) or `col = rhs` without decoding other columns (e.g. skipping 84-byte `filler` TEXT!).
/// Enforces checked `INT2`/`INT4`/`INT8` overflow (SQLSTATE `22003`).
/// Returns `Ok(None)` if `col_idx` is NULL or non-`Int64` so the caller falls back cleanly.
#[inline]
pub fn patch_row_i64(
    src: &[u8],
    col_idx: usize,
    rhs: i64,
    is_add: bool,
    negate_rhs: bool,
    dt: &DataType,
) -> SqlResult<Option<Vec<u8>>> {
    if src.len() < 2 {
        return Ok(None);
    }
    let count = u16::from_le_bytes([src[0], src[1]]) as usize;
    if col_idx >= count {
        return Ok(None);
    }
    let mut pos = 2usize;
    for _ in 0..col_idx {
        if skip_value(src, &mut pos).is_err() {
            return Ok(None);
        }
    }
    if pos + 9 > src.len() || src[pos] != 2 {
        return Ok(None);
    }
    let cur = i64::from_le_bytes(src[pos + 1..pos + 9].try_into().unwrap());
    let next = if is_add {
        if negate_rhs {
            cur.checked_sub(rhs)
        } else {
            cur.checked_add(rhs)
        }
        .ok_or_else(|| SqlError::out_of_range("bigint"))?
    } else {
        rhs
    };
    check_int_range(next, dt)?;
    let mut out = src.to_vec();
    out[pos + 1..pos + 9].copy_from_slice(&next.to_le_bytes());
    Ok(Some(out))
}

#[inline]
fn skip_value(src: &[u8], pos: &mut usize) -> SqlResult<()> {
    if *pos >= src.len() {
        return Err(SqlError::internal("truncated row value"));
    }
    let tag = src[*pos];
    *pos += 1;
    match tag {
        0 => Ok(()), // Null
        1 => {
            *pos += 1;
            Ok(())
        } // Bool
        2 | 3 | 7 | 16 | 19 => {
            *pos += 8;
            Ok(())
        } // Int64 | Float64 | Timestamp | LocalTimestamp | Time
        20 => {
            *pos += 12;
            Ok(())
        } // Timetz
        6 | 13 => {
            *pos += 16;
            Ok(())
        } // Uuid | Interval
        8 => {
            *pos += 4;
            Ok(())
        } // Date
        4 | 5 | 9 | 12 | 14 | 15 | 17 | 18 | 22 => {
            if *pos + 4 > src.len() {
                return Err(SqlError::internal("truncated varlen"));
            }
            let len = u32::from_le_bytes(src[*pos..*pos + 4].try_into().unwrap()) as usize;
            *pos += 4 + len;
            Ok(())
        } // Text | Bytea | Jsonb | Numeric | TsVector | TsQuery | Spatial | Inet
        10 => {
            if *pos + 4 > src.len() {
                return Err(SqlError::internal("truncated vector"));
            }
            let len = u32::from_le_bytes(src[*pos..*pos + 4].try_into().unwrap()) as usize;
            *pos += 4 + len * 4;
            Ok(())
        } // Vector
        11 | 21 => {
            if *pos + 4 > src.len() {
                return Err(SqlError::internal("truncated row value"));
            }
            let len = u32::from_le_bytes(src[*pos..*pos + 4].try_into().unwrap()) as usize;
            *pos += 4;
            for _ in 0..len {
                skip_value(src, pos)?;
            }
            Ok(())
        } // Array | Row
        _ => Err(SqlError::internal("unknown row tag")),
    }
}

/// Append a value of a row. See [`encode_row`].
#[inline]
#[deny(clippy::wildcard_enum_match_arm)]
pub fn encode_value(v: &Value, out: &mut Vec<u8>) {
    match v {
        Value::Null => out.push(0),
        // Rows that are written are always read in full.
        Value::NotLoaded { .. } => unreachable!("a column was used but not read"),
        Value::Bool(b) => {
            out.push(1);
            out.push(if *b { 1 } else { 0 });
        }
        Value::Int64(i) => {
            out.push(2);
            out.extend_from_slice(&i.to_le_bytes());
        }
        Value::Float64(f) => {
            out.push(3);
            out.extend_from_slice(&f.to_le_bytes());
        }
        Value::Text(s) => {
            out.push(4);
            let b = s.as_bytes();
            out.extend_from_slice(&(b.len() as u32).to_le_bytes());
            out.extend_from_slice(b);
        }
        Value::Bytea(b) => {
            out.push(5);
            out.extend_from_slice(&(b.len() as u32).to_le_bytes());
            out.extend_from_slice(b);
        }
        Value::Uuid(u) => {
            out.push(6);
            out.extend_from_slice(u.as_bytes());
        }
        Value::Timestamp(us) => {
            out.push(7);
            out.extend_from_slice(&us.to_le_bytes());
        }
        Value::LocalTimestamp(us) => {
            out.push(16);
            out.extend_from_slice(&us.to_le_bytes());
        }
        Value::Date(d) => {
            out.push(8);
            out.extend_from_slice(&d.to_le_bytes());
        }
        Value::Jsonb(j) => {
            out.push(9);
            let s = format::encode_jsonb(j);
            let b = s.as_bytes();
            out.extend_from_slice(&(b.len() as u32).to_le_bytes());
            out.extend_from_slice(b);
        }
        Value::Vector(vec) => {
            out.push(10);
            out.extend_from_slice(&(vec.len() as u32).to_le_bytes());
            for &x in vec {
                out.extend_from_slice(&x.to_le_bytes());
            }
        }
        Value::Array(items) => {
            out.push(11);
            out.extend_from_slice(&(items.len() as u32).to_le_bytes());
            for it in items {
                encode_value(it, out);
            }
        }
        Value::Numeric(n) => {
            out.push(12);
            let b = n.to_pg_binary();
            out.extend_from_slice(&(b.len() as u32).to_le_bytes());
            out.extend_from_slice(&b);
        }
        Value::Interval(iv) => {
            out.push(13);
            out.extend_from_slice(&iv.to_pg_binary());
        }
        Value::TsVector(v) => {
            out.push(14);
            let at = out.len();
            out.extend_from_slice(&[0; 4]);
            v.encode(out);
            let len = (out.len() - at - 4) as u32;
            out[at..at + 4].copy_from_slice(&len.to_le_bytes());
        }
        Value::TsQuery(q) => {
            out.push(15);
            let s = q.to_string();
            out.extend_from_slice(&(s.len() as u32).to_le_bytes());
            out.extend_from_slice(s.as_bytes());
        }
        Value::Spatial(s) => {
            out.push(match s.kind() {
                SpatialKind::Geometry => 17,
                SpatialKind::Geography => 18,
            });
            let b = s.to_ewkb();
            out.extend_from_slice(&(b.len() as u32).to_le_bytes());
            out.extend_from_slice(&b);
        }
        Value::Time(us) => {
            out.push(19);
            out.extend_from_slice(&us.to_le_bytes());
        }
        Value::Timetz(t) => {
            out.push(20);
            out.extend_from_slice(&t.to_pg_binary());
        }
        // Without its type, which is that of the column.
        Value::Row(row) => {
            out.push(21);
            out.extend_from_slice(&(row.values().len() as u32).to_le_bytes());
            for v in row.values() {
                encode_value(v, out);
            }
        }
        Value::Inet(net) => {
            out.push(22);
            let b = net.to_pg_binary();
            out.extend_from_slice(&(b.len() as u32).to_le_bytes());
            out.extend_from_slice(&b);
        }
    }
}

/// What a stored `Value::Float64` starts with.
const FLOAT64: u8 = 3;

fn decode_value(src: &[u8], pos: &mut usize) -> SqlResult<Value> {
    if *pos >= src.len() {
        return Err(SqlError::internal("corrupt value: EOF"));
    }
    let tag = src[*pos];
    *pos += 1;
    let take = |pos: &mut usize, n: usize| -> SqlResult<&[u8]> {
        if *pos + n > src.len() {
            return Err(SqlError::internal("corrupt value: truncated"));
        }
        let s = &src[*pos..*pos + n];
        *pos += n;
        Ok(s)
    };
    match tag {
        0 => Ok(Value::Null),
        1 => Ok(Value::Bool(take(pos, 1)?[0] != 0)),
        2 => Ok(Value::Int64(i64::from_le_bytes(
            take(pos, 8)?.try_into().unwrap(),
        ))),
        FLOAT64 => Ok(Value::Float64(f64::from_le_bytes(
            take(pos, 8)?.try_into().unwrap(),
        ))),
        4 => {
            let len = u32::from_le_bytes(take(pos, 4)?.try_into().unwrap()) as usize;
            let s = std::str::from_utf8(take(pos, len)?)
                .map_err(|e| SqlError::internal(e.to_string()))?;
            Ok(Value::Text(s.to_string()))
        }
        5 => {
            let len = u32::from_le_bytes(take(pos, 4)?.try_into().unwrap()) as usize;
            Ok(Value::Bytea(take(pos, len)?.to_vec()))
        }
        6 => {
            let b: [u8; 16] = take(pos, 16)?.try_into().unwrap();
            Ok(Value::Uuid(Uuid::from_bytes(b)))
        }
        7 => Ok(Value::Timestamp(i64::from_le_bytes(
            take(pos, 8)?.try_into().unwrap(),
        ))),
        8 => Ok(Value::Date(i32::from_le_bytes(
            take(pos, 4)?.try_into().unwrap(),
        ))),
        9 => {
            let len = u32::from_le_bytes(take(pos, 4)?.try_into().unwrap()) as usize;
            let s = std::str::from_utf8(take(pos, len)?)
                .map_err(|e| SqlError::internal(e.to_string()))?;
            format::decode_jsonb(s).map(Value::Jsonb)
        }
        10 => {
            let len = u32::from_le_bytes(take(pos, 4)?.try_into().unwrap()) as usize;
            let mut vec = Vec::with_capacity(len);
            for _ in 0..len {
                vec.push(f32::from_le_bytes(take(pos, 4)?.try_into().unwrap()));
            }
            Ok(Value::Vector(vec))
        }
        11 | 21 => {
            let len = u32::from_le_bytes(take(pos, 4)?.try_into().unwrap()) as usize;
            let mut items = Vec::with_capacity(len);
            for _ in 0..len {
                items.push(decode_value(src, pos)?);
            }
            Ok(match tag {
                11 => Value::Array(items),
                _ => Value::Row(Box::new(Row::record(items))),
            })
        }
        12 => {
            let len = u32::from_le_bytes(take(pos, 4)?.try_into().unwrap()) as usize;
            let b = take(pos, len)?;
            Ok(Value::Numeric(PgNumeric::from_pg_binary(b)?))
        }
        13 => {
            let b = take(pos, 16)?;
            Ok(Value::Interval(PgInterval::from_pg_binary(b)?))
        }
        14 => {
            let len = u32::from_le_bytes(take(pos, 4)?.try_into().unwrap()) as usize;
            TsVector::decode(take(pos, len)?)
                .map(Value::TsVector)
                .ok_or_else(|| SqlError::internal("corrupt tsvector value"))
        }
        15 => {
            let len = u32::from_le_bytes(take(pos, 4)?.try_into().unwrap()) as usize;
            let s = std::str::from_utf8(take(pos, len)?)
                .map_err(|e| SqlError::internal(e.to_string()))?;
            Ok(Value::TsQuery(Box::new(TsQuery::parse(s)?)))
        }
        16 => Ok(Value::LocalTimestamp(i64::from_le_bytes(
            take(pos, 8)?.try_into().unwrap(),
        ))),
        17 | 18 => {
            let kind = match tag {
                17 => SpatialKind::Geometry,
                _ => SpatialKind::Geography,
            };
            let len = u32::from_le_bytes(take(pos, 4)?.try_into().unwrap()) as usize;
            SpatialValue::decode(kind, take(pos, len)?).map(Value::Spatial)
        }
        19 => Ok(Value::Time(i64::from_le_bytes(
            take(pos, 8)?.try_into().unwrap(),
        ))),
        20 => Ok(Value::Timetz(PgTimeTz::from_stored(
            take(pos, 12)?.try_into().unwrap(),
        ))),
        22 => {
            let len = u32::from_le_bytes(take(pos, 4)?.try_into().unwrap()) as usize;
            PgInet::from_stored(take(pos, len)?).map(Value::Inet)
        }
        other => Err(SqlError::internal(format!("unknown value tag {other}"))),
    }
}

/// Integer input: decimal, or hexadecimal, octal and binary with a prefix. Digits may be grouped
/// with underscores.
fn parse_int(s: &str) -> SqlResult<i64> {
    let bad = || SqlError::invalid_value(format!("invalid input syntax for type integer: \"{s}\""));
    let t = s.trim();
    let (neg, t) = match t.strip_prefix('-') {
        Some(rest) => (true, rest),
        None => (false, t.strip_prefix('+').unwrap_or(t)),
    };
    let (radix, digits) = match t.get(..2) {
        Some("0x" | "0X") => (16, &t[2..]),
        Some("0o" | "0O") => (8, &t[2..]),
        Some("0b" | "0B") => (2, &t[2..]),
        _ => (10, t),
    };
    let digits = strip_digit_groups(digits, radix != 10).ok_or_else(bad)?;
    if digits.is_empty() || !digits.chars().all(|c| c.is_digit(radix)) {
        return Err(bad());
    }
    let sign = if neg { "-" } else { "" };
    i64::from_str_radix(&format!("{sign}{digits}"), radix).map_err(|_| SqlError::Pg {
        code: "22003",
        message: format!("value \"{s}\" is out of range for type bigint"),
    })
}

/// Remove the underscores of `1_000`. Each one needs a digit on both sides.
pub(crate) fn strip_digit_groups(digits: &str, leading: bool) -> Option<String> {
    let ok =
        !digits.ends_with('_') && !digits.contains("__") && (leading || !digits.starts_with('_'));
    ok.then(|| digits.replace('_', ""))
}

fn parse_float(s: &str) -> SqlResult<f64> {
    let t = s.trim();
    let f: f64 = t.parse().map_err(|_| {
        SqlError::invalid_value(format!(
            "invalid input syntax for type double precision: \"{s}\""
        ))
    })?;
    let has_digit = |r: std::ops::RangeInclusive<u8>| {
        t.bytes()
            .take_while(|b| !matches!(b, b'e' | b'E'))
            .any(|b| r.contains(&b))
    };
    if (f.is_infinite() && has_digit(b'0'..=b'9')) || (f == 0.0 && has_digit(b'1'..=b'9')) {
        return Err(SqlError::Pg {
            code: "22003",
            message: format!("\"{s}\" is out of range for type double precision"),
        });
    }
    Ok(f)
}

/// Round to `REAL`. The result is the `f64` with the same shortest decimal digits.
fn to_float4(f: f64) -> SqlResult<f64> {
    let r = f as f32;
    if (r.is_infinite() && f.is_finite()) || (r == 0.0 && f != 0.0) {
        return Err(SqlError::out_of_range("real"));
    }
    Ok(r.to_string().parse().unwrap_or(f64::from(r)))
}

pub fn parse_date(s: &str) -> SqlResult<i32> {
    Ok(parse_datetime(s, "date")?.day)
}

/// Parse a `TIMESTAMPTZ`. Without an offset it is in the time zone of the session.
pub fn parse_timestamp(s: &str) -> SqlResult<i64> {
    let parsed = parse_datetime(s, "timestamp")?;
    if format::infinity_of_micros(parsed.local).is_some() {
        return Ok(parsed.local);
    }
    let us = match parsed.offset {
        Some(offset) => (parsed.local.checked_sub(offset))
            .filter(|us| (format::MIN_TIMESTAMP..i64::MAX).contains(us)),
        None => time_zone::from_local(parsed.local).ok(),
    };
    us.ok_or_else(|| SqlError::datetime_range(format!("timestamp out of range: \"{s}\"")))
}

pub(crate) struct DateTimeInput {
    /// Days since 1970-01-01. Not the day of `local` for a time like `24:00`.
    day: i32,
    /// The wall clock, in microseconds since 1970-01-01.
    pub local: i64,
    /// Offset of the wall clock from UTC in microseconds, if the input has one.
    pub offset: Option<i64>,
    /// The time of day, if the input included one (may be `24:00:00`).
    pub time_us: Option<i64>,
}

/// Parse `YYYY-MM-DD[{T| }HH:MM[:SS[.fff]]][zone]`. The date can also be `MM-DD-YY[YY]`.
pub(crate) fn parse_datetime(s: &str, ty: &str) -> SqlResult<DateTimeInput> {
    let fail = |problem: Problem| problem.of(s, ty);
    let range = || Problem::Range.of(s, ty);
    if let Some(positive) = format::parse_infinity(s) {
        let (day, local) = match positive {
            true => (i32::MAX, i64::MAX),
            false => (i32::MIN, i64::MIN),
        };
        return Ok(DateTimeInput {
            day,
            local,
            offset: None,
            time_us: None,
        });
    }
    let (t, bc) = match s.trim() {
        t if t.len() > 3 && t.as_bytes()[t.len() - 3..].eq_ignore_ascii_case(b" bc") => {
            (&t[..t.len() - 3], true)
        }
        t => (t, false),
    };
    fn date_fields(t: &str, bc: bool) -> Option<(i64, i64, i64, &str)> {
        let (first, after_first) = digits(t)?;
        let (second, after_second) = digits(after_first.strip_prefix('-')?)?;
        let third_text = after_second.strip_prefix('-')?;
        let (third, rest) = digits(third_text)?;
        // Years have at least three digits, or come last.
        if t.len() - after_first.len() > 2 {
            return Some((first, second, third, rest));
        }
        let year = match third {
            _ if bc || third_text.len() - rest.len() > 2 => third,
            0..70 => 2000 + third,
            _ => 1900 + third,
        };
        Some((year, first, second, rest))
    }
    let (year, month, day, mut rest) =
        date_fields(t, bc).ok_or_else(|| Problem::Syntax.of(s, ty))?;
    let year = if bc { 1 - year } else { year };
    if year == 0 && !bc {
        return Err(range());
    }
    let mut time_us = None;
    let time = rest.strip_prefix(['T', 't']).unwrap_or(rest).trim_start();
    if time.starts_with(|c: char| c.is_ascii_digit()) && time.len() < rest.len() {
        let (us, after) = clock(time).map_err(fail)?;
        time_us = Some(us);
        rest = after;
    }
    let days = (i32::try_from(year).ok())
        .and_then(|y| {
            NaiveDate::from_ymd_opt(y, u32::try_from(month).ok()?, u32::try_from(day).ok()?)
        })
        .map(|date| (date - NaiveDate::default()).num_days());
    let offset_us = match rest.trim() {
        "" => None,
        zone => {
            let local = days.unwrap_or(0) * MICROS_PER_DAY + time_us.unwrap_or(0);
            Some(zone_offset(zone, local).map_err(fail)? * 1_000_000)
        }
    };
    let days = days.ok_or_else(range)?;
    (days.checked_mul(86_400_000_000))
        .and_then(|us| us.checked_add(time_us.unwrap_or(0)))
        .filter(|us| *us >= format::MIN_TIMESTAMP)
        .map(|local| DateTimeInput {
            day: days as i32,
            local,
            offset: offset_us,
            time_us,
        })
        .ok_or_else(|| SqlError::datetime_range(format!("{ty} out of range: \"{s}\"")))
}

/// Parse `[1,2,3]`.
pub fn parse_vector_text(s: &str) -> SqlResult<Vec<f32>> {
    let bad = || SqlError::invalid_value(format!("invalid input syntax for type vector: \"{s}\""));
    let items = (s.trim().strip_prefix('['))
        .and_then(|s| s.strip_suffix(']'))
        .ok_or_else(|| bad().with_detail("Vector contents must be inside of \"[\" and \"]\"."))?;
    if items.trim().is_empty() {
        return checked_vector(Vec::new());
    }
    let parse = |item: &str| {
        let x: f32 = item.trim().parse().map_err(|_| bad())?;
        match x.is_infinite() && item.contains(|c: char| c.is_ascii_digit()) {
            true => Err(SqlError::Pg {
                code: "22003",
                message: format!("\"{}\" is out of range for type vector", item.trim()),
            }),
            false => Ok(x),
        }
    };
    checked_vector(items.split(',').map(parse).collect::<SqlResult<_>>()?)
}

fn array_text(items: &[Value], item_text: &dyn Fn(&Value) -> String) -> String {
    let parts: Vec<String> = items
        .iter()
        .map(|it| match it {
            Value::Null => "NULL".into(),
            Value::Array(_) => item_text(it),
            other => quote_array_item(item_text(other)),
        })
        .collect();
    format!("{{{}}}", parts.join(","))
}

/// Most dimensions of a vector.
pub const MAX_VECTOR_DIM: usize = 16_000;

/// A vector of `components`. Distances to `NaN` or infinite components have no order, so vectors
/// may not contain them.
fn checked_vector(mut components: Vec<f32>) -> SqlResult<Vec<f32>> {
    let problem = |code, message: String| Err(SqlError::Pg { code, message });
    if components.is_empty() {
        return problem("22000", "vector must have at least 1 dimension".into());
    }
    if components.len() > MAX_VECTOR_DIM {
        let message = format!("vector cannot have more than {MAX_VECTOR_DIM} dimensions");
        return problem("54000", message);
    }
    for x in &mut components {
        if x.is_nan() {
            return problem("22023", "NaN not allowed in vector".into());
        }
        if x.is_infinite() {
            return problem("22023", "infinite value not allowed in vector".into());
        }
        // Without -0, equal vectors have the same text and index key.
        *x += 0.0;
    }
    Ok(components)
}

/// Most dimensions of an array.
const MAX_DIMENSIONS: usize = 6;

fn too_many_dimensions() -> SqlError {
    SqlError::Pg {
        code: "54000",
        message: format!(
            "number of array dimensions exceeds the maximum allowed ({MAX_DIMENSIONS})"
        ),
    }
}

pub fn uneven_array() -> SqlError {
    SqlError::Pg {
        code: "2202E",
        message: "multidimensional arrays must have sub-arrays with matching dimensions".into(),
    }
}

/// The length of an array in each of its dimensions: nothing if it has no items, and `None` if
/// the arrays inside of it differ.
pub fn array_dimensions(items: &[Value]) -> Option<Vec<usize>> {
    if !items.iter().any(|v| matches!(v, Value::Array(_))) {
        return Some(if items.is_empty() {
            Vec::new()
        } else {
            vec![items.len()]
        });
    }
    let mut inner = items.iter().map(|v| match v {
        Value::Array(items) => array_dimensions(items),
        Value::Null => Some(Vec::new()),
        _ => None,
    });
    let first = inner.next()??;
    if !inner.all(|dims| dims.as_ref() == Some(&first)) {
        return None;
    }
    let is_empty = first.is_empty();
    Some(if is_empty {
        first
    } else {
        [vec![items.len()], first].concat()
    })
}

fn quote_array_item(item: String) -> String {
    let special = |c: char| matches!(c, '{' | '}' | ',' | '"' | '\\') || c.is_whitespace();
    if !item.is_empty() && !item.contains(special) && !item.eq_ignore_ascii_case("NULL") {
        return item;
    }
    format!("\"{}\"", item.replace('\\', "\\\\").replace('"', "\\\""))
}

/// Parse an array literal like `{1,NULL,"a,b"}`, which may contain other arrays.
fn parse_pg_array_text(s: &str, inner: &DataType) -> SqlResult<Value> {
    let bad = || SqlError::invalid_value(format!("malformed array literal: \"{s}\""));
    let mut item_type = inner;
    while let DataType::Array(t) = item_type {
        item_type = t;
    }
    let mut chars = s.trim().chars().peekable();
    if chars.next() != Some('{') {
        let detail = "Array value must start with \"{\" or dimension information.";
        return Err(bad().with_detail(detail));
    }
    // Arrays that are still open, innermost last.
    let mut open: Vec<Vec<Value>> = vec![Vec::new()];
    loop {
        while chars.next_if(|c| c.is_whitespace()).is_some() {}
        let items = open.last_mut().ok_or_else(bad)?;
        match chars.peek().ok_or_else(bad)? {
            '{' => {
                chars.next();
                if open.len() == MAX_DIMENSIONS {
                    return Err(too_many_dimensions());
                }
                open.push(Vec::new());
                continue;
            }
            // Only an empty array can end right here: a comma needs an item after it.
            '}' if items.is_empty() => {}
            '"' => {
                chars.next();
                let mut item = String::new();
                loop {
                    match chars.next().ok_or_else(bad)? {
                        '"' => break,
                        '\\' => item.push(chars.next().ok_or_else(bad)?),
                        c => item.push(c),
                    }
                }
                items.push(Value::Text(item).cast_to(item_type)?);
            }
            _ => {
                let mut item = String::new();
                while let Some(c) = chars.next_if(|c| !matches!(c, ',' | '{' | '}' | '"')) {
                    item.push(if c == '\\' {
                        chars.next().ok_or_else(bad)?
                    } else {
                        c
                    });
                }
                let item = item.trim();
                items.push(match item {
                    "" => return Err(bad()),
                    _ if item.eq_ignore_ascii_case("NULL") => Value::Null,
                    _ => Value::Text(item.to_string()).cast_to(item_type)?,
                });
            }
        }
        // After an item: a comma, or the end of one or more arrays.
        loop {
            while chars.next_if(|c| c.is_whitespace()).is_some() {}
            match chars.next().ok_or_else(bad)? {
                ',' => break,
                '}' => {
                    let items = open.pop().ok_or_else(bad)?;
                    match open.last_mut() {
                        Some(outer) => outer.push(Value::Array(items)),
                        None if chars.next().is_none() => {
                            return Value::array(items).map_err(|_| bad());
                        }
                        None => return Err(bad()),
                    }
                }
                _ => return Err(bad()),
            }
        }
    }
}

/// Parse relative time expressions like `'-5m'`, `'-30s'`, `'-2h'`, `'-1d'` or ISO timestamps
/// for `AS OF` time-travel queries.
pub fn parse_as_of_timestamp_ms(expr: &str, now_ms: u64) -> SqlResult<u64> {
    let s = expr.trim();
    if let Some(rest) = s.strip_prefix('-') {
        let (num_str, mult_ms): (&str, u64) = if let Some(n) = rest.strip_suffix("ms") {
            (n, 1)
        } else if let Some(n) = rest.strip_suffix('s') {
            (n, 1_000)
        } else if let Some(n) = rest.strip_suffix('m') {
            (n, 60_000)
        } else if let Some(n) = rest.strip_suffix('h') {
            (n, 3_600_000)
        } else if let Some(n) = rest.strip_suffix('d') {
            (n, 86_400_000)
        } else {
            return Err(SqlError::invalid_value(format!(
                "invalid relative AS OF duration: \"{s}\""
            )));
        };
        let n: u64 = num_str
            .trim()
            .parse()
            .map_err(|_| SqlError::invalid_value(format!("invalid AS OF duration: \"{s}\"")))?;
        return Ok(now_ms.saturating_sub(n.saturating_mul(mult_ms)));
    }
    if let Ok(ms) = s.parse::<u64>() {
        return Ok(ms);
    }
    let us = parse_timestamp(s)?;
    Ok((us / 1_000).max(0) as u64)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn stored_xmin_preserves_legacy_rows_and_all_xid_widths() {
        let values = [Value::Int64(8), Value::Null, Value::Text("abc".into())];
        let row = encode_row(&values);
        assert_eq!(row_xmin(&row).unwrap(), 2);
        for id in [3, 255, 256, 65535, 65536, 1 << 24, u32::MAX] {
            let mut stored = row.clone();
            append_xmin(&mut stored, id);
            assert_eq!(row_xmin(&stored).unwrap(), id);
            assert_eq!(decode_row(&stored).unwrap(), values);
        }
    }

    /// Files of older versions have these bytes.
    #[test]
    fn stored_values_and_keys_keep_their_format() {
        let json = Value::Jsonb(serde_json::json!({"a": 1.0, "b": [1, "x"]}));
        let mut key = Vec::new();
        encode_sort_key(&[json], &mut key);
        assert_eq!(key, b"\x09{\"a\":1.0,\"b\":[1,\"x\"]}\0\0");

        let vector = Value::Text("a:1 b:2".into()).cast_to(&DataType::TsVector);
        let row = [
            vector.unwrap(),
            Value::LocalTimestamp(-5),
            Value::Timestamp(7),
            Value::Text("end".into()),
        ];
        let raw = encode_row(&row);
        assert_eq!(decode_row(&raw).unwrap(), row);
        for (i, value) in row.iter().enumerate() {
            assert_eq!(decode_row_single(&raw, i, &[]).unwrap(), *value);
        }
        let last = Value::Date(i32::MAX).as_timestamp_us();
        assert_eq!(last, Some(i64::MAX));

        // Out-of-range stored timetz offsets remain readable so old rows never brick a table.
        let legacy = [
            Value::Timetz(PgTimeTz {
                micros: 0,
                offset: 20 * 3600,
            }),
            Value::Timetz(PgTimeTz {
                micros: 0,
                offset: i32::MIN,
            }),
        ];
        assert_eq!(decode_row(&encode_row(&legacy)).unwrap(), legacy);
    }

    #[test]
    #[deny(clippy::wildcard_enum_match_arm)]
    fn pg_oid_round_trips_every_data_type() {
        let all = [
            DataType::Bool,
            DataType::Int2,
            DataType::Int4,
            DataType::Int8,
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
            DataType::Composite(RowType::default()),
            DataType::Array(Box::new(DataType::Int4)),
            DataType::Oid,
            DataType::Xid,
            DataType::Shown(ShownType::VARCHAR),
        ];
        for dt in &all {
            match dt {
                // Wire-transmitted as text or catalog-resolved OIDs.
                DataType::Vector(_) | DataType::Composite(_) | DataType::Shown(_) => continue,
                DataType::Array(_) => {
                    assert_eq!(DataType::from_pg_oid(dt.pg_oid()), *dt, "{dt:?}");
                }
                DataType::Bool
                | DataType::Int2
                | DataType::Int4
                | DataType::Int8
                | DataType::Float4
                | DataType::Float8
                | DataType::Numeric
                | DataType::Text
                | DataType::Bytea
                | DataType::Uuid
                | DataType::Inet
                | DataType::Cidr
                | DataType::Date
                | DataType::Time
                | DataType::Timetz
                | DataType::Timestamp
                | DataType::Timestamptz
                | DataType::Interval
                | DataType::Jsonb
                | DataType::TsVector
                | DataType::TsQuery
                | DataType::Spatial(_)
                | DataType::Oid
                | DataType::Xid => {
                    assert_eq!(DataType::from_pg_oid(dt.pg_oid()), *dt, "scalar {dt:?}");
                    let arr = DataType::Array(Box::new(dt.clone()));
                    assert_eq!(DataType::from_pg_oid(arr.pg_oid()), arr, "array {dt:?}");
                }
            }
        }
    }

    #[test]
    #[deny(clippy::wildcard_enum_match_arm)]
    fn stored_value_tags_are_disjoint_from_markers() {
        let samples = [
            Value::Null,
            Value::Bool(true),
            Value::Int64(42),
            Value::Float64(1.5),
            Value::Text("hi".into()),
            Value::Bytea(vec![1, 2]),
            Value::Uuid(Uuid::nil()),
            Value::Timestamp(7),
            Value::LocalTimestamp(-5),
            Value::Date(1),
            Value::Time(2),
            Value::Timetz(PgTimeTz {
                micros: 3,
                offset: 0,
            }),
            Value::Jsonb(serde_json::json!({"a": 1})),
            Value::Vector(vec![1.0, 2.0]),
            Value::Array(vec![Value::Int64(1)]),
            Value::Numeric(PgNumeric::from_i64(9)),
            Value::Interval(PgInterval {
                months: 0,
                days: 1,
                micros: 0,
            }),
            Value::Text("a:1".into())
                .cast_to(&DataType::TsVector)
                .unwrap(),
            Value::TsQuery(Box::new(TsQuery::parse("a").unwrap())),
            Value::Text("POINT(1 2)".into())
                .cast_to(&DataType::GEOMETRY)
                .unwrap(),
            Value::Text("POINT(1 2)".into())
                .cast_to(&DataType::GEOGRAPHY)
                .unwrap(),
            Value::Row(Box::new(Row::record(vec![Value::Int64(1)]))),
            Value::Inet(PgInet::parse_inet("127.0.0.1").unwrap()),
            Value::NotLoaded {
                table_id: 1,
                column: 0,
            },
        ];
        for v in &samples {
            match v {
                Value::NotLoaded { .. } => continue,
                Value::Null
                | Value::Bool(_)
                | Value::Int64(_)
                | Value::Float64(_)
                | Value::Text(_)
                | Value::Bytea(_)
                | Value::Uuid(_)
                | Value::Timestamp(_)
                | Value::LocalTimestamp(_)
                | Value::Date(_)
                | Value::Time(_)
                | Value::Timetz(_)
                | Value::Jsonb(_)
                | Value::Vector(_)
                | Value::Array(_)
                | Value::Numeric(_)
                | Value::Interval(_)
                | Value::TsVector(_)
                | Value::TsQuery(_)
                | Value::Spatial(_)
                | Value::Row(_)
                | Value::Inet(_) => {
                    let mut raw = Vec::new();
                    encode_value(v, &mut raw);
                    let tag = raw[0];
                    assert_ne!(tag, MISSING_COL, "stored tag collides with MISSING_COL");
                    assert_ne!(tag, NOT_LOADED, "stored tag collides with NOT_LOADED");
                    assert!(
                        size_of_value(tag).is_some(),
                        "stored tag {tag} missing from size_of_value"
                    );
                    let mut skip_pos = 0;
                    skip_value(&raw, &mut skip_pos).unwrap();
                    assert_eq!(skip_pos, raw.len());
                    let mut dec_pos = 0;
                    assert_eq!(decode_value(&raw, &mut dec_pos).unwrap(), *v);
                    assert_eq!(dec_pos, raw.len());
                }
            }
        }
        assert!(decode_value(&[MISSING_COL], &mut 0).is_err());
        assert!(decode_value(&[NOT_LOADED], &mut 0).is_err());
        assert!(skip_value(&[MISSING_COL], &mut 0).is_err());
        assert!(skip_value(&[NOT_LOADED], &mut 0).is_err());
    }

    #[test]
    fn text_sort_prefix_bounds_match_starts_with_for_all_utf8_boundaries() {
        let prefixes = [
            "",
            "User500",
            "\x7F",
            "a\x7F",
            "ß",
            "ÿ",
            "\u{D7FF}",
            "\u{E000}",
            "\u{10FFFF}",
            "a\u{10FFFF}",
            "😀",
            "a\0b",
            "a\0",
        ];
        let candidates = [
            "",
            "User50",
            "User500",
            "User5000",
            "User500\0x",
            "User501",
            "\x7E",
            "\x7F",
            "\x7F!",
            "\u{80}",
            "a\x7F",
            "a\x7Fz",
            "a\u{80}",
            "ß",
            "ßz",
            "à",
            "ÿ",
            "ÿz",
            "Ā",
            "\u{D7FF}",
            "\u{D7FF}x",
            "\u{E000}",
            "\u{E000}x",
            "\u{10FFFE}",
            "\u{10FFFF}",
            "\u{10FFFF}x",
            "a\u{10FFFF}",
            "a\u{10FFFF}x",
            "b",
            "😀",
            "😀!",
            "😁",
            "a",
            "a\0",
            "a\0a",
            "a\0b",
            "a\0bc",
            "a\x01",
        ];
        let mut null_key = Vec::new();
        encode_sort_key(&[Value::Null], &mut null_key);
        for p in prefixes {
            let mut low = Vec::new();
            encode_sort_key(&[Value::Text(p.into())], &mut low);
            let mut pref = Vec::new();
            encode_text_sort_prefix(p, &mut pref);
            let high = kvist_store::next_prefix(&pref).expect("0x04 prefix always has next");
            assert!(
                high < null_key,
                "prefix {p:?} upper bound must stay before NULL"
            );
            for s in candidates {
                let mut key = Vec::new();
                encode_sort_key(&[Value::Text(s.into())], &mut key);
                let in_range = key >= low && key < high;
                assert_eq!(in_range, s.starts_with(p), "prefix={p:?} candidate={s:?}");
            }
        }
    }
}
