//! PostgreSQL Wire Protocol v3 message framing and Text/Binary value codecs.

#![deny(clippy::wildcard_enum_match_arm)]
#![deny(clippy::unreachable)]

use bytes::{BufMut, BytesMut};
use kvist_sql::clock::{PgTimeTz, time_from_pg_binary};
use kvist_sql::composite::{Row, RowType};
use kvist_sql::format::{DATE_RANGE, MIN_TIMESTAMP, infinity_of_days, infinity_of_micros};
use kvist_sql::pg_catalog::{is_enum_oid, own_item_oid};
use kvist_sql::plpgsql::{Notice, Severity};
use kvist_sql::types::{ShownType, array_dimensions, is_vector_oid, uneven_array, vector_text};
use kvist_sql::{
    ColumnInfo, DataType, ErrorFields, PgInet, PgInterval, PgNumeric, SqlError, SqlResult, Value,
};
use uuid::Uuid;

/// Microseconds between UNIX epoch (1970-01-01) and PostgreSQL epoch (2000-01-01).
const PG_EPOCH_UNIX_MICROS: i64 = 946_684_800_000_000;
/// Days between UNIX epoch (1970-01-01) and PostgreSQL epoch (2000-01-01).
const PG_EPOCH_UNIX_DAYS: i32 = 10_957;

/// A date as it is sent: days since 2000-01-01, or the same number as here for infinity.
fn pg_days(days: i32) -> i32 {
    match infinity_of_days(days) {
        Some(_) => days,
        None => days.saturating_sub(PG_EPOCH_UNIX_DAYS),
    }
}

/// A timestamp as it is sent: microseconds since 2000-01-01, or the same number as here for
/// infinity.
fn pg_micros(us: i64) -> i64 {
    match infinity_of_micros(us) {
        Some(_) => us,
        None => us.saturating_sub(PG_EPOCH_UNIX_MICROS),
    }
}

/// Ultra-fast ASCII integer parser for wire parameters (avoids UTF-8 scan + generic `str::parse`).
#[inline]
pub fn parse_i64_fast(bytes: &[u8]) -> Option<i64> {
    if bytes.is_empty() {
        return None;
    }
    let (neg, digits) = if bytes[0] == b'-' {
        (true, &bytes[1..])
    } else if bytes[0] == b'+' {
        (false, &bytes[1..])
    } else {
        (false, bytes)
    };
    if digits.is_empty() || digits.len() > 18 {
        // Fall back to std parse for near-i64::MIN/MAX overflow edge cases or empty
        return std::str::from_utf8(bytes).ok()?.trim().parse::<i64>().ok();
    }
    let mut acc: i64 = 0;
    for &b in digits {
        if !b.is_ascii_digit() {
            return std::str::from_utf8(bytes).ok()?.trim().parse::<i64>().ok();
        }
        acc = acc * 10 + (b - b'0') as i64;
    }
    Some(if neg { -acc } else { acc })
}

const OID_OF_JSON: i32 = 114;
/// Types with a smaller OID come with PostgreSQL. Others are enums and the like, sent as text.
const FIRST_OTHER_OID: i32 = 10_000;

/// The newest protocol, 3.0, the way a startup packet has it.
pub const NEWEST_PROTOCOL: u32 = 3 << 16;

/// Any 3.x will do: a client that asks for a newer one is told to use `NEWEST_PROTOCOL`.
pub fn is_supported_protocol(version: u32) -> bool {
    version >> 16 == NEWEST_PROTOCOL >> 16
}

/// What to answer (`0A000`) if it is not.
pub fn unsupported_protocol(version: u32) -> String {
    let (major, minor) = (version >> 16, version & 0xffff);
    format!("unsupported frontend protocol {major}.{minor}: server supports 3.0 to 3.0")
}

/// Limits of PostgreSQL.
const MAX_ARRAY_DIMENSIONS: i32 = 6;
const MAX_ARRAY_ITEMS: usize = 134_217_727;

/// Are binary values of this type just their text?
fn is_text_in_binary(oid: i32) -> bool {
    // unknown (0 or 705), "char", name, text, xml, bpchar, varchar
    matches!(oid, 0 | 18 | 19 | 25 | 142 | 705 | 1042 | 1043)
        || !(0..FIRST_OTHER_OID).contains(&oid)
}

fn pg_error(code: &'static str, message: impl Into<String>) -> SqlError {
    SqlError::Pg {
        code,
        message: message.into(),
    }
}

/// Reads the parts of a binary value.
struct Parts<'a>(&'a [u8]);

impl<'a> Parts<'a> {
    fn bytes(&mut self, len: usize) -> SqlResult<&'a [u8]> {
        let (bytes, rest) = (self.0.split_at_checked(len))
            .ok_or_else(|| pg_error("08P01", "insufficient data left in message"))?;
        self.0 = rest;
        Ok(bytes)
    }

    fn u16(&mut self) -> SqlResult<u16> {
        fixed(self.bytes(2)?).map(u16::from_be_bytes)
    }

    fn i32(&mut self) -> SqlResult<i32> {
        fixed(self.bytes(4)?).map(i32::from_be_bytes)
    }

    /// A part that comes after its length. `None` is NULL.
    fn item(&mut self) -> SqlResult<Option<&'a [u8]>> {
        match self.i32()? {
            -1 => Ok(None),
            len => {
                let len = usize::try_from(len).map_err(|_| bad_binary("invalid item length"))?;
                self.bytes(len).map(Some)
            }
        }
    }

    fn end(&self) -> SqlResult<()> {
        match self.0 {
            [] => Ok(()),
            _ => Err(bad_binary("incorrect binary data format in bind parameter")),
        }
    }
}

fn bad_binary(message: impl Into<String>) -> SqlError {
    pg_error("22P03", message)
}

/// Text from a client. PostgreSQL has no strings with NUL bytes.
pub fn utf8(bytes: &[u8]) -> SqlResult<&str> {
    let invalid = |at: usize| SqlError::Pg {
        code: "22021",
        message: format!("invalid byte sequence for encoding \"UTF8\" at byte {at}"),
    };
    if let Some(at) = bytes.iter().position(|&b| b == 0) {
        return Err(invalid(at));
    }
    std::str::from_utf8(bytes).map_err(|e| invalid(e.valid_up_to()))
}

/// A binary value that always has the same length.
fn fixed<const N: usize>(bytes: &[u8]) -> SqlResult<[u8; N]> {
    bytes.try_into().map_err(|_| match bytes.len() < N {
        true => pg_error("08P01", "insufficient data left in message"),
        false => bad_binary("incorrect binary data format in bind parameter"),
    })
}

/// Decode a PostgreSQL wire parameter (format 0 = text, format 1 = binary) into a `Value`.
pub fn decode_param(raw: Option<&[u8]>, format: i16, oid: i32) -> SqlResult<Value> {
    let Some(bytes) = raw else {
        return Ok(Value::Null);
    };
    let dt = DataType::from_pg_oid(oid);
    if format != 0 {
        return decode_binary(bytes, oid, &dt);
    }
    // Zero-allocation fast path for integers.
    if matches!(dt, DataType::Int2 | DataType::Int4 | DataType::Int8)
        && let Some(n) = parse_i64_fast(bytes)
    {
        return Value::Int64(n).cast_to(&dt);
    }
    Value::Text(utf8(bytes)?.to_string()).into_type(&dt)
}

/// Decode a binary value of type `dt`. `oid` is how the client calls the type, and tells apart
/// those that are the same here, like `json` and `jsonb`.
pub fn decode_binary(bytes: &[u8], oid: i32, dt: &DataType) -> SqlResult<Value> {
    if *dt == DataType::Text && !is_text_in_binary(oid) {
        return Err(SqlError::feature_not_supported(format!(
            "binary parameters of the type with OID {oid}; send them as text"
        )));
    }

    match dt {
        DataType::Bool => Ok(Value::Bool(fixed::<1>(bytes)?[0] != 0)),
        DataType::Int2 => Ok(Value::Int64(i16::from_be_bytes(fixed(bytes)?).into())),
        DataType::Int4 => Ok(Value::Int64(i32::from_be_bytes(fixed(bytes)?).into())),
        DataType::Int8 => Ok(Value::Int64(i64::from_be_bytes(fixed(bytes)?))),
        DataType::Oid => Ok(Value::Int64(u32::from_be_bytes(fixed(bytes)?).into())),
        DataType::Float4 => {
            Value::Float64(f32::from_be_bytes(fixed(bytes)?).into()).cast_to(&DataType::Float4)
        }
        DataType::Float8 => Ok(Value::Float64(f64::from_be_bytes(fixed(bytes)?))),
        DataType::Numeric => decode_numeric(bytes).map(Value::Numeric),
        DataType::Interval => PgInterval::from_pg_binary(&fixed::<16>(bytes)?).map(Value::Interval),
        DataType::Time => time_from_pg_binary(fixed(bytes)?).map(Value::Time),
        DataType::Timetz => PgTimeTz::from_pg_binary(fixed(bytes)?).map(Value::Timetz),
        DataType::Bytea => Ok(Value::Bytea(bytes.to_vec())),
        DataType::Uuid => Ok(Value::Uuid(Uuid::from_bytes(fixed(bytes)?))),
        DataType::Inet => PgInet::from_pg_binary(bytes, false).map(Value::Inet),
        DataType::Cidr => PgInet::from_pg_binary(bytes, true).map(Value::Inet),
        DataType::Date => match i32::from_be_bytes(fixed(bytes)?) {
            infinite @ (i32::MAX | i32::MIN) => Ok(Value::Date(infinite)),
            days => (days.checked_add(PG_EPOCH_UNIX_DAYS))
                .filter(|&days| DATE_RANGE.contains(&days.into()))
                .map(Value::Date)
                .ok_or_else(|| SqlError::datetime_range("date out of range")),
        },
        DataType::Timestamp | DataType::Timestamptz => {
            let us = match i64::from_be_bytes(fixed(bytes)?) {
                infinite @ (i64::MAX | i64::MIN) => infinite,
                us => (us.checked_add(PG_EPOCH_UNIX_MICROS))
                    .filter(|us| (MIN_TIMESTAMP..i64::MAX).contains(us))
                    .ok_or_else(|| SqlError::datetime_range("timestamp out of range"))?,
            };
            Ok(if matches!(dt, DataType::Timestamp) {
                Value::LocalTimestamp(us)
            } else {
                Value::Timestamp(us)
            })
        }
        DataType::Jsonb => {
            let mut parts = Parts(bytes);
            if oid != OID_OF_JSON {
                let version = parts.bytes(1)?[0];
                if version != 1 {
                    let message = format!("unsupported jsonb version number {version}");
                    return Err(bad_binary(message));
                }
            }
            // The same checks as for text.
            Value::Text(utf8(parts.0)?.to_string()).cast_to(&DataType::Jsonb)
        }
        DataType::Array(inner) => decode_pg_binary_array(bytes, inner),
        DataType::Composite(ty) => decode_pg_binary_composite(bytes, ty),
        DataType::Spatial(_) => Value::Bytea(bytes.to_vec()).cast_to(dt),
        DataType::TsVector | DataType::TsQuery => Err(SqlError::feature_not_supported(format!(
            "binary {} parameters; send them as text",
            dt.pg_name()
        ))),
        DataType::Text | DataType::Shown(_) | DataType::Vector(_) => {
            utf8(bytes).map(|s| Value::Text(s.into()))
        }
    }
}

/// Encode a `Value` as `col_type` (format 0 = text, 1 = binary). `None` is NULL. Fails if the value
/// does not fit the type that the client was told.
pub fn encode_field(val: &Value, col_type: &DataType, format: i16) -> SqlResult<Option<Vec<u8>>> {
    if val.is_null() {
        return Ok(None);
    }
    if format == 0 {
        return Ok(Some(val.to_column_text(col_type).into_bytes()));
    }
    let mismatch = || {
        SqlError::invalid_value(format!(
            "cannot binary-encode value of type {:?} as {:?}",
            val.data_type(),
            col_type
        ))
    };
    match col_type {
        DataType::Bool => {
            let b = val.as_bool()?.ok_or_else(mismatch)?;
            Ok(Some(vec![if b { 1 } else { 0 }]))
        }
        DataType::Int2 => {
            let i = val.as_i64()?.ok_or_else(mismatch)?;
            let i16v = i16::try_from(i).map_err(|_| SqlError::out_of_range("smallint"))?;
            Ok(Some(i16v.to_be_bytes().to_vec()))
        }
        DataType::Int4 => {
            let i = val.as_i64()?.ok_or_else(mismatch)?;
            let i32v = i32::try_from(i).map_err(|_| SqlError::out_of_range("integer"))?;
            Ok(Some(i32v.to_be_bytes().to_vec()))
        }
        DataType::Int8 => {
            let i = val.as_i64()?.ok_or_else(mismatch)?;
            Ok(Some(i.to_be_bytes().to_vec()))
        }
        DataType::Oid => {
            let i = val.as_i64()?.ok_or_else(mismatch)?;
            let oid = u32::try_from(i).map_err(|_| SqlError::out_of_range("OID"))?;
            Ok(Some(oid.to_be_bytes().to_vec()))
        }
        DataType::Float4 => {
            let f = val.as_f64()?.ok_or_else(mismatch)? as f32;
            Ok(Some(f.to_be_bytes().to_vec()))
        }
        DataType::Float8 => {
            let f = val.as_f64()?.ok_or_else(mismatch)?;
            Ok(Some(f.to_be_bytes().to_vec()))
        }
        DataType::Numeric => {
            if let Value::Numeric(n) = val {
                Ok(Some(n.to_pg_binary()))
            } else {
                Ok(Some(val.as_numeric()?.ok_or_else(mismatch)?.to_pg_binary()))
            }
        }
        DataType::Interval => {
            if let Value::Interval(iv) = val {
                Ok(Some(iv.to_pg_binary().to_vec()))
            } else {
                Ok(Some(
                    val.as_interval()?
                        .ok_or_else(mismatch)?
                        .to_pg_binary()
                        .to_vec(),
                ))
            }
        }
        DataType::Time => {
            let Value::Time(us) = val.cast_to(col_type)? else {
                return Err(mismatch());
            };
            Ok(Some(us.to_be_bytes().to_vec()))
        }
        DataType::Timetz => {
            let Value::Timetz(t) = val.cast_to(col_type)? else {
                return Err(mismatch());
            };
            Ok(Some(t.to_pg_binary().to_vec()))
        }
        DataType::Bytea => {
            if let Value::Bytea(b) = val {
                Ok(Some(b.clone()))
            } else {
                Ok(Some(val.to_pg_text().into_bytes()))
            }
        }
        DataType::Uuid => {
            if let Value::Uuid(u) = val {
                Ok(Some(u.as_bytes().to_vec()))
            } else {
                let u = Uuid::parse_str(&val.to_pg_text()).map_err(|_| mismatch())?;
                Ok(Some(u.as_bytes().to_vec()))
            }
        }
        DataType::Inet | DataType::Cidr => {
            let Value::Inet(net) = val.cast_to(col_type)? else {
                return Err(mismatch());
            };
            Ok(Some(net.to_pg_binary()))
        }
        DataType::Date => {
            let d = if let Value::Date(d) = val {
                *d
            } else {
                let Value::Date(d) = val.cast_to(&DataType::Date)? else {
                    return Err(mismatch());
                };
                d
            };
            Ok(Some(pg_days(d).to_be_bytes().to_vec()))
        }
        DataType::Timestamp | DataType::Timestamptz => {
            let us = val.as_timestamp_us().ok_or_else(mismatch)?;
            let us = pg_micros(us);
            Ok(Some(us.to_be_bytes().to_vec()))
        }
        DataType::Jsonb => {
            let s = val.to_pg_text();
            let mut out = Vec::with_capacity(1 + s.len());
            out.push(1u8);
            out.extend_from_slice(s.as_bytes());
            Ok(Some(out))
        }
        DataType::Array(inner) => {
            let Value::Array(items) = val else {
                return Err(mismatch());
            };
            Ok(Some(encode_pg_binary_array(items, inner)?))
        }
        DataType::TsVector => {
            let Value::TsVector(v) = val.cast_to(col_type)? else {
                return Err(mismatch());
            };
            Ok(Some(v.encode_wire()))
        }
        DataType::TsQuery => {
            let Value::TsQuery(q) = val.cast_to(col_type)? else {
                return Err(mismatch());
            };
            Ok(Some(q.encode_wire()))
        }
        DataType::Spatial(_) => {
            let Value::Spatial(s) = val.cast_to(col_type)? else {
                return Err(mismatch());
            };
            Ok(Some(s.to_ewkb()))
        }
        DataType::Composite(ty) => {
            if let Value::Row(row) = val {
                Ok(Some(encode_pg_binary_composite(row, ty)?))
            } else {
                let Value::Row(row) = val.cast_to(col_type)? else {
                    return Err(mismatch());
                };
                Ok(Some(encode_pg_binary_composite(&row, ty)?))
            }
        }
        DataType::Text | DataType::Shown(_) | DataType::Vector(_) => {
            Ok(Some(val.to_pg_text().into_bytes()))
        }
    }
}

/// PostgreSQL binary format for composite / record values (`record_send`).
fn encode_pg_binary_composite(row: &Row, ty: &RowType) -> SqlResult<Vec<u8>> {
    let fields = match ty.is_record() {
        true => row.row_type().fields(),
        false => ty.fields(),
    };
    let values = row.values();
    let mut out = Vec::with_capacity(4 + values.len() * 12);
    out.extend_from_slice(&(values.len() as i32).to_be_bytes());
    for (i, v) in values.iter().enumerate() {
        let field_ty = fields
            .get(i)
            .map_or_else(|| v.data_type(), |f| f.data_type.clone());
        out.extend_from_slice(&field_ty.pg_oid().to_be_bytes());
        match encode_field(v, &field_ty, 1)? {
            None => out.extend_from_slice(&(-1i32).to_be_bytes()),
            Some(bytes) => {
                out.extend_from_slice(&(bytes.len() as i32).to_be_bytes());
                out.extend_from_slice(&bytes);
            }
        }
    }
    Ok(out)
}

/// The opposite (`record_recv`).
fn decode_pg_binary_composite(bytes: &[u8], ty: &RowType) -> SqlResult<Value> {
    if ty.is_record() {
        let message = "input of anonymous composite types is not implemented";
        return Err(SqlError::feature_not_supported(message));
    }
    let fields = ty.fields();
    let mut parts = Parts(bytes);
    let count = parts.i32()?;
    if usize::try_from(count).ok() != Some(fields.len()) {
        let message = format!(
            "wrong number of columns: {count}, expected {}",
            fields.len()
        );
        return Err(pg_error("42804", message));
    }
    let mut values = Vec::with_capacity(fields.len());
    for (i, field) in fields.iter().enumerate() {
        let oid = parts.i32()?;
        if !is_oid_of(oid, &field.data_type) {
            let message = format!(
                "binary data has type {oid} instead of expected {} ({}) in record column {}",
                field.data_type.pg_oid(),
                field.data_type.pg_display_name(),
                i + 1
            );
            return Err(pg_error("42804", message));
        }
        values.push(match parts.item()? {
            Some(bytes) => decode_binary(bytes, oid, &field.data_type)?,
            None => Value::Null,
        });
    }
    parts.end()?;
    // Checks the fields for what their types do not say, like the labels of an enum.
    Value::from(Row::record(values)).cast_to(&DataType::Composite(ty.clone()))
}

/// Can a client send a value of type `dt` as one with this OID?
fn is_oid_of(oid: i32, dt: &DataType) -> bool {
    let is_text = |dt: &DataType| matches!(dt, DataType::Text | DataType::Vector(_));
    match dt {
        DataType::Text | DataType::Vector(_) => oid != 0 && is_text_in_binary(oid),
        // Their OIDs are not known without the catalog.
        DataType::Composite(_) => oid == dt.pg_oid(),
        DataType::Array(item) if item.composite().is_some() => oid == dt.pg_oid(),
        DataType::Array(item) if is_text(item) => {
            let given = DataType::from_pg_oid(oid);
            oid >= FIRST_OTHER_OID || given == DataType::Array(Box::new(DataType::Text))
        }
        DataType::Array(_)
        | DataType::Bool
        | DataType::Int2
        | DataType::Int4
        | DataType::Int8
        | DataType::Float4
        | DataType::Float8
        | DataType::Numeric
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
        | DataType::Shown(_) => DataType::from_pg_oid(oid) == dt.without_spatial_modifiers(),
    }
}

fn decode_numeric(bytes: &[u8]) -> SqlResult<PgNumeric> {
    let mut parts = Parts(bytes);
    let digits = usize::from(parts.u16()?);
    let (_weight, sign, scale) = (parts.u16()?, parts.u16()?, parts.u16()?);
    if !matches!(sign, 0 | 0x4000 | 0xC000 | 0xD000 | 0xF000) {
        return Err(bad_binary("invalid sign in external \"numeric\" value"));
    }
    if scale > kvist_sql::numeric::MAX_DSCALE {
        return Err(bad_binary("invalid scale in external \"numeric\" value"));
    }
    for _ in 0..digits {
        if parts.u16()? >= 10_000 {
            return Err(bad_binary("invalid digit in external \"numeric\" value"));
        }
    }
    parts.end()?;
    let n = PgNumeric::from_pg_binary(bytes)?;
    // Digits after the scale would not be shown, but still count.
    Ok(match n.is_finite() {
        true => n.trunc(scale.into())?,
        false => n,
    })
}

fn decode_pg_binary_array(bytes: &[u8], inner: &DataType) -> SqlResult<Value> {
    let mut parts = Parts(bytes);
    let (ndim, flags, item_oid) = (parts.i32()?, parts.i32()?, parts.i32()?);
    if ndim < 0 {
        return Err(bad_binary(format!("invalid number of dimensions: {ndim}")));
    }
    if ndim > MAX_ARRAY_DIMENSIONS {
        let message = format!(
            "number of array dimensions ({ndim}) exceeds the maximum allowed \
             ({MAX_ARRAY_DIMENSIONS})"
        );
        return Err(pg_error("54000", message));
    }
    if !matches!(flags, 0 | 1) {
        return Err(bad_binary("invalid array flags"));
    }
    // Dimensions are in the header, so no item is an array.
    if matches!(DataType::from_pg_oid(item_oid), DataType::Array(_)) {
        return Err(pg_error(
            "42804",
            "binary data has array element type that is an array",
        ));
    }
    if !is_oid_of(item_oid, inner) {
        let message = format!(
            "binary data has array element type {item_oid} instead of expected {} ({})",
            inner.pg_oid(),
            inner.pg_display_name()
        );
        return Err(pg_error("42804", message));
    }
    let mut dims = Vec::with_capacity(ndim as usize);
    let mut total = 1usize;
    for _ in 0..ndim {
        let (len, _lower_bound) = (parts.i32()?, parts.i32()?);
        let len = usize::try_from(len).ok();
        let product = len.and_then(|len| total.checked_mul(len));
        let (Some(len), Some(product)) = (len, product.filter(|&n| n <= MAX_ARRAY_ITEMS)) else {
            let message = format!("array size exceeds the maximum allowed ({MAX_ARRAY_ITEMS})");
            return Err(pg_error("54000", message));
        };
        dims.push(len);
        total = product;
    }
    if ndim == 0 {
        total = 0;
    }
    // Every item takes at least the four bytes of its length.
    let mut items = Vec::with_capacity(total.min(parts.0.len() / 4));
    for _ in 0..total {
        items.push(match parts.item()? {
            Some(bytes) => decode_binary(bytes, item_oid, inner)?,
            None => Value::Null,
        });
    }
    parts.end()?;
    // Rows of the last dimension first, then what contains them.
    for &len in dims.iter().skip(1).rev() {
        let mut rest = items.into_iter();
        items = std::iter::from_fn(|| {
            let row: Vec<Value> = rest.by_ref().take(len).collect();
            (!row.is_empty()).then_some(Value::Array(row))
        })
        .collect();
    }
    Ok(Value::Array(items))
}

/// Fails unless every row of a multi-dimensional array has the same length.
fn encode_pg_binary_array(items: &[Value], inner: &DataType) -> SqlResult<Vec<u8>> {
    let dims = array_dimensions(items).ok_or_else(uneven_array)?;
    let mut elements: Vec<&Value> = if dims.is_empty() {
        Vec::new()
    } else {
        items.iter().collect()
    };
    for _ in 1..dims.len() {
        elements = (elements.into_iter())
            .flat_map(|v| {
                if let Value::Array(row) = v {
                    row.as_slice()
                } else {
                    std::slice::from_ref(v)
                }
            })
            .collect();
    }
    let mut out = Vec::with_capacity(20 + elements.len() * 8);
    let mut put = |n: i32| out.extend_from_slice(&n.to_be_bytes());
    put(dims.len() as i32);
    put(i32::from(elements.iter().any(|v| v.is_null())));
    put(inner.pg_oid());
    for len in dims {
        put(len as i32);
        put(1); // lower bound
    }
    for it in elements {
        match encode_field(it, inner, 1)? {
            None => out.extend_from_slice(&(-1i32).to_be_bytes()),
            Some(eb) => {
                out.extend_from_slice(&(eb.len() as i32).to_be_bytes());
                out.extend_from_slice(&eb);
            }
        }
    }
    Ok(out)
}

// ============================================================================
// PG Wire v3 Backend Message Writers
// ============================================================================

fn write_framed(buf: &mut BytesMut, tag: u8, payload: &[u8]) {
    buf.put_u8(tag);
    buf.put_i32((4 + payload.len()) as i32);
    buf.extend_from_slice(payload);
}

pub fn write_auth_ok(buf: &mut BytesMut) {
    write_framed(buf, b'R', &0i32.to_be_bytes());
}

pub fn write_parameter_status(buf: &mut BytesMut, key: &str, val: &str) {
    let mut p = Vec::with_capacity(key.len() + val.len() + 2);
    p.extend_from_slice(key.as_bytes());
    p.push(0);
    p.extend_from_slice(val.as_bytes());
    p.push(0);
    write_framed(buf, b'S', &p);
}

pub fn write_backend_key_data(buf: &mut BytesMut, pid: i32, secret: i32) {
    let mut p = [0u8; 8];
    p[0..4].copy_from_slice(&pid.to_be_bytes());
    p[4..8].copy_from_slice(&secret.to_be_bytes());
    write_framed(buf, b'K', &p);
}

pub fn write_ready_for_query(buf: &mut BytesMut, status: u8) {
    write_framed(buf, b'Z', &[status]);
}

pub fn write_parse_complete(buf: &mut BytesMut) {
    write_framed(buf, b'1', &[]);
}

pub fn write_bind_complete(buf: &mut BytesMut) {
    write_framed(buf, b'2', &[]);
}

pub fn write_close_complete(buf: &mut BytesMut) {
    write_framed(buf, b'3', &[]);
}

pub fn write_no_data(buf: &mut BytesMut) {
    write_framed(buf, b'n', &[]);
}

pub fn write_portal_suspended(buf: &mut BytesMut) {
    write_framed(buf, b's', &[]);
}

/// The newest version, and the options that the server does not know.
pub fn write_negotiate_protocol_version(buf: &mut BytesMut, unknown: &[String]) {
    // Not only the minor version, as the documentation says: this is what PostgreSQL sends and
    // what libpq expects.
    let mut p = NEWEST_PROTOCOL.to_be_bytes().to_vec();
    p.extend_from_slice(&(unknown.len() as i32).to_be_bytes());
    for name in unknown {
        p.extend_from_slice(name.as_bytes());
        p.push(0);
    }
    write_framed(buf, b'v', &p);
}

pub fn write_empty_query(buf: &mut BytesMut) {
    write_framed(buf, b'I', &[]);
}

#[inline]
pub fn write_command_complete(buf: &mut BytesMut, tag: &str) {
    buf.put_u8(b'C');
    buf.put_i32((4 + tag.len() + 1) as i32);
    buf.extend_from_slice(tag.as_bytes());
    buf.put_u8(0);
}

pub fn write_parameter_description(buf: &mut BytesMut, oids: &[i32]) {
    let mut p = Vec::with_capacity(2 + oids.len() * 4);
    p.extend_from_slice(&(oids.len() as u16).to_be_bytes());
    for &oid in oids {
        p.extend_from_slice(&oid.to_be_bytes());
    }
    write_framed(buf, b't', &p);
}

/// `typlen` of an enum, `varchar`, `void`, `int2vector`, `oidvector`, or an array of one.
fn own_type_size(oid: i32) -> i16 {
    match is_enum_oid(oid.into()) || oid == ShownType::VOID.oid {
        true => 4,
        false => -1,
    }
}

pub fn write_row_description(buf: &mut BytesMut, cols: &[ColumnInfo], formats: &[i16]) {
    let mut p = Vec::with_capacity(2 + cols.len() * 28);
    p.extend_from_slice(&(cols.len() as i16).to_be_bytes());
    for (i, c) in cols.iter().enumerate() {
        let fmt = if formats.len() == 1 {
            formats[0]
        } else {
            *formats.get(i).unwrap_or(&0)
        };
        p.extend_from_slice(c.name.as_bytes());
        p.push(0);
        p.extend_from_slice(&0i32.to_be_bytes()); // table OID
        p.extend_from_slice(&0i16.to_be_bytes()); // attr num
        let (oid, size) = match c.own_oid {
            Some(oid) => (oid, own_type_size(oid)),
            None => (c.data_type.pg_oid(), c.data_type.pg_type_size()),
        };
        p.extend_from_slice(&oid.to_be_bytes());
        p.extend_from_slice(&size.to_be_bytes());
        p.extend_from_slice(&(-1i32).to_be_bytes()); // type modifier
        p.extend_from_slice(&fmt.to_be_bytes());
    }
    write_framed(buf, b'T', &p);
}

/// Ultra-tight zero-alloc `DataRow` writer for single-column point lookups (`pgbench -S` hot path!).
#[inline]
#[allow(clippy::wildcard_enum_match_arm)] // Fast-path specialization; all other cases delegate to `write_data_row` -> `encode_field`.
pub fn write_single_col_data_row(
    buf: &mut BytesMut,
    val: &Value,
    dt: &DataType,
    fmt: i16,
) -> SqlResult<()> {
    match (val, dt, fmt) {
        (Value::Null, _, _) => {
            buf.put_u8(b'D');
            buf.put_i32(4 + 2 + 4);
            buf.put_i16(1);
            buf.put_i32(-1);
        }
        (Value::Int64(n), DataType::Int4, 1) => {
            let n = i32::try_from(*n).map_err(|_| SqlError::out_of_range("integer"))?;
            buf.put_u8(b'D');
            buf.put_i32(4 + 2 + 4 + 4);
            buf.put_i16(1);
            buf.put_i32(4);
            buf.put_i32(n);
        }
        (Value::Int64(n), DataType::Int8, 1) => {
            buf.put_u8(b'D');
            buf.put_i32(4 + 2 + 4 + 8);
            buf.put_i16(1);
            buf.put_i32(8);
            buf.put_i64(*n);
        }
        (Value::Int64(n), _, 0) => {
            let mut tmp = [0u8; 24];
            let s = format_i64_stack(*n, &mut tmp);
            buf.put_u8(b'D');
            buf.put_i32((4 + 2 + 4 + s.len()) as i32);
            buf.put_i16(1);
            buf.put_i32(s.len() as i32);
            buf.extend_from_slice(s);
        }
        _ => {
            let cols = [ColumnInfo {
                name: String::new(),
                data_type: dt.clone(),
                own_oid: None,
            }];
            write_data_row(buf, std::slice::from_ref(val), &cols, &[fmt])?;
        }
    }
    Ok(())
}

#[inline]
fn format_i64_stack(n: i64, buf: &mut [u8; 24]) -> &[u8] {
    if n == 0 {
        buf[23] = b'0';
        return &buf[23..24];
    }
    let neg = n < 0;
    let mut u = if neg {
        n.wrapping_neg() as u64
    } else {
        n as u64
    };
    let mut pos = 24;
    while u > 0 {
        pos -= 1;
        buf[pos] = b'0' + (u % 10) as u8;
        u /= 10;
    }
    if neg {
        pos -= 1;
        buf[pos] = b'-';
    }
    &buf[pos..24]
}

/// Leaves `buf` as it was if a value cannot be encoded as the described column type.
#[allow(clippy::wildcard_enum_match_arm)] // Fast-path specialization; all other cases delegate to `encode_field`.
pub fn write_data_row(
    buf: &mut BytesMut,
    row: &[Value],
    cols: &[ColumnInfo],
    formats: &[i16],
) -> SqlResult<()> {
    let start = buf.len();
    buf.put_u8(b'D');
    buf.put_i32(0); // length placeholder
    buf.put_i16(row.len() as i16);
    for (i, val) in row.iter().enumerate() {
        let fmt = if formats.is_empty() {
            0
        } else if formats.len() == 1 {
            formats[0]
        } else {
            *formats.get(i).unwrap_or(&0)
        };
        let dt = cols.get(i).map(|c| &c.data_type).unwrap_or(&DataType::Text);
        let own_oid = cols.get(i).and_then(|c| c.own_oid);
        match (val, dt, fmt) {
            (Value::Null, _, _) => buf.put_i32(-1),
            (Value::Int64(n), DataType::Int4, 1) => {
                let Ok(v) = i32::try_from(*n) else {
                    buf.truncate(start);
                    return Err(SqlError::out_of_range("integer"));
                };
                buf.put_i32(4);
                buf.put_i32(v);
            }
            (Value::Int64(n), DataType::Int8, 1) => {
                buf.put_i32(8);
                buf.put_i64(*n);
            }
            (Value::Int64(n), _, 0) => {
                let mut tmp = [0u8; 24];
                let s = format_i64_stack(*n, &mut tmp);
                buf.put_i32(s.len() as i32);
                buf.extend_from_slice(s);
            }
            (Value::Text(s), DataType::Text, _) | (Value::Text(s), _, 0) => {
                let b = s.as_bytes();
                buf.put_i32(b.len() as i32);
                buf.extend_from_slice(b);
            }
            (Value::Array(items), _, 0) if own_oid.is_some_and(is_vector_oid) => {
                let text = vector_text(items);
                buf.put_i32(text.len() as i32);
                buf.extend_from_slice(text.as_bytes());
            }
            _ => match encode_field(val, dt, fmt) {
                Ok(None) => buf.put_i32(-1),
                Ok(Some(mut bytes)) => {
                    let array = own_oid.filter(|_| fmt == 1);
                    if array.is_some_and(is_vector_oid)
                        && let Some(first) = bytes.get_mut(16..20)
                    {
                        first.fill(0); // lower bound
                    }
                    if let Some(item) = array.and_then(|oid| own_item_oid(oid.into()))
                        && let Some(oid) = bytes.get_mut(8..12)
                    {
                        oid.copy_from_slice(&(item as i32).to_be_bytes());
                    }
                    buf.put_i32(bytes.len() as i32);
                    buf.extend_from_slice(&bytes);
                }
                Err(e) => {
                    buf.truncate(start);
                    return Err(e);
                }
            },
        }
    }
    let len = (buf.len() - start - 1) as u32;
    buf[start + 1..start + 5].copy_from_slice(&len.to_be_bytes());
    Ok(())
}

pub fn write_copy_in_response(buf: &mut BytesMut, num_cols: usize) {
    write_copy_response(buf, b'G', num_cols);
}

pub fn write_copy_out_response(buf: &mut BytesMut, num_cols: usize) {
    write_copy_response(buf, b'H', num_cols);
}

pub fn write_copy_data(buf: &mut BytesMut, line: &[u8]) {
    write_framed(buf, b'd', line);
}

pub fn write_copy_done(buf: &mut BytesMut) {
    write_framed(buf, b'c', &[]);
}

fn write_copy_response(buf: &mut BytesMut, kind: u8, num_cols: usize) {
    let mut p = Vec::with_capacity(3 + num_cols * 2);
    p.push(0u8); // text format
    p.extend_from_slice(&(num_cols as i16).to_be_bytes());
    for _ in 0..num_cols {
        p.extend_from_slice(&0i16.to_be_bytes());
    }
    write_framed(buf, kind, &p);
}

/// PostgreSQL Wire Protocol v3 `NotificationResponse` (`'A'`) for `LISTEN`/`NOTIFY`
/// and automatic reactive CoW commit notifications!
pub fn write_notification_response(buf: &mut BytesMut, pid: i32, channel: &str, payload: &str) {
    buf.put_u8(b'A');
    buf.put_i32((4 + 4 + channel.len() + 1 + payload.len() + 1) as i32);
    buf.put_i32(pid);
    buf.extend_from_slice(channel.as_bytes());
    buf.put_u8(0);
    buf.extend_from_slice(payload.as_bytes());
    buf.put_u8(0);
}

pub fn write_error_response(buf: &mut BytesMut, sqlstate: &str, message: &str) {
    write_severity_error_response(buf, "ERROR", sqlstate, message, None);
}

pub fn write_fatal_error_response(buf: &mut BytesMut, sqlstate: &str, message: &str) {
    write_severity_error_response(buf, "FATAL", sqlstate, message, None);
}

/// An `ErrorResponse` with everything that is known about `error`.
pub fn write_sql_error(buf: &mut BytesMut, error: &SqlError) {
    write_error_with_fields(buf, "ERROR", error);
}

/// The same for an error that ends the connection.
pub fn write_fatal_sql_error(buf: &mut BytesMut, error: &SqlError) {
    write_error_with_fields(buf, "FATAL", error);
}

fn write_error_with_fields(buf: &mut BytesMut, severity: &str, error: &SqlError) {
    let message = error.to_string();
    write_severity_error_response(buf, severity, error.sqlstate(), &message, error.fields());
}

/// A `NoticeResponse`, for `RAISE NOTICE` and the like.
pub fn write_notice(buf: &mut BytesMut, notice: &Notice) {
    let severity = match notice.severity {
        Severity::Debug => "DEBUG",
        Severity::Log => "LOG",
        Severity::Info => "INFO",
        Severity::Notice => "NOTICE",
        Severity::Warning | Severity::Exception => "WARNING",
    };
    let fields = Some(&notice.fields);
    write_fields(buf, b'N', severity, notice.code, &notice.message, fields);
}

fn write_severity_error_response(
    buf: &mut BytesMut,
    severity: &str,
    sqlstate: &str,
    message: &str,
    fields: Option<&ErrorFields>,
) {
    write_fields(buf, b'E', severity, sqlstate, message, fields);
}

fn write_fields(
    buf: &mut BytesMut,
    response: u8,
    severity: &str,
    sqlstate: &str,
    message: &str,
    fields: Option<&ErrorFields>,
) {
    let mut p = Vec::with_capacity(32 + message.len());
    let mut field = |kind: u8, value: &str| {
        p.push(kind);
        // A zero byte would end the field, and the client would lose track of the rest.
        p.extend(value.bytes().filter(|&b| b != 0));
        p.push(0);
    };
    field(b'S', severity);
    field(b'V', severity);
    field(b'C', sqlstate);
    field(b'M', message);
    if let Some(f) = fields {
        for (kind, value) in [
            (b'D', &f.detail),
            (b'H', &f.hint),
            (b's', &f.schema),
            (b't', &f.table),
            (b'c', &f.column),
            (b'n', &f.constraint),
            (b'W', &f.context),
        ] {
            if let Some(value) = value {
                field(kind, value);
            }
        }
        if let Some(routine) = f.routine {
            field(b'R', routine);
        }
    }
    p.push(0); // terminator
    write_framed(buf, response, &p);
}

#[cfg(test)]
mod tests {
    use super::*;

    /// Items that are arrays themselves used to overflow the stack.
    #[test]
    fn items_of_binary_arrays_are_not_arrays() {
        let mut raw = Vec::new();
        for level in (0..100_000).rev() {
            for n in [1, 0, 1007, 1, 1, 12 + 24 * level] {
                raw.extend(i32::to_be_bytes(n));
            }
        }
        raw.extend([0; 12]);
        let err = decode_param(Some(&raw), 1, 1007).unwrap_err();
        assert_eq!(err.sqlstate(), "42804");
    }

    #[test]
    fn binary_numbers_have_a_limited_scale() {
        let decode = |scale: u16| {
            let header = [1u16, 0, 0, scale, 5];
            let raw: Vec<u8> = header.iter().flat_map(|n| n.to_be_bytes()).collect();
            decode_param(Some(&raw), 1, 1700)
        };
        assert!(decode(16_383).is_ok());
        assert_eq!(decode(16_384).unwrap_err().sqlstate(), "22P03");
    }

    #[test]
    fn binary_json_is_checked_like_text() {
        let decode = |json: &str| decode_param(Some(&[b"\x01", json.as_bytes()].concat()), 1, 3802);
        assert_eq!(decode("[1.5]").unwrap().to_pg_text(), "[1.5]");
        assert_eq!(decode("[1").unwrap_err().sqlstate(), "22P02");
        assert_eq!(decode(r#"["\u0000"]"#).unwrap_err().sqlstate(), "22P05");
        assert_eq!(decode(&"[".repeat(200)).unwrap_err().sqlstate(), "54001");
    }

    #[test]
    fn arrays_with_uneven_or_empty_rows_are_never_malformed() {
        let row = |items: &[i64]| Value::Array(items.iter().map(|&n| Value::Int64(n)).collect());
        let int4s = DataType::Array(Box::new(DataType::Int4));
        let uneven = Value::Array(vec![row(&[1]), row(&[1, 2])]);
        let err = encode_field(&uneven, &int4s, 1).unwrap_err();
        assert_eq!(err.sqlstate(), "2202E");
        let empty = Value::Array(vec![row(&[]), row(&[])]);
        let raw = encode_field(&empty, &int4s, 1).unwrap().unwrap();
        assert_eq!(raw, [0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 23]);
        let even = Value::Array(vec![row(&[1, 2]), row(&[3, 4])]);
        let raw = encode_field(&even, &int4s, 1).unwrap().unwrap();
        assert_eq!(decode_param(Some(&raw), 1, 1007).unwrap(), even);
    }

    #[test]
    fn times_of_day_survive_both_formats() {
        let time = Value::Time(45_296_789_000);
        let timetz = Value::Timetz(PgTimeTz {
            micros: 45_296_000_000,
            offset: -12_600,
        });
        let list = |ty| DataType::Array(Box::new(ty));
        for (value, ty, text) in [
            (time.clone(), DataType::Time, "12:34:56.789"),
            (timetz.clone(), DataType::Timetz, "12:34:56-03:30"),
            (
                Value::Array(vec![time, Value::Null]),
                list(DataType::Time),
                "{12:34:56.789,NULL}",
            ),
            (
                Value::Array(vec![timetz]),
                list(DataType::Timetz),
                "{12:34:56-03:30}",
            ),
        ] {
            for format in [0, 1] {
                let raw = encode_field(&value, &ty, format).unwrap().unwrap();
                let back = decode_param(Some(&raw), format, ty.pg_oid()).unwrap();
                assert_eq!(back.cast_to(&ty).unwrap(), value);
            }
            assert_eq!(value.to_pg_text(), text);
        }
        // PostgreSQL counts the offset to the west.
        let raw = PgTimeTz {
            micros: 0,
            offset: 3600,
        }
        .to_pg_binary();
        assert_eq!(raw[8..], (-3600i32).to_be_bytes());
        assert_eq!(rejected(&(-1i64).to_be_bytes(), 1083), "22008");
        assert_eq!(rejected(&86_400_000_001i64.to_be_bytes(), 1083), "22008");
        assert_eq!(
            rejected(&[0, 0, 0, 0, 0, 0, 0, 0, 0, 1, 0, 0], 1266),
            "22009"
        );
        assert_eq!(rejected(&[0; 4], 1266), rejected(&[0; 4], 20));
    }

    #[test]
    fn inet_and_cidr_survive_text_and_binary_formats() {
        let v4_host = Value::Inet(PgInet::parse_inet("192.168.1.1").unwrap());
        let v4_net = Value::Inet(PgInet::parse_inet("192.168.1.5/24").unwrap());
        let v4_cidr = Value::Inet(PgInet::parse_cidr("192.168.1.0/24").unwrap());
        let v4_cidr32 = Value::Inet(PgInet::parse_cidr("192.168.1.1").unwrap());
        let v6_host = Value::Inet(PgInet::parse_inet("::1").unwrap());
        let v6_net = Value::Inet(PgInet::parse_inet("2001:db8::1/64").unwrap());
        let v6_cidr = Value::Inet(PgInet::parse_cidr("2001:db8::/64").unwrap());
        let list = |ty| DataType::Array(Box::new(ty));

        for (value, ty, text) in [
            (v4_host.clone(), DataType::Inet, "192.168.1.1"),
            (v4_net.clone(), DataType::Inet, "192.168.1.5/24"),
            (v4_cidr.clone(), DataType::Cidr, "192.168.1.0/24"),
            (v4_cidr32.clone(), DataType::Cidr, "192.168.1.1/32"),
            (v6_host.clone(), DataType::Inet, "::1"),
            (v6_net.clone(), DataType::Inet, "2001:db8::1/64"),
            (v6_cidr.clone(), DataType::Cidr, "2001:db8::/64"),
            (
                Value::Array(vec![v4_host.clone(), v6_net.clone(), Value::Null]),
                list(DataType::Inet),
                "{192.168.1.1,2001:db8::1/64,NULL}",
            ),
            (
                Value::Array(vec![v4_cidr.clone(), v6_cidr.clone()]),
                list(DataType::Cidr),
                "{192.168.1.0/24,2001:db8::/64}",
            ),
        ] {
            for format in [0, 1] {
                let raw = encode_field(&value, &ty, format).unwrap().unwrap();
                let back = decode_param(Some(&raw), format, ty.pg_oid()).unwrap();
                assert_eq!(back, value, "format={format} ty={ty:?}");
                assert_eq!(back.to_pg_text(), text, "format={format} ty={ty:?}");
            }
        }

        // Exact PostgreSQL inet_send / cidr_send wire bytes: [family, bits, is_cidr, nb, addr...]
        assert_eq!(
            encode_field(&v4_host, &DataType::Inet, 1).unwrap().unwrap(),
            vec![2, 32, 0, 4, 192, 168, 1, 1]
        );
        assert_eq!(
            encode_field(&v4_cidr, &DataType::Cidr, 1).unwrap().unwrap(),
            vec![2, 24, 1, 4, 192, 168, 1, 0]
        );
        assert_eq!(
            encode_field(&v6_host, &DataType::Inet, 1).unwrap().unwrap(),
            vec![
                3, 128, 0, 16, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 1
            ]
        );

        // Invalid binary inputs
        assert_eq!(rejected(&[2, 32, 0], 869), "08P01"); // truncated header
        assert_eq!(rejected(&[2, 32, 0, 4, 10, 0, 0], 869), "08P01"); // truncated addr
        assert_eq!(rejected(&[2, 32, 0, 4, 10, 0, 0, 1, 99], 869), "22P03"); // trailing byte
        assert_eq!(rejected(&[9, 32, 0, 4, 10, 0, 0, 1], 869), "22P03"); // bad family
        assert_eq!(rejected(&[2, 33, 0, 4, 10, 0, 0, 1], 869), "22P03"); // masklen > 32
        assert_eq!(rejected(&[2, 24, 0, 16, 10, 0, 0, 1], 869), "22P03"); // wrong nb
        assert_eq!(rejected(&[2, 24, 1, 4, 192, 168, 1, 5], 650), "22P03"); // cidr host bits
    }

    /// The SQLSTATE for a binary value that is not valid.
    fn rejected(raw: &[u8], oid: i32) -> &'static str {
        decode_param(Some(raw), 1, oid).unwrap_err().sqlstate()
    }

    #[test]
    fn jsonb_has_a_version_and_json_does_not() {
        let json = Value::Jsonb(serde_json::json!([1]));
        assert_eq!(decode_param(Some(b"\x01[1]"), 1, 3802).unwrap(), json);
        assert_eq!(decode_param(Some(b"[1]"), 1, 114).unwrap(), json);
        for (raw, oid, code) in [
            (&b"[1]"[..], 3802, "22P03"),
            (b"\x02[1]", 3802, "22P03"),
            (b"", 3802, "08P01"),
            (b"\x01[1]", 114, "22P02"),
            (b"\x01\"\xff\"", 3802, "22021"),
        ] {
            assert_eq!(rejected(raw, oid), code, "{raw:?}");
        }
    }

    #[test]
    fn binary_values_of_unknown_types_are_not_taken_for_text() {
        // money, macaddr and macaddr[]
        for oid in [790, 829, 1040] {
            assert_eq!(rejected(b"abcdefgh", oid), "0A000", "{oid}");
        }
        // unknown, varchar, and an enum
        for oid in [0, 1043, 16_385, i32::MIN] {
            let text = decode_param(Some(b"abc"), 1, oid).unwrap();
            assert_eq!(text, Value::Text("abc".into()), "{oid}");
        }
        // An array whose items are not what it says.
        let item = |oid: i32| [&[0, 0, 0, 0, 0, 0, 0, 0][..], &oid.to_be_bytes()].concat();
        assert!(decode_param(Some(&item(1043)), 1, 1015).is_ok());
        for oid in [0, 23, 1083] {
            assert_eq!(rejected(&item(oid), 1009), "42804", "{oid}");
        }
    }

    #[test]
    fn binary_composite_encoding_matches_pg_record_format() {
        use kvist_sql::composite::{CompositeSchema, Row, RowField, RowType};
        let schema = CompositeSchema {
            id: 42,
            schema: "public".into(),
            name: "pair".into(),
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
        };
        let row_ty = RowType::named(schema);
        let col_ty = DataType::Composite(row_ty.clone());
        let val = Value::Row(Box::new(Row::record(vec![Value::Int64(7), Value::Null])));
        let bytes = encode_field(&val, &col_ty, 1).unwrap().unwrap();
        // 2 fields: (oid=23, len=4, val=7i32), (oid=25, len=-1)
        let mut expected = Vec::new();
        expected.extend_from_slice(&2i32.to_be_bytes());
        expected.extend_from_slice(&23i32.to_be_bytes());
        expected.extend_from_slice(&4i32.to_be_bytes());
        expected.extend_from_slice(&7i32.to_be_bytes());
        expected.extend_from_slice(&25i32.to_be_bytes());
        expected.extend_from_slice(&(-1i32).to_be_bytes());
        assert_eq!(bytes, expected);
    }
}
