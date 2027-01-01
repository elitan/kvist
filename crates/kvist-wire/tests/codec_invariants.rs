//! Universal PostgreSQL wire-codec invariant matrix:
//! - Compile-time exhaustive `DataType` match (NO `_ =>` wildcard!) so adding any new `DataType`
//!   fails compilation until its text, binary, array, and OID codecs are verified here.
//! - Text format (`format = 0`) round-trip for every `DataType` (including NULL).
//! - Binary format (`format = 1`) round-trip for every `DataType` and `DataType::Array(dt)`:
//!   every type that encodes to binary either decodes back to an equal value OR explicitly
//!   returns a clean error — NEVER silently emitting raw UTF-8 text tagged as binary (`#202`, `#269`).
//! - `from_pg_oid(dt.pg_oid())` and array OID round-trips.
//! - `write_data_row` / `write_single_col_data_row` parity with `encode_field`.

use bytes::BytesMut;
use kvist_sql::clock::parse_timetz;
use kvist_sql::composite::{CompositeSchema, Row, RowField, RowType};
use kvist_sql::geo::{GeometryTypeConstraint, SpatialValue};
use kvist_sql::tsearch::{TsQuery, TsVector};
use kvist_sql::types::ShownType;
use kvist_sql::{ColumnInfo, DataType, PgInet, PgInterval, PgNumeric, Value};
use kvist_wire::codec::{
    decode_binary, decode_param, encode_field, write_data_row, write_single_col_data_row,
};
use serde_json::json;
use uuid::Uuid;

fn sample_composite_type() -> RowType {
    RowType::named(CompositeSchema {
        comment: None,
        id: 777,
        schema: "public".into(),
        name: "wire_pair".into(),
        fields: vec![
            RowField {
                name: "n".into(),
                data_type: DataType::Int4,
                type_name: None,
                numeric_precision: None,
                numeric_scale: None,
                char_max_length: None,
            },
            RowField {
                name: "s".into(),
                data_type: DataType::Text,
                type_name: None,
                numeric_precision: None,
                numeric_scale: None,
                char_max_length: None,
            },
        ],
    })
}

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

fn scalar_data_types() -> Vec<DataType> {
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
        DataType::Shown(ShownType::VARCHAR),
        DataType::Shown(ShownType::VOID),
    ]
}

fn all_data_types() -> Vec<DataType> {
    let scalars = scalar_data_types();
    let mut all = scalars.clone();
    // Automatically include `DataType::Array(dt)` for EVERY non-void scalar DataType!
    for dt in scalars {
        if matches!(dt, DataType::Shown(s) if s.array == 0) {
            continue;
        }
        all.push(DataType::Array(Box::new(dt)));
    }
    all
}

#[derive(Clone, Copy, PartialEq, Eq)]
enum BinaryMode {
    /// Full binary round-trip: `encode_field(1)` -> `decode_binary` equals the original value,
    /// and bytes are genuine binary (not UTF-8 text).
    RoundTripBinary,
    /// PostgreSQL's own binary wire format IS UTF-8 bytes (`text`, `varchar`, `vector`).
    RoundTripTextBytes,
    /// Encodes to real PostgreSQL binary wire format (`tsvector_send` / `tsquery_send` / array thereof),
    /// while binary *input* cleanly rejects with `0A000` (must NEVER emit raw text!).
    EncodeOnlyRealBinary,
}

struct CodecSpec {
    samples: Vec<Value>,
    binary_mode: BinaryMode,
    /// True if `DataType::from_pg_oid(dt.pg_oid()) == dt.without_spatial_modifiers()`.
    fixed_oid_roundtrip: bool,
    /// True if `DataType::Array(dt)` has a dedicated fixed PG array OID.
    fixed_array_oid_roundtrip: bool,
}

/// Compile-time exhaustive match on `DataType` (NO `_ =>` wildcard!).
fn codec_spec(dt: &DataType) -> CodecSpec {
    match dt {
        DataType::Bool => CodecSpec {
            samples: vec![Value::Bool(false), Value::Bool(true), Value::Null],
            binary_mode: BinaryMode::RoundTripBinary,
            fixed_oid_roundtrip: true,
            fixed_array_oid_roundtrip: true,
        },
        DataType::Int2 => CodecSpec {
            samples: vec![
                Value::Int64(i16::MIN as i64),
                Value::Int64(0),
                Value::Int64(i16::MAX as i64),
                Value::Null,
            ],
            binary_mode: BinaryMode::RoundTripBinary,
            fixed_oid_roundtrip: true,
            fixed_array_oid_roundtrip: true,
        },
        DataType::Int4 => CodecSpec {
            samples: vec![
                Value::Int64(i32::MIN as i64),
                Value::Int64(-1),
                Value::Int64(0),
                Value::Int64(i32::MAX as i64),
                Value::Null,
            ],
            binary_mode: BinaryMode::RoundTripBinary,
            fixed_oid_roundtrip: true,
            fixed_array_oid_roundtrip: true,
        },
        DataType::Int8 => CodecSpec {
            samples: vec![
                Value::Int64(i64::MIN),
                Value::Int64(0),
                Value::Int64(i64::MAX),
                Value::Null,
            ],
            binary_mode: BinaryMode::RoundTripBinary,
            fixed_oid_roundtrip: true,
            fixed_array_oid_roundtrip: true,
        },
        DataType::Oid | DataType::Xid => CodecSpec {
            samples: vec![
                Value::Int64(0),
                Value::Int64(23),
                Value::Int64(u32::MAX as i64),
                Value::Null,
            ],
            binary_mode: BinaryMode::RoundTripBinary,
            fixed_oid_roundtrip: true,
            fixed_array_oid_roundtrip: true,
        },
        DataType::Float4 => CodecSpec {
            samples: vec![
                Value::Float64(f64::NEG_INFINITY),
                Value::Float64(-1.5),
                Value::Float64(-0.0),
                Value::Float64(0.0),
                Value::Float64(3.25),
                Value::Float64(f64::INFINITY),
                Value::Float64(f64::NAN),
                Value::Null,
            ],
            binary_mode: BinaryMode::RoundTripBinary,
            fixed_oid_roundtrip: true,
            fixed_array_oid_roundtrip: true,
        },
        DataType::Float8 => CodecSpec {
            samples: vec![
                Value::Float64(f64::NEG_INFINITY),
                Value::Float64(-1.23456789),
                Value::Float64(-0.0),
                Value::Float64(0.0),
                Value::Float64(9.87654321),
                Value::Float64(f64::INFINITY),
                Value::Float64(f64::NAN),
                Value::Null,
            ],
            binary_mode: BinaryMode::RoundTripBinary,
            fixed_oid_roundtrip: true,
            fixed_array_oid_roundtrip: true,
        },
        DataType::Numeric => CodecSpec {
            samples: [
                "-Infinity",
                "-123.45",
                "0",
                "0.00",
                "1",
                "1.00",
                "Infinity",
                "NaN",
            ]
            .into_iter()
            .map(|s| Value::Numeric(PgNumeric::parse(s).unwrap()))
            .chain(std::iter::once(Value::Null))
            .collect(),
            binary_mode: BinaryMode::RoundTripBinary,
            fixed_oid_roundtrip: true,
            fixed_array_oid_roundtrip: true,
        },
        DataType::Text => CodecSpec {
            samples: vec![
                Value::Text(String::new()),
                Value::Text("hello".into()),
                Value::Text("a,b\"c\\d".into()),
                Value::Text("\u{1f980}".into()),
                Value::Null,
            ],
            binary_mode: BinaryMode::RoundTripTextBytes,
            fixed_oid_roundtrip: true,
            fixed_array_oid_roundtrip: true,
        },
        DataType::Bytea => CodecSpec {
            samples: vec![
                Value::Bytea(vec![]),
                Value::Bytea(vec![0, 1, 2, 255]),
                Value::Bytea(b"raw bytes".to_vec()),
                Value::Null,
            ],
            binary_mode: BinaryMode::RoundTripBinary,
            fixed_oid_roundtrip: true,
            fixed_array_oid_roundtrip: true,
        },
        DataType::Uuid => CodecSpec {
            samples: vec![
                Value::Uuid(Uuid::nil()),
                Value::Uuid(Uuid::parse_str("12345678-1234-5678-1234-567812345678").unwrap()),
                Value::Uuid(Uuid::max()),
                Value::Null,
            ],
            binary_mode: BinaryMode::RoundTripBinary,
            fixed_oid_roundtrip: true,
            fixed_array_oid_roundtrip: true,
        },
        DataType::Inet => CodecSpec {
            samples: ["10.0.0.1", "192.168.1.5/24", "::1", "2001:db8::1/64"]
                .into_iter()
                .map(|s| Value::Inet(PgInet::parse_inet(s).unwrap()))
                .chain(std::iter::once(Value::Null))
                .collect(),
            binary_mode: BinaryMode::RoundTripBinary,
            fixed_oid_roundtrip: true,
            fixed_array_oid_roundtrip: true,
        },
        DataType::Cidr => CodecSpec {
            samples: ["10.0.0.0/8", "192.168.1.0/24", "2001:db8::/64"]
                .into_iter()
                .map(|s| Value::Inet(PgInet::parse_cidr(s).unwrap()))
                .chain(std::iter::once(Value::Null))
                .collect(),
            binary_mode: BinaryMode::RoundTripBinary,
            fixed_oid_roundtrip: true,
            fixed_array_oid_roundtrip: true,
        },
        DataType::Date => CodecSpec {
            samples: vec![
                Value::Date(i32::MIN),
                Value::Date(-1),
                Value::Date(0),
                Value::Date(20_000),
                Value::Date(i32::MAX),
                Value::Null,
            ],
            binary_mode: BinaryMode::RoundTripBinary,
            fixed_oid_roundtrip: true,
            fixed_array_oid_roundtrip: true,
        },
        DataType::Time => CodecSpec {
            samples: vec![
                Value::Time(0),
                Value::Time(45_296_789_000),
                Value::Time(86_400_000_000),
                Value::Null,
            ],
            binary_mode: BinaryMode::RoundTripBinary,
            fixed_oid_roundtrip: true,
            fixed_array_oid_roundtrip: true,
        },
        DataType::Timetz => CodecSpec {
            samples: [
                "00:00:00+00",
                "12:34:56-03:30",
                "12:00:00+02",
                "24:00:00+00",
            ]
            .into_iter()
            .map(|s| Value::Timetz(parse_timetz(s).unwrap()))
            .chain(std::iter::once(Value::Null))
            .collect(),
            binary_mode: BinaryMode::RoundTripBinary,
            fixed_oid_roundtrip: true,
            fixed_array_oid_roundtrip: true,
        },
        DataType::Timestamp => CodecSpec {
            samples: vec![
                Value::LocalTimestamp(i64::MIN),
                Value::LocalTimestamp(-1),
                Value::LocalTimestamp(0),
                Value::LocalTimestamp(1_700_000_000_000_000),
                Value::LocalTimestamp(i64::MAX),
                Value::Null,
            ],
            binary_mode: BinaryMode::RoundTripBinary,
            fixed_oid_roundtrip: true,
            fixed_array_oid_roundtrip: true,
        },
        DataType::Timestamptz => CodecSpec {
            samples: vec![
                Value::Timestamp(i64::MIN),
                Value::Timestamp(-1),
                Value::Timestamp(0),
                Value::Timestamp(1_700_000_000_000_000),
                Value::Timestamp(i64::MAX),
                Value::Null,
            ],
            binary_mode: BinaryMode::RoundTripBinary,
            fixed_oid_roundtrip: true,
            fixed_array_oid_roundtrip: true,
        },
        DataType::Interval => CodecSpec {
            samples: [
                "-infinity",
                "-1 year",
                "0 seconds",
                "1 day 02:03:04.5",
                "infinity",
            ]
            .into_iter()
            .map(|s| Value::Interval(PgInterval::parse(s).unwrap()))
            .chain(std::iter::once(Value::Null))
            .collect(),
            binary_mode: BinaryMode::RoundTripBinary,
            fixed_oid_roundtrip: true,
            fixed_array_oid_roundtrip: true,
        },
        DataType::Jsonb => CodecSpec {
            samples: vec![
                Value::Jsonb(json!(null)),
                Value::Jsonb(json!(true)),
                Value::Jsonb(json!(42)),
                Value::Jsonb(json!({"k": [1, "v"]})),
                Value::Null,
            ],
            binary_mode: BinaryMode::RoundTripBinary,
            fixed_oid_roundtrip: true,
            fixed_array_oid_roundtrip: true,
        },
        DataType::Vector(_) => CodecSpec {
            samples: vec![
                Value::Vector(vec![0.0, 0.0, 0.0]),
                Value::Vector(vec![-1.5, 2.25, 3.5]),
                Value::Null,
            ],
            // Kvist transmits vectors as PG text (OID 25) for zero-driver-setup compatibility.
            binary_mode: BinaryMode::RoundTripTextBytes,
            fixed_oid_roundtrip: false,
            fixed_array_oid_roundtrip: false,
        },
        DataType::TsVector => CodecSpec {
            samples: vec![
                Value::TsVector(TsVector::parse("").unwrap()),
                Value::TsVector(TsVector::parse("'cat':1A 'dog':2,5B").unwrap()),
                Value::Null,
            ],
            binary_mode: BinaryMode::EncodeOnlyRealBinary,
            fixed_oid_roundtrip: true,
            fixed_array_oid_roundtrip: true,
        },
        DataType::TsQuery => CodecSpec {
            samples: vec![
                Value::TsQuery(Box::new(TsQuery::parse("'cat'").unwrap())),
                Value::TsQuery(Box::new(TsQuery::parse("'cat' & !'dog'").unwrap())),
                Value::Null,
            ],
            binary_mode: BinaryMode::EncodeOnlyRealBinary,
            fixed_oid_roundtrip: true,
            fixed_array_oid_roundtrip: true,
        },
        DataType::Spatial(c) => {
            let ty = GeometryTypeConstraint::any(c.kind);
            CodecSpec {
                samples: vec![
                    Value::Spatial(SpatialValue::parse("POINT(1 2)", &ty).unwrap()),
                    Value::Spatial(SpatialValue::parse("LINESTRING(0 0, 3 4)", &ty).unwrap()),
                    Value::Null,
                ],
                binary_mode: BinaryMode::RoundTripBinary,
                fixed_oid_roundtrip: true,
                fixed_array_oid_roundtrip: true,
            }
        }
        DataType::Composite(_) => CodecSpec {
            samples: vec![
                Value::Row(Box::new(Row::record(vec![
                    Value::Int64(7),
                    Value::Text("hi".into()),
                ]))),
                Value::Row(Box::new(Row::record(vec![Value::Int64(-1), Value::Null]))),
                Value::Null,
            ],
            binary_mode: BinaryMode::RoundTripBinary,
            fixed_oid_roundtrip: false,
            fixed_array_oid_roundtrip: false,
        },
        DataType::Array(inner) => {
            let inner_spec = codec_spec(inner);
            let non_null: Vec<Value> = inner_spec
                .samples
                .iter()
                .filter(|v| !v.is_null())
                .cloned()
                .collect();
            let mut mixed = non_null.clone();
            mixed.push(Value::Null);
            CodecSpec {
                samples: vec![
                    Value::Array(vec![]),
                    Value::Array(non_null),
                    Value::Array(mixed),
                    Value::Null,
                ],
                binary_mode: match inner_spec.binary_mode {
                    BinaryMode::EncodeOnlyRealBinary => BinaryMode::EncodeOnlyRealBinary,
                    _ => BinaryMode::RoundTripBinary,
                },
                fixed_oid_roundtrip: inner_spec.fixed_array_oid_roundtrip,
                fixed_array_oid_roundtrip: false,
            }
        }
        DataType::Shown(_) => CodecSpec {
            samples: vec![
                Value::Text(String::new()),
                Value::Text("shown".into()),
                Value::Null,
            ],
            binary_mode: BinaryMode::RoundTripTextBytes,
            fixed_oid_roundtrip: false,
            fixed_array_oid_roundtrip: false,
        },
    }
}

#[test]
fn pg_oid_and_array_oid_round_trip_for_every_data_type() {
    let all = all_data_types();
    let seen_tags: std::collections::BTreeSet<&str> =
        all.iter().map(data_type_variant_tag).collect();
    assert_eq!(
        seen_tags.len(),
        28,
        "all_data_types() must include every DataType variant: {seen_tags:?}"
    );
    for dt in all {
        let spec = codec_spec(&dt);
        let oid = dt.pg_oid();
        if spec.fixed_oid_roundtrip {
            assert_eq!(
                DataType::from_pg_oid(oid),
                dt.without_spatial_modifiers(),
                "from_pg_oid({oid}) must round-trip for {dt:?}"
            );
        }
        if spec.fixed_array_oid_roundtrip {
            let arr = DataType::Array(Box::new(dt.clone()));
            let arr_oid = arr.pg_oid();
            assert_ne!(
                arr_oid, oid,
                "{dt:?}: array OID must differ from element OID"
            );
            assert_eq!(
                DataType::from_pg_oid(arr_oid),
                arr.without_spatial_modifiers(),
                "from_pg_oid({arr_oid}) must round-trip for {arr:?}"
            );
        }
    }
}

#[test]
fn wire_text_and_binary_codec_round_trip_for_every_data_type() {
    for dt in all_data_types() {
        let spec = codec_spec(&dt);
        let oid = dt.pg_oid();

        for val in &spec.samples {
            // --- 1. Text format (format = 0) ---
            let text_encoded = encode_field(val, &dt, 0)
                .unwrap_or_else(|e| panic!("{dt:?} text encode {val:?}: {e}"));
            if val.is_null() {
                assert_eq!(text_encoded, None, "{dt:?}: NULL must encode as None");
                assert_eq!(decode_param(None, 0, oid).unwrap(), Value::Null);
                assert_eq!(encode_field(val, &dt, 1).unwrap(), None);
                assert_eq!(decode_param(None, 1, oid).unwrap(), Value::Null);
                continue;
            }
            let text_bytes = text_encoded.expect("non-null text bytes");
            let text_decoded = if spec.fixed_oid_roundtrip {
                decode_param(Some(&text_bytes), 0, oid)
                    .unwrap_or_else(|e| panic!("{dt:?} text decode {val:?}: {e}"))
            } else {
                let s = std::str::from_utf8(&text_bytes).unwrap();
                Value::Text(s.to_string())
                    .cast_to(&dt)
                    .unwrap_or_else(|e| panic!("{dt:?} text cast {val:?}: {e}"))
            };
            assert_eq!(
                &text_decoded, val,
                "{dt:?}: text round-trip mismatch for {val:?}"
            );

            // --- 2. Binary format (format = 1) ---
            let bin_bytes = encode_field(val, &dt, 1)
                .unwrap_or_else(|e| panic!("{dt:?} binary encode {val:?}: {e}"))
                .expect("non-null binary bytes");

            match spec.binary_mode {
                BinaryMode::RoundTripBinary => {
                    // Must NOT silently emit raw UTF-8 text (except Bytea whose raw bytes might happen to be ASCII).
                    if !matches!(dt, DataType::Bytea) {
                        assert_ne!(
                            bin_bytes, text_bytes,
                            "{dt:?}: binary encoding silently emitted raw text for {val:?}"
                        );
                    }
                    let decoded = match &dt {
                        // `Shown` is a wire-description marker; real wire decoding maps its array OID to `Array(Text)`.
                        DataType::Array(inner) if let DataType::Shown(s) = inner.as_ref() => {
                            decode_param(Some(&bin_bytes), 1, s.array)
                                .unwrap_or_else(|e| panic!("{dt:?} binary decode {val:?}: {e}"))
                        }
                        _ => decode_binary(&bin_bytes, oid, &dt)
                            .unwrap_or_else(|e| panic!("{dt:?} binary decode {val:?}: {e}")),
                    };
                    assert_eq!(
                        &decoded, val,
                        "{dt:?}: binary round-trip mismatch for {val:?}"
                    );
                    if spec.fixed_oid_roundtrip {
                        let via_param = decode_param(Some(&bin_bytes), 1, oid)
                            .unwrap_or_else(|e| panic!("{dt:?} decode_param binary {val:?}: {e}"));
                        assert_eq!(
                            &via_param, val,
                            "{dt:?}: decode_param binary mismatch for {val:?}"
                        );
                    }
                }
                BinaryMode::RoundTripTextBytes => {
                    assert_eq!(bin_bytes, text_bytes);
                    let decoded = decode_binary(&bin_bytes, oid, &dt)
                        .unwrap_or_else(|e| panic!("{dt:?} binary-text decode {val:?}: {e}"));
                    let coerced = decoded.cast_to(&dt).unwrap();
                    assert_eq!(
                        &coerced, val,
                        "{dt:?}: binary-text round-trip mismatch for {val:?}"
                    );
                }
                BinaryMode::EncodeOnlyRealBinary => {
                    // Must NEVER emit raw UTF-8 text tagged as binary (#202, #269)!
                    assert_ne!(
                        bin_bytes,
                        text_bytes,
                        "{dt:?}: binary encoding silently emitted raw text `{}`!",
                        String::from_utf8_lossy(&text_bytes)
                    );
                    // Verify genuine PG binary wire structure for tsvector / tsquery / arrays thereof.
                    match &dt {
                        DataType::TsVector | DataType::TsQuery => {
                            assert!(
                                bin_bytes.len() >= 4,
                                "{dt:?}: binary payload too short for PG 4-byte count header"
                            );
                        }
                        DataType::Array(inner) => {
                            // PG binary array header: [ndim:i32, has_null:i32, elem_oid:i32, ...]
                            assert!(bin_bytes.len() >= 12);
                            let ndim = i32::from_be_bytes(bin_bytes[0..4].try_into().unwrap());
                            let elem_oid = i32::from_be_bytes(bin_bytes[8..12].try_into().unwrap());
                            assert_eq!(
                                elem_oid,
                                inner.pg_oid(),
                                "{dt:?}: binary array header has wrong element OID"
                            );
                            // Inspect every element payload inside the binary array frame and assert
                            // it matches `encode_field(elem, inner, 1)` (NEVER raw UTF-8 text!).
                            if let Value::Array(items) = val
                                && ndim == 1
                            {
                                let count =
                                    i32::from_be_bytes(bin_bytes[12..16].try_into().unwrap())
                                        as usize;
                                assert_eq!(count, items.len());
                                let mut pos = 20;
                                for elem in items {
                                    let len = i32::from_be_bytes(
                                        bin_bytes[pos..pos + 4].try_into().unwrap(),
                                    );
                                    pos += 4;
                                    if elem.is_null() {
                                        assert_eq!(len, -1);
                                    } else {
                                        let len = len as usize;
                                        let elem_bytes = &bin_bytes[pos..pos + len];
                                        pos += len;
                                        let expected =
                                            encode_field(elem, inner, 1).unwrap().unwrap();
                                        let elem_text =
                                            encode_field(elem, inner, 0).unwrap().unwrap();
                                        assert_eq!(
                                            elem_bytes,
                                            expected.as_slice(),
                                            "{dt:?}: binary array element payload mismatch"
                                        );
                                        assert_ne!(
                                            elem_bytes,
                                            elem_text.as_slice(),
                                            "{dt:?}: binary array element silently emitted raw text"
                                        );
                                    }
                                }
                                assert_eq!(pos, bin_bytes.len());
                            }
                        }
                        _ => unreachable!(),
                    }
                    // Binary input must cleanly return an error (0A000) unless empty array (0 items).
                    let is_empty_array = matches!(val, Value::Array(items) if items.is_empty());
                    if is_empty_array {
                        assert_eq!(decode_binary(&bin_bytes, oid, &dt).unwrap(), *val);
                    } else {
                        let err = decode_binary(&bin_bytes, oid, &dt).unwrap_err();
                        assert_eq!(
                            err.sqlstate(),
                            "0A000",
                            "{dt:?}: expected clean 0A000 for unsupported binary input, got {err}"
                        );
                    }
                }
            }
        }
    }
}

#[test]
fn write_data_row_and_single_col_match_encode_field_for_every_data_type() {
    for dt in all_data_types() {
        let spec = codec_spec(&dt);
        let col = ColumnInfo {
            name: "c".into(),
            data_type: dt.clone(),
            own_oid: None,
        };
        for val in &spec.samples {
            for fmt in [0i16, 1i16] {
                let expected_field = encode_field(val, &dt, fmt)
                    .unwrap_or_else(|e| panic!("{dt:?} fmt={fmt} encode_field: {e}"));

                let mut row_buf = BytesMut::new();
                write_data_row(
                    &mut row_buf,
                    std::slice::from_ref(val),
                    std::slice::from_ref(&col),
                    &[fmt],
                )
                .unwrap_or_else(|e| panic!("{dt:?} fmt={fmt} write_data_row: {e}"));

                let mut single_buf = BytesMut::new();
                write_single_col_data_row(&mut single_buf, val, &dt, fmt)
                    .unwrap_or_else(|e| panic!("{dt:?} fmt={fmt} write_single_col_data_row: {e}"));

                assert_eq!(
                    row_buf, single_buf,
                    "{dt:?} fmt={fmt}: write_data_row and write_single_col_data_row diverged for {val:?}"
                );

                // Parse back the DataRow frame and compare payload with `encode_field`.
                assert_eq!(row_buf[0], b'D');
                let frame_len = u32::from_be_bytes(row_buf[1..5].try_into().unwrap()) as usize;
                assert_eq!(frame_len + 1, row_buf.len());
                let ncols = i16::from_be_bytes(row_buf[5..7].try_into().unwrap());
                assert_eq!(ncols, 1);
                let cell_len = i32::from_be_bytes(row_buf[7..11].try_into().unwrap());
                match expected_field {
                    None => assert_eq!(cell_len, -1),
                    Some(bytes) => {
                        assert_eq!(cell_len as usize, bytes.len());
                        assert_eq!(&row_buf[11..], bytes.as_slice());
                    }
                }
            }
        }
    }
}

#[test]
fn xid_binary_out_of_range_reports_xid() {
    let err = encode_field(&Value::Int64(-1), &DataType::Xid, 1).unwrap_err();
    assert!(err.to_string().contains("XID"), "got: {err}");
    let err = encode_field(&Value::Int64(i64::from(u32::MAX) + 1), &DataType::Xid, 1).unwrap_err();
    assert!(err.to_string().contains("XID"), "got: {err}");
    let err = encode_field(&Value::Int64(-1), &DataType::Oid, 1).unwrap_err();
    assert!(err.to_string().contains("OID"), "got: {err}");
}
