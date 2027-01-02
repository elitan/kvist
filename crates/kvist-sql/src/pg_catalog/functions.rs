//! `pg_proc`, and the functions that other catalogs name

use std::sync::LazyLock;

use super::{
    GEOGRAPHY_OID, GEOMETRY_OID, PLPGSQL_OID, VECTOR_OID, VirtualTable, col, domain_array_type_oid,
    domain_type_oid, enum_type_oid,
};
use crate::ast::{FunctionArgMode, FunctionKind, FunctionType, ParallelSafety, Volatility};
use crate::catalog::{
    DomainSchema, EnumSchema, KvView, format_pg_type, list_domains, list_enums, list_functions,
    schema_oid,
};
use crate::error::SqlResult;
use crate::types::{DataType, Value};

/// Deterministic OID for a function. No other kind of object has one that large.
pub(crate) fn function_oid(id: u32) -> i64 {
    100_000_000 + i64::from(id)
}

/// Static descriptor for a built-in function exposed in `pg_catalog.pg_proc`.
struct Builtin {
    oid: i64,
    name: &'static str,
    kind: &'static str,
    retset: bool,
    strict: bool,
    volatile: &'static str,
    variadic: i64,
    ret: i64,
    args: &'static [i64],
    all_arg_types: Option<&'static [i64]>,
    arg_modes: Option<&'static [&'static str]>,
    arg_names: Option<&'static [&'static str]>,
}

impl Builtin {
    const fn scalar(
        oid: i64,
        name: &'static str,
        ret: i64,
        args: &'static [i64],
        volatile: &'static str,
    ) -> Self {
        Self {
            oid,
            name,
            kind: "f",
            retset: false,
            strict: true,
            volatile,
            variadic: 0,
            ret,
            args,
            all_arg_types: None,
            arg_modes: None,
            arg_names: None,
        }
    }

    const fn imm(oid: i64, name: &'static str, ret: i64, args: &'static [i64]) -> Self {
        Self::scalar(oid, name, ret, args, "i")
    }

    const fn stable(oid: i64, name: &'static str, ret: i64, args: &'static [i64]) -> Self {
        Self::scalar(oid, name, ret, args, "s")
    }

    const fn volatile(oid: i64, name: &'static str, ret: i64, args: &'static [i64]) -> Self {
        Self::scalar(oid, name, ret, args, "v")
    }

    const fn agg(oid: i64, name: &'static str, ret: i64, args: &'static [i64]) -> Self {
        Self {
            kind: "a",
            strict: false,
            ..Self::imm(oid, name, ret, args)
        }
    }

    const fn win(oid: i64, name: &'static str, ret: i64, args: &'static [i64]) -> Self {
        Self {
            kind: "w",
            ..Self::imm(oid, name, ret, args)
        }
    }

    const fn retset(mut self) -> Self {
        self.retset = true;
        self
    }

    const fn non_strict(mut self) -> Self {
        self.strict = false;
        self
    }

    const fn variadic(mut self, elem_oid: i64) -> Self {
        self.variadic = elem_oid;
        self
    }

    const fn with_out_params(
        mut self,
        all_arg_types: &'static [i64],
        arg_modes: &'static [&'static str],
        arg_names: &'static [&'static str],
    ) -> Self {
        self.all_arg_types = Some(all_arg_types);
        self.arg_modes = Some(arg_modes);
        self.arg_names = Some(arg_names);
        self
    }
}

const BOOL: i64 = 16;
const BYTEA: i64 = 17;
const CHAR: i64 = 18;
const NAME: i64 = 19;
const INT8: i64 = 20;
const INT2: i64 = 21;
const INT4: i64 = 23;
const TEXT: i64 = 25;
const OID: i64 = 26;
const JSON: i64 = 114;
const CIDR: i64 = 650;
const FLOAT4: i64 = 700;
const FLOAT8: i64 = 701;
const INET: i64 = 869;
const NAME_ARR: i64 = 1003;
const INT2_ARR: i64 = 1005;
const INT4_ARR: i64 = 1007;
const TEXT_ARR: i64 = 1009;
const FLOAT8_ARR: i64 = 1022;
const DATE: i64 = 1082;
const TIME: i64 = 1083;
const TIMESTAMP: i64 = 1114;
const TIMESTAMPTZ: i64 = 1184;
const INTERVAL: i64 = 1186;
const INTERVAL_ARR: i64 = 1187;
const TIMETZ: i64 = 1266;
const NUMERIC: i64 = 1700;
const REGCLASS: i64 = 2205;
const REGTYPE: i64 = 2206;
const RECORD: i64 = 2249;
const ANY: i64 = 2276;
const ANYARRAY: i64 = 2277;
const VOID: i64 = 2278;
const ANYELEMENT: i64 = 2283;
const ANYNONARRAY: i64 = 2776;
const UUID: i64 = 2950;
const ANYENUM: i64 = 3500;
const TSVECTOR: i64 = 3614;
const TSQUERY: i64 = 3615;
const REGCONFIG: i64 = 3734;
const JSONB: i64 = 3802;

/// Built-in SQL functions implemented in `kvist-sql` and registered in `pg_catalog.pg_proc`.
/// Existing canonical PostgreSQL OIDs are preserved; additional entries use deterministic
/// non-colliding OIDs in the `50_100..52_000` range (below user functions at `100_000_000+`).
const BUILTINS: &[Builtin] = {
    use Builtin as B;
    &[
        // ---- JSONB (50_100..) ----
        B::stable(3787, "to_jsonb", JSONB, &[ANYELEMENT]),
        B::imm(50_101, "jsonb_typeof", TEXT, &[JSONB]),
        B::imm(50_102, "jsonb_array_length", INT4, &[JSONB]),
        B::imm(50_103, "jsonb_strip_nulls", JSONB, &[JSONB]),
        B::imm(50_104, "jsonb_strip_nulls", JSONB, &[JSONB, BOOL]),
        B::imm(50_105, "jsonb_pretty", TEXT, &[JSONB]),
        B::imm(50_106, "jsonb_set", JSONB, &[JSONB, TEXT_ARR, JSONB]),
        B::imm(50_107, "jsonb_set", JSONB, &[JSONB, TEXT_ARR, JSONB, BOOL]),
        B::stable(50_108, "jsonb_build_array", JSONB, &[]).non_strict(),
        B::stable(50_109, "jsonb_build_array", JSONB, &[ANY])
            .non_strict()
            .variadic(ANY),
        B::stable(50_110, "jsonb_build_object", JSONB, &[]).non_strict(),
        B::stable(50_111, "jsonb_build_object", JSONB, &[ANY])
            .non_strict()
            .variadic(ANY),
        B::imm(50_112, "jsonb_extract_path", JSONB, &[JSONB, TEXT_ARR]).variadic(TEXT),
        B::imm(50_113, "jsonb_extract_path_text", TEXT, &[JSONB, TEXT_ARR]).variadic(TEXT),
        B::imm(50_114, "jsonb_array_elements", JSONB, &[JSONB])
            .retset()
            .with_out_params(&[JSONB, JSONB], &["i", "o"], &["from_json", "value"]),
        B::imm(50_115, "jsonb_array_elements_text", TEXT, &[JSONB])
            .retset()
            .with_out_params(&[JSONB, TEXT], &["i", "o"], &["from_json", "value"]),
        B::imm(50_116, "jsonb_each", RECORD, &[JSONB])
            .retset()
            .with_out_params(
                &[JSONB, TEXT, JSONB],
                &["i", "o", "o"],
                &["from_json", "key", "value"],
            ),
        B::imm(50_117, "jsonb_each_text", RECORD, &[JSONB])
            .retset()
            .with_out_params(
                &[JSONB, TEXT, TEXT],
                &["i", "o", "o"],
                &["from_json", "key", "value"],
            ),
        B::imm(50_118, "jsonb_object_keys", TEXT, &[JSONB]).retset(),
        B::stable(50_119, "jsonb_to_record", RECORD, &[JSONB]),
        B::stable(50_120, "jsonb_to_recordset", RECORD, &[JSONB]).retset(),
        B::stable(
            50_121,
            "jsonb_populate_record",
            ANYELEMENT,
            &[ANYELEMENT, JSONB],
        )
        .non_strict(),
        B::stable(
            50_122,
            "jsonb_populate_recordset",
            ANYELEMENT,
            &[ANYELEMENT, JSONB],
        )
        .non_strict()
        .retset(),
        B::imm(50_123, "jsonb_path_exists", BOOL, &[JSONB, TEXT]),
        B::imm(50_133, "jsonb_path_exists", BOOL, &[JSONB, TEXT, JSONB]),
        B::imm(
            50_124,
            "jsonb_path_exists",
            BOOL,
            &[JSONB, TEXT, JSONB, BOOL],
        ),
        B::imm(50_137, "jsonb_path_match", BOOL, &[JSONB, TEXT]),
        B::imm(50_138, "jsonb_path_match", BOOL, &[JSONB, TEXT, JSONB]),
        B::imm(
            50_139,
            "jsonb_path_match",
            BOOL,
            &[JSONB, TEXT, JSONB, BOOL],
        ),
        B::imm(50_125, "jsonb_path_query", JSONB, &[JSONB, TEXT]).retset(),
        B::imm(50_134, "jsonb_path_query", JSONB, &[JSONB, TEXT, JSONB]).retset(),
        B::imm(
            50_126,
            "jsonb_path_query",
            JSONB,
            &[JSONB, TEXT, JSONB, BOOL],
        )
        .retset(),
        B::imm(50_127, "jsonb_path_query_array", JSONB, &[JSONB, TEXT]),
        B::imm(
            50_135,
            "jsonb_path_query_array",
            JSONB,
            &[JSONB, TEXT, JSONB],
        ),
        B::imm(
            50_128,
            "jsonb_path_query_array",
            JSONB,
            &[JSONB, TEXT, JSONB, BOOL],
        ),
        B::imm(50_129, "jsonb_path_query_first", JSONB, &[JSONB, TEXT]),
        B::imm(
            50_136,
            "jsonb_path_query_first",
            JSONB,
            &[JSONB, TEXT, JSONB],
        ),
        B::imm(
            50_130,
            "jsonb_path_query_first",
            JSONB,
            &[JSONB, TEXT, JSONB, BOOL],
        ),
        B::agg(50_131, "jsonb_agg", JSONB, &[ANYELEMENT]),
        B::agg(50_132, "jsonb_object_agg", JSONB, &[ANY, ANY]),
        // ---- JSON (50_200..) ----
        B::stable(50_201, "to_json", JSON, &[ANYELEMENT]),
        B::stable(50_202, "row_to_json", JSON, &[RECORD]),
        B::stable(50_203, "row_to_json", JSON, &[RECORD, BOOL]),
        B::imm(50_204, "json_typeof", TEXT, &[JSON]),
        B::imm(50_205, "json_array_length", INT4, &[JSON]),
        B::imm(50_206, "json_strip_nulls", JSON, &[JSON]),
        B::imm(50_207, "json_strip_nulls", JSON, &[JSON, BOOL]),
        B::stable(50_208, "json_build_array", JSON, &[]).non_strict(),
        B::stable(50_209, "json_build_array", JSON, &[ANY])
            .non_strict()
            .variadic(ANY),
        B::stable(50_210, "json_build_object", JSON, &[]).non_strict(),
        B::stable(50_211, "json_build_object", JSON, &[ANY])
            .non_strict()
            .variadic(ANY),
        B::imm(50_212, "json_extract_path", JSON, &[JSON, TEXT_ARR]).variadic(TEXT),
        B::imm(50_213, "json_extract_path_text", TEXT, &[JSON, TEXT_ARR]).variadic(TEXT),
        B::imm(50_214, "json_array_elements", JSON, &[JSON])
            .retset()
            .with_out_params(&[JSON, JSON], &["i", "o"], &["from_json", "value"]),
        B::imm(50_215, "json_array_elements_text", TEXT, &[JSON])
            .retset()
            .with_out_params(&[JSON, TEXT], &["i", "o"], &["from_json", "value"]),
        B::imm(50_216, "json_each", RECORD, &[JSON])
            .retset()
            .with_out_params(
                &[JSON, TEXT, JSON],
                &["i", "o", "o"],
                &["from_json", "key", "value"],
            ),
        B::imm(50_217, "json_each_text", RECORD, &[JSON])
            .retset()
            .with_out_params(
                &[JSON, TEXT, TEXT],
                &["i", "o", "o"],
                &["from_json", "key", "value"],
            ),
        B::imm(50_218, "json_object_keys", TEXT, &[JSON]).retset(),
        B::stable(50_219, "json_to_record", RECORD, &[JSON]),
        B::stable(50_220, "json_to_recordset", RECORD, &[JSON]).retset(),
        B::stable(
            50_221,
            "json_populate_record",
            ANYELEMENT,
            &[ANYELEMENT, JSON],
        )
        .non_strict(),
        B::stable(
            50_222,
            "json_populate_recordset",
            ANYELEMENT,
            &[ANYELEMENT, JSON],
        )
        .non_strict()
        .retset(),
        B::agg(50_223, "json_agg", JSON, &[ANYELEMENT]),
        B::agg(50_224, "json_object_agg", JSON, &[ANY, ANY]),
        // ---- String & binary/encoding (50_300..) ----
        B::imm(870, "lower", TEXT, &[TEXT]),
        B::imm(871, "upper", TEXT, &[TEXT]),
        B::imm(1282, "quote_ident", TEXT, &[TEXT]),
        B::imm(1283, "quote_literal", TEXT, &[TEXT]),
        B::imm(1289, "quote_nullable", TEXT, &[TEXT]).non_strict(),
        B::imm(1317, "length", INT4, &[TEXT]),
        B::stable(3540, "format", TEXT, &[TEXT]).non_strict(),
        B::stable(50_301, "format", TEXT, &[TEXT, ANY])
            .non_strict()
            .variadic(ANY),
        B::imm(50_302, "length", INT4, &[BYTEA]),
        B::imm(50_303, "initcap", TEXT, &[TEXT]),
        B::imm(50_304, "char_length", INT4, &[TEXT]),
        B::imm(50_305, "character_length", INT4, &[TEXT]),
        B::imm(50_306, "octet_length", INT4, &[TEXT]),
        B::imm(50_307, "octet_length", INT4, &[BYTEA]),
        B::imm(50_308, "btrim", TEXT, &[TEXT]),
        B::imm(50_309, "btrim", TEXT, &[TEXT, TEXT]),
        B::imm(50_310, "ltrim", TEXT, &[TEXT]),
        B::imm(50_311, "ltrim", TEXT, &[TEXT, TEXT]),
        B::imm(50_312, "rtrim", TEXT, &[TEXT]),
        B::imm(50_313, "rtrim", TEXT, &[TEXT, TEXT]),
        B::imm(50_314, "lpad", TEXT, &[TEXT, INT4]),
        B::imm(50_315, "lpad", TEXT, &[TEXT, INT4, TEXT]),
        B::imm(50_316, "rpad", TEXT, &[TEXT, INT4]),
        B::imm(50_317, "rpad", TEXT, &[TEXT, INT4, TEXT]),
        B::imm(50_318, "left", TEXT, &[TEXT, INT4]),
        B::imm(50_319, "right", TEXT, &[TEXT, INT4]),
        B::imm(50_320, "substr", TEXT, &[TEXT, INT4]),
        B::imm(50_321, "substr", TEXT, &[TEXT, INT4, INT4]),
        B::imm(50_322, "substring", TEXT, &[TEXT, INT4]),
        B::imm(50_323, "substring", TEXT, &[TEXT, INT4, INT4]),
        B::imm(50_324, "substring", TEXT, &[TEXT, TEXT]),
        B::imm(50_325, "strpos", INT4, &[TEXT, TEXT]),
        B::imm(50_326, "replace", TEXT, &[TEXT, TEXT, TEXT]),
        B::imm(50_327, "repeat", TEXT, &[TEXT, INT4]),
        B::imm(50_328, "reverse", TEXT, &[TEXT]),
        B::imm(50_329, "reverse", BYTEA, &[BYTEA]),
        B::imm(50_330, "translate", TEXT, &[TEXT, TEXT, TEXT]),
        B::imm(50_331, "ascii", INT4, &[TEXT]),
        B::imm(50_332, "split_part", TEXT, &[TEXT, TEXT, INT4]),
        B::imm(50_333, "starts_with", BOOL, &[TEXT, TEXT]),
        B::imm(50_334, "normalize", TEXT, &[TEXT]),
        B::imm(50_335, "normalize", TEXT, &[TEXT, TEXT]),
        B::stable(50_336, "concat", TEXT, &[ANY])
            .non_strict()
            .variadic(ANY),
        B::stable(50_337, "concat_ws", TEXT, &[TEXT, ANY])
            .non_strict()
            .variadic(ANY),
        B::imm(50_338, "to_hex", TEXT, &[INT4]),
        B::imm(50_339, "to_hex", TEXT, &[INT8]),
        B::stable(50_340, "to_char", TEXT, &[TIMESTAMPTZ, TEXT]),
        B::stable(50_341, "to_char", TEXT, &[TIMESTAMP, TEXT]),
        B::stable(50_342, "to_char", TEXT, &[INTERVAL, TEXT]),
        B::stable(50_343, "to_char", TEXT, &[NUMERIC, TEXT]),
        B::stable(50_344, "to_char", TEXT, &[INT4, TEXT]),
        B::stable(50_345, "to_char", TEXT, &[INT8, TEXT]),
        B::stable(50_346, "to_char", TEXT, &[FLOAT4, TEXT]),
        B::stable(50_347, "to_char", TEXT, &[FLOAT8, TEXT]),
        B::imm(50_348, "string_to_array", TEXT_ARR, &[TEXT, TEXT]).non_strict(),
        B::imm(50_349, "string_to_array", TEXT_ARR, &[TEXT, TEXT, TEXT]).non_strict(),
        B::imm(50_350, "string_to_table", TEXT, &[TEXT, TEXT])
            .non_strict()
            .retset(),
        B::imm(50_351, "string_to_table", TEXT, &[TEXT, TEXT, TEXT])
            .non_strict()
            .retset(),
        B::imm(50_352, "encode", TEXT, &[BYTEA, TEXT]),
        B::imm(50_353, "decode", BYTEA, &[TEXT, TEXT]),
        B::imm(50_354, "convert_from", TEXT, &[BYTEA, TEXT]),
        B::imm(50_355, "convert_to", BYTEA, &[TEXT, TEXT]),
        B::imm(50_356, "get_byte", INT4, &[BYTEA, INT4]),
        B::imm(50_357, "set_byte", BYTEA, &[BYTEA, INT4, INT4]),
        B::imm(50_358, "hashtext", INT4, &[TEXT]),
        B::imm(50_359, "hashtextextended", INT8, &[TEXT, INT8]),
        // ---- Regexp (50_400..) ----
        B::imm(2284, "regexp_replace", TEXT, &[TEXT, TEXT, TEXT]),
        B::imm(2285, "regexp_replace", TEXT, &[TEXT, TEXT, TEXT, TEXT]),
        B::imm(50_401, "regexp_match", TEXT_ARR, &[TEXT, TEXT]),
        B::imm(50_402, "regexp_match", TEXT_ARR, &[TEXT, TEXT, TEXT]),
        B::imm(50_403, "regexp_matches", TEXT_ARR, &[TEXT, TEXT]).retset(),
        B::imm(50_404, "regexp_matches", TEXT_ARR, &[TEXT, TEXT, TEXT]).retset(),
        B::imm(50_405, "regexp_split_to_array", TEXT_ARR, &[TEXT, TEXT]),
        B::imm(
            50_406,
            "regexp_split_to_array",
            TEXT_ARR,
            &[TEXT, TEXT, TEXT],
        ),
        B::imm(50_407, "regexp_split_to_table", TEXT, &[TEXT, TEXT]).retset(),
        B::imm(50_408, "regexp_split_to_table", TEXT, &[TEXT, TEXT, TEXT]).retset(),
        // ---- Math (50_500..) ----
        B::volatile(1598, "random", FLOAT8, &[]),
        B::imm(50_501, "abs", INT2, &[INT2]),
        B::imm(50_502, "abs", INT4, &[INT4]),
        B::imm(50_503, "abs", INT8, &[INT8]),
        B::imm(50_504, "abs", FLOAT4, &[FLOAT4]),
        B::imm(50_505, "abs", FLOAT8, &[FLOAT8]),
        B::imm(50_506, "abs", NUMERIC, &[NUMERIC]),
        B::imm(50_507, "ceil", FLOAT8, &[FLOAT8]),
        B::imm(50_508, "ceil", NUMERIC, &[NUMERIC]),
        B::imm(50_509, "ceiling", FLOAT8, &[FLOAT8]),
        B::imm(50_510, "ceiling", NUMERIC, &[NUMERIC]),
        B::imm(50_511, "floor", FLOAT8, &[FLOAT8]),
        B::imm(50_512, "floor", NUMERIC, &[NUMERIC]),
        B::imm(50_513, "round", FLOAT8, &[FLOAT8]),
        B::imm(50_514, "round", NUMERIC, &[NUMERIC]),
        B::imm(50_515, "round", NUMERIC, &[NUMERIC, INT4]),
        B::imm(50_516, "trunc", FLOAT8, &[FLOAT8]),
        B::imm(50_517, "trunc", NUMERIC, &[NUMERIC]),
        B::imm(50_518, "trunc", NUMERIC, &[NUMERIC, INT4]),
        B::imm(50_519, "sqrt", FLOAT8, &[FLOAT8]),
        B::imm(50_520, "sqrt", NUMERIC, &[NUMERIC]),
        B::imm(50_521, "power", FLOAT8, &[FLOAT8, FLOAT8]),
        B::imm(50_522, "power", NUMERIC, &[NUMERIC, NUMERIC]),
        B::imm(50_523, "pow", FLOAT8, &[FLOAT8, FLOAT8]),
        B::imm(50_524, "pow", NUMERIC, &[NUMERIC, NUMERIC]),
        B::imm(50_525, "log", FLOAT8, &[FLOAT8]),
        B::imm(50_526, "log", NUMERIC, &[NUMERIC]),
        B::imm(50_527, "log", NUMERIC, &[NUMERIC, NUMERIC]),
        B::imm(50_528, "mod", INT2, &[INT2, INT2]),
        B::imm(50_529, "mod", INT4, &[INT4, INT4]),
        B::imm(50_530, "mod", INT8, &[INT8, INT8]),
        B::imm(50_531, "mod", NUMERIC, &[NUMERIC, NUMERIC]),
        B::imm(50_532, "div", NUMERIC, &[NUMERIC, NUMERIC]),
        B::imm(50_533, "sign", FLOAT8, &[FLOAT8]),
        B::imm(50_534, "sign", NUMERIC, &[NUMERIC]),
        B::imm(50_535, "num_nulls", INT4, &[ANY])
            .non_strict()
            .variadic(ANY),
        B::imm(50_536, "num_nonnulls", INT4, &[ANY])
            .non_strict()
            .variadic(ANY),
        B::imm(50_537, "ln", FLOAT8, &[FLOAT8]),
        B::imm(50_538, "ln", NUMERIC, &[NUMERIC]),
        B::imm(50_539, "log10", FLOAT8, &[FLOAT8]),
        B::imm(50_540, "log10", NUMERIC, &[NUMERIC]),
        // ---- Date/time (50_600..) ----
        B::stable(1299, "now", TIMESTAMPTZ, &[]),
        B::stable(50_601, "transaction_timestamp", TIMESTAMPTZ, &[]),
        B::stable(50_602, "statement_timestamp", TIMESTAMPTZ, &[]),
        B::volatile(50_603, "clock_timestamp", TIMESTAMPTZ, &[]),
        B::stable(50_604, "date_trunc", TIMESTAMPTZ, &[TEXT, TIMESTAMPTZ]),
        B::imm(
            50_605,
            "date_trunc",
            TIMESTAMPTZ,
            &[TEXT, TIMESTAMPTZ, TEXT],
        ),
        B::imm(50_606, "date_trunc", TIMESTAMP, &[TEXT, TIMESTAMP]),
        B::imm(50_607, "date_trunc", INTERVAL, &[TEXT, INTERVAL]),
        B::stable(50_608, "date_part", FLOAT8, &[TEXT, TIMESTAMPTZ]),
        B::imm(50_609, "date_part", FLOAT8, &[TEXT, TIMESTAMP]),
        B::imm(50_610, "date_part", FLOAT8, &[TEXT, INTERVAL]),
        B::imm(50_611, "date_part", FLOAT8, &[TEXT, DATE]),
        B::imm(50_612, "date_part", FLOAT8, &[TEXT, TIME]),
        B::imm(50_613, "timezone", TIMESTAMP, &[TEXT, TIMESTAMPTZ]),
        B::imm(50_614, "timezone", TIMESTAMPTZ, &[TEXT, TIMESTAMP]),
        B::imm(50_621, "timezone", TIMETZ, &[TEXT, TIMETZ]),
        B::imm(50_615, "isfinite", BOOL, &[DATE]),
        B::imm(50_616, "isfinite", BOOL, &[TIMESTAMP]),
        B::imm(50_617, "isfinite", BOOL, &[TIMESTAMPTZ]),
        B::imm(50_618, "isfinite", BOOL, &[INTERVAL]),
        B::imm(50_619, "date", DATE, &[TIMESTAMP]),
        B::stable(50_620, "date", DATE, &[TIMESTAMPTZ]),
        B::imm(
            50_622,
            "make_interval",
            INTERVAL,
            &[INT4, INT4, INT4, INT4, INT4, INT4, FLOAT8],
        ),
        B::imm(50_623, "make_date", DATE, &[INT4, INT4, INT4]),
        B::imm(50_624, "make_time", TIME, &[INT4, INT4, FLOAT8]),
        B::imm(
            50_625,
            "make_timestamp",
            TIMESTAMP,
            &[INT4, INT4, INT4, INT4, INT4, FLOAT8],
        ),
        B::stable(
            50_626,
            "make_timestamptz",
            TIMESTAMPTZ,
            &[INT4, INT4, INT4, INT4, INT4, FLOAT8],
        ),
        B::stable(
            50_627,
            "make_timestamptz",
            TIMESTAMPTZ,
            &[INT4, INT4, INT4, INT4, INT4, FLOAT8, TEXT],
        ),
        B::imm(50_628, "to_timestamp", TIMESTAMPTZ, &[FLOAT8]),
        B::stable(50_629, "to_timestamp", TIMESTAMPTZ, &[TEXT, TEXT]),
        B::stable(50_630, "to_date", DATE, &[TEXT, TEXT]),
        B::stable(50_631, "age", INTERVAL, &[TIMESTAMPTZ]),
        B::stable(50_632, "age", INTERVAL, &[TIMESTAMP]),
        B::stable(50_633, "age", INTERVAL, &[TIMESTAMPTZ, TIMESTAMPTZ]),
        B::imm(50_634, "age", INTERVAL, &[TIMESTAMP, TIMESTAMP]),
        B::imm(50_635, "justify_days", INTERVAL, &[INTERVAL]),
        B::imm(50_636, "justify_hours", INTERVAL, &[INTERVAL]),
        B::imm(50_637, "justify_interval", INTERVAL, &[INTERVAL]),
        // ---- Array & set-generating (50_700..) ----
        B::imm(50_701, "array_append", ANYARRAY, &[ANYARRAY, ANYELEMENT]).non_strict(),
        B::imm(50_702, "array_prepend", ANYARRAY, &[ANYELEMENT, ANYARRAY]).non_strict(),
        B::imm(50_703, "array_cat", ANYARRAY, &[ANYARRAY, ANYARRAY]).non_strict(),
        B::imm(50_704, "array_length", INT4, &[ANYARRAY, INT4]),
        B::imm(50_705, "array_lower", INT4, &[ANYARRAY, INT4]),
        B::imm(50_706, "array_upper", INT4, &[ANYARRAY, INT4]),
        B::imm(50_707, "array_position", INT4, &[ANYARRAY, ANYELEMENT]).non_strict(),
        B::imm(
            50_708,
            "array_position",
            INT4,
            &[ANYARRAY, ANYELEMENT, INT4],
        )
        .non_strict(),
        B::imm(50_709, "array_remove", ANYARRAY, &[ANYARRAY, ANYELEMENT]).non_strict(),
        B::imm(
            50_710,
            "array_replace",
            ANYARRAY,
            &[ANYARRAY, ANYELEMENT, ANYELEMENT],
        )
        .non_strict(),
        B::imm(50_711, "array_fill", ANYARRAY, &[ANYELEMENT, INT4_ARR]).non_strict(),
        B::imm(
            50_712,
            "array_fill",
            ANYARRAY,
            &[ANYELEMENT, INT4_ARR, INT4_ARR],
        )
        .non_strict(),
        B::stable(50_713, "array_to_string", TEXT, &[ANYARRAY, TEXT]).non_strict(),
        B::stable(50_714, "array_to_string", TEXT, &[ANYARRAY, TEXT, TEXT]).non_strict(),
        B::imm(50_715, "cardinality", INT4, &[ANYARRAY]),
        B::imm(50_716, "unnest", ANYELEMENT, &[ANYARRAY]).retset(),
        B::imm(50_717, "generate_series", INT4, &[INT4, INT4]).retset(),
        B::imm(50_718, "generate_series", INT4, &[INT4, INT4, INT4]).retset(),
        B::imm(50_719, "generate_series", INT8, &[INT8, INT8]).retset(),
        B::imm(50_720, "generate_series", INT8, &[INT8, INT8, INT8]).retset(),
        B::imm(50_721, "generate_series", NUMERIC, &[NUMERIC, NUMERIC]).retset(),
        B::imm(
            50_722,
            "generate_series",
            NUMERIC,
            &[NUMERIC, NUMERIC, NUMERIC],
        )
        .retset(),
        B::imm(
            50_723,
            "generate_series",
            TIMESTAMP,
            &[TIMESTAMP, TIMESTAMP, INTERVAL],
        )
        .retset(),
        B::stable(
            50_724,
            "generate_series",
            TIMESTAMPTZ,
            &[TIMESTAMPTZ, TIMESTAMPTZ, INTERVAL],
        )
        .retset(),
        B::imm(50_725, "generate_subscripts", INT4, &[ANYARRAY, INT4]).retset(),
        B::imm(50_726, "generate_subscripts", INT4, &[ANYARRAY, INT4, BOOL]).retset(),
        // ---- Crypto & UUID (50_800..) ----
        B::imm(2311, "md5", TEXT, &[TEXT]),
        B::imm(50_801, "md5", TEXT, &[BYTEA]),
        B::volatile(3432, "gen_random_uuid", UUID, &[]),
        B::volatile(50_802, "uuidv7", UUID, &[]),
        B::volatile(50_803, "uuid_generate_v4", UUID, &[]),
        B::imm(50_804, "digest", BYTEA, &[TEXT, TEXT]),
        B::imm(50_805, "digest", BYTEA, &[BYTEA, TEXT]),
        B::volatile(50_806, "gen_random_bytes", BYTEA, &[INT4]),
        B::volatile(50_807, "gen_salt", TEXT, &[TEXT]),
        B::volatile(50_808, "gen_salt", TEXT, &[TEXT, INT4]),
        B::imm(50_809, "crypt", TEXT, &[TEXT, TEXT]),
        B::imm(50_810, "sha224", BYTEA, &[BYTEA]),
        B::imm(50_811, "sha256", BYTEA, &[BYTEA]),
        B::imm(50_812, "sha384", BYTEA, &[BYTEA]),
        B::imm(50_813, "sha512", BYTEA, &[BYTEA]),
        // ---- Network (50_900..) ----
        B::imm(50_901, "abbrev", TEXT, &[INET]),
        B::imm(50_902, "family", INT4, &[INET]),
        B::imm(50_903, "host", TEXT, &[INET]),
        B::imm(50_904, "hostmask", INET, &[INET]),
        B::imm(50_905, "masklen", INT4, &[INET]),
        B::imm(50_906, "netmask", INET, &[INET]),
        B::imm(50_907, "network", CIDR, &[INET]),
        B::imm(50_908, "set_masklen", INET, &[INET, INT4]),
        B::imm(50_909, "set_masklen", CIDR, &[CIDR, INT4]),
        // ---- Full-text search (51_000..) ----
        B::stable(51_001, "to_tsvector", TSVECTOR, &[TEXT]),
        B::imm(51_002, "to_tsvector", TSVECTOR, &[REGCONFIG, TEXT]),
        B::stable(51_024, "to_tsvector", TSVECTOR, &[JSONB]),
        B::imm(51_025, "to_tsvector", TSVECTOR, &[REGCONFIG, JSONB]),
        B::stable(51_003, "to_tsquery", TSQUERY, &[TEXT]),
        B::imm(51_004, "to_tsquery", TSQUERY, &[REGCONFIG, TEXT]),
        B::stable(51_005, "plainto_tsquery", TSQUERY, &[TEXT]),
        B::imm(51_006, "plainto_tsquery", TSQUERY, &[REGCONFIG, TEXT]),
        B::stable(51_007, "phraseto_tsquery", TSQUERY, &[TEXT]),
        B::imm(51_008, "phraseto_tsquery", TSQUERY, &[REGCONFIG, TEXT]),
        B::stable(51_009, "websearch_to_tsquery", TSQUERY, &[TEXT]),
        B::imm(51_010, "websearch_to_tsquery", TSQUERY, &[REGCONFIG, TEXT]),
        B::imm(51_011, "ts_rank", FLOAT4, &[TSVECTOR, TSQUERY]),
        B::imm(51_012, "ts_rank", FLOAT4, &[TSVECTOR, TSQUERY, INT4]),
        B::imm(51_013, "ts_rank_cd", FLOAT4, &[TSVECTOR, TSQUERY]),
        B::imm(51_014, "ts_rank_cd", FLOAT4, &[TSVECTOR, TSQUERY, INT4]),
        B::stable(51_015, "ts_headline", TEXT, &[TEXT, TSQUERY]),
        B::imm(51_016, "ts_headline", TEXT, &[REGCONFIG, TEXT, TSQUERY]),
        B::imm(51_017, "setweight", TSVECTOR, &[TSVECTOR, CHAR]),
        B::imm(51_018, "strip", TSVECTOR, &[TSVECTOR]),
        B::imm(51_019, "tsvector_to_array", TEXT_ARR, &[TSVECTOR]),
        B::imm(51_026, "unnest", RECORD, &[TSVECTOR])
            .retset()
            .with_out_params(
                &[TSVECTOR, TEXT, INT2_ARR, TEXT_ARR],
                &["i", "o", "o", "o"],
                &["tsvector", "lexeme", "positions", "weights"],
            ),
        B::imm(51_020, "numnode", INT4, &[TSQUERY]),
        B::imm(51_021, "tsquery_not", TSQUERY, &[TSQUERY]),
        B::imm(51_022, "tsquery_phrase", TSQUERY, &[TSQUERY, TSQUERY]),
        B::imm(51_023, "tsquery_phrase", TSQUERY, &[TSQUERY, TSQUERY, INT4]),
        // ---- Sequences & pg_* catalog / system / info (51_100..) ----
        B::stable(2077, "current_setting", TEXT, &[TEXT]),
        B::stable(51_101, "current_setting", TEXT, &[TEXT, BOOL]),
        B::volatile(2078, "set_config", TEXT, &[TEXT, TEXT, BOOL]).non_strict(),
        B::volatile(51_102, "nextval", INT8, &[REGCLASS]),
        B::volatile(51_103, "currval", INT8, &[REGCLASS]),
        B::volatile(51_104, "lastval", INT8, &[]),
        B::volatile(51_105, "setval", INT8, &[REGCLASS, INT8]),
        B::volatile(51_106, "setval", INT8, &[REGCLASS, INT8, BOOL]),
        B::stable(51_107, "version", TEXT, &[]),
        B::stable(51_108, "current_database", NAME, &[]),
        B::stable(51_109, "current_schema", NAME, &[]),
        B::stable(51_110, "current_schemas", NAME_ARR, &[BOOL]),
        B::stable(51_111, "format_type", TEXT, &[OID, INT4]).non_strict(),
        B::stable(51_112, "pg_typeof", REGTYPE, &[ANY]).non_strict(),
        B::stable(51_113, "pg_backend_pid", INT4, &[]),
        B::stable(51_114, "pg_postmaster_start_time", TIMESTAMPTZ, &[]),
        B::stable(51_115, "pg_is_in_recovery", BOOL, &[]),
        B::stable(51_116, "pg_current_wal_lsn", TEXT, &[]),
        B::stable(51_117, "pg_last_wal_replay_lsn", TEXT, &[]),
        B::volatile(51_118, "pg_current_xact_id", INT8, &[]),
        B::volatile(51_119, "txid_current", INT8, &[]),
        B::stable(51_120, "pg_trigger_depth", INT4, &[]),
        B::stable(51_121, "pg_basetype", REGTYPE, &[REGTYPE]),
        B::imm(51_122, "pg_encoding_to_char", NAME, &[INT4]),
        B::stable(51_123, "pg_get_userbyid", NAME, &[OID]),
        B::stable(51_124, "pg_get_constraintdef", TEXT, &[OID]),
        B::stable(51_125, "pg_get_constraintdef", TEXT, &[OID, BOOL]),
        B::stable(51_126, "pg_get_expr", TEXT, &[TEXT, OID]),
        B::stable(51_127, "pg_get_expr", TEXT, &[TEXT, OID, BOOL]),
        B::stable(51_128, "pg_get_indexdef", TEXT, &[OID]),
        B::stable(51_129, "pg_get_indexdef", TEXT, &[OID, INT4, BOOL]),
        B::stable(51_130, "pg_get_viewdef", TEXT, &[OID]),
        B::stable(51_131, "pg_get_viewdef", TEXT, &[OID, BOOL]),
        B::stable(51_132, "pg_get_functiondef", TEXT, &[OID]),
        B::stable(51_133, "pg_get_function_arguments", TEXT, &[OID]),
        B::stable(51_134, "pg_get_function_identity_arguments", TEXT, &[OID]),
        B::stable(51_135, "pg_get_function_result", TEXT, &[OID]),
        B::stable(51_136, "pg_get_triggerdef", TEXT, &[OID]),
        B::stable(51_137, "pg_get_triggerdef", TEXT, &[OID, BOOL]),
        B::stable(51_138, "pg_get_ruledef", TEXT, &[OID]),
        B::stable(51_139, "pg_get_partkeydef", TEXT, &[OID]),
        B::stable(51_140, "pg_get_serial_sequence", TEXT, &[TEXT, TEXT]),
        B::stable(51_141, "pg_get_statisticsobjdef_columns", TEXT, &[OID]),
        B::stable(51_142, "pg_table_is_visible", BOOL, &[OID]),
        B::stable(51_143, "pg_type_is_visible", BOOL, &[OID]),
        B::stable(51_144, "pg_function_is_visible", BOOL, &[OID]),
        B::stable(51_145, "pg_collation_is_visible", BOOL, &[OID]),
        B::stable(51_146, "pg_relation_size", INT8, &[REGCLASS]),
        B::stable(51_147, "pg_relation_size", INT8, &[REGCLASS, TEXT]),
        B::stable(51_148, "pg_table_size", INT8, &[REGCLASS]),
        B::stable(51_149, "pg_total_relation_size", INT8, &[REGCLASS]),
        B::stable(51_150, "pg_database_size", INT8, &[OID]),
        B::stable(51_151, "pg_database_size", INT8, &[NAME]),
        B::imm(51_152, "pg_size_pretty", TEXT, &[INT8]),
        B::imm(51_153, "pg_size_pretty", TEXT, &[NUMERIC]),
        B::stable(51_154, "pg_tablespace_location", TEXT, &[OID]),
        B::stable(51_155, "pg_relation_is_publishable", BOOL, &[OID]),
        B::stable(51_156, "pg_relation_is_updatable", INT4, &[REGCLASS, BOOL]),
        B::stable(51_157, "pg_sequence_last_value", INT8, &[REGCLASS]),
        B::stable(51_158, "pg_partition_ancestors", REGCLASS, &[REGCLASS])
            .retset()
            .with_out_params(
                &[REGCLASS, REGCLASS],
                &["i", "o"],
                &["partitionid", "relid"],
            ),
        B::stable(51_159, "obj_description", TEXT, &[OID, NAME]),
        B::stable(51_160, "obj_description", TEXT, &[OID]),
        B::stable(51_161, "col_description", TEXT, &[OID, INT4]),
        B::stable(51_162, "shobj_description", TEXT, &[OID, NAME]),
        B::stable(51_163, "has_table_privilege", BOOL, &[TEXT, TEXT]),
        B::stable(51_164, "has_table_privilege", BOOL, &[OID, TEXT]),
        B::stable(51_165, "has_schema_privilege", BOOL, &[TEXT, TEXT]),
        B::stable(51_166, "has_schema_privilege", BOOL, &[OID, TEXT]),
        B::stable(51_167, "has_database_privilege", BOOL, &[TEXT, TEXT]),
        B::stable(51_168, "has_database_privilege", BOOL, &[OID, TEXT]),
        B::stable(51_169, "has_function_privilege", BOOL, &[TEXT, TEXT]),
        B::stable(51_170, "has_function_privilege", BOOL, &[OID, TEXT]),
        B::stable(51_171, "has_sequence_privilege", BOOL, &[TEXT, TEXT]),
        B::stable(51_172, "has_sequence_privilege", BOOL, &[OID, TEXT]),
        B::stable(51_173, "has_any_column_privilege", BOOL, &[TEXT, TEXT]),
        B::stable(51_174, "has_any_column_privilege", BOOL, &[OID, TEXT]),
        B::stable(51_175, "pg_has_role", BOOL, &[TEXT, TEXT]),
        B::stable(51_176, "pg_has_role", BOOL, &[OID, TEXT]),
        B::volatile(51_177, "pg_sleep", VOID, &[FLOAT8]),
        B::volatile(51_178, "pg_notify", VOID, &[TEXT, TEXT]).non_strict(),
        B::volatile(51_179, "pg_advisory_lock", VOID, &[INT8]),
        B::volatile(51_180, "pg_advisory_lock", VOID, &[INT4, INT4]),
        B::volatile(51_181, "pg_advisory_xact_lock", VOID, &[INT8]),
        B::volatile(51_182, "pg_advisory_xact_lock", VOID, &[INT4, INT4]),
        B::volatile(51_183, "pg_try_advisory_lock", BOOL, &[INT8]),
        B::volatile(51_184, "pg_try_advisory_lock", BOOL, &[INT4, INT4]),
        B::volatile(51_185, "pg_try_advisory_xact_lock", BOOL, &[INT8]),
        B::volatile(51_186, "pg_try_advisory_xact_lock", BOOL, &[INT4, INT4]),
        B::volatile(51_187, "pg_advisory_unlock", BOOL, &[INT8]),
        B::volatile(51_188, "pg_advisory_unlock", BOOL, &[INT4, INT4]),
        B::volatile(51_189, "pg_advisory_unlock_all", VOID, &[]),
        B::stable(51_190, "to_regclass", REGCLASS, &[TEXT]),
        B::stable(51_191, "to_regtype", REGTYPE, &[TEXT]),
        B::stable(51_192, "to_regproc", 24, &[TEXT]),
        B::stable(51_193, "to_regprocedure", 2202, &[TEXT]),
        B::stable(51_194, "to_regnamespace", 4089, &[TEXT]),
        B::stable(51_195, "to_regrole", 4096, &[TEXT]),
        B::stable(51_196, "has_parameter_privilege", BOOL, &[TEXT, TEXT]),
        B::stable(51_197, "has_parameter_privilege", BOOL, &[NAME, TEXT, TEXT]),
        B::stable(51_198, "has_parameter_privilege", BOOL, &[OID, TEXT, TEXT]),
        B::volatile(51_199, "pg_blocking_pids", INT4_ARR, &[INT4]),
        B::volatile(51_200, "pg_control_system", RECORD, &[]).with_out_params(
            &[INT4, INT4, INT8, TIMESTAMPTZ],
            &["o", "o", "o", "o"],
            &[
                "pg_control_version",
                "catalog_version_no",
                "system_identifier",
                "pg_control_last_modified",
            ],
        ),
        B::stable(51_401, "pg_partition_root", REGCLASS, &[REGCLASS]),
        B::stable(51_402, "pg_get_ruledef", TEXT, &[OID, BOOL]),
        B::stable(51_403, "pg_partition_tree", RECORD, &[REGCLASS])
            .retset()
            .with_out_params(
                &[REGCLASS, REGCLASS, REGCLASS, BOOL, INT4],
                &["i", "o", "o", "o", "o"],
                &["rootrelid", "relid", "parentrelid", "isleaf", "level"],
            ),
        B::imm(51_404, "aclexplode", RECORD, &[TEXT_ARR])
            .retset()
            .with_out_params(
                &[TEXT_ARR, OID, OID, TEXT, BOOL],
                &["i", "o", "o", "o", "o"],
                &[
                    "acl",
                    "grantor",
                    "grantee",
                    "privilege_type",
                    "is_grantable",
                ],
            ),
        B::stable(51_405, "acldefault", TEXT_ARR, &[CHAR, OID]),
        // ---- Aggregates (51_200..) ----
        B::agg(51_201, "count", INT8, &[]),
        B::agg(51_202, "count", INT8, &[ANY]),
        B::agg(51_203, "sum", INT8, &[INT2]),
        B::agg(51_204, "sum", INT8, &[INT4]),
        B::agg(51_205, "sum", NUMERIC, &[INT8]),
        B::agg(51_206, "sum", FLOAT4, &[FLOAT4]),
        B::agg(51_207, "sum", FLOAT8, &[FLOAT8]),
        B::agg(51_208, "sum", NUMERIC, &[NUMERIC]),
        B::agg(51_209, "sum", INTERVAL, &[INTERVAL]),
        B::agg(51_210, "avg", NUMERIC, &[INT2]),
        B::agg(51_211, "avg", NUMERIC, &[INT4]),
        B::agg(51_212, "avg", NUMERIC, &[INT8]),
        B::agg(51_213, "avg", FLOAT8, &[FLOAT4]),
        B::agg(51_214, "avg", FLOAT8, &[FLOAT8]),
        B::agg(51_215, "avg", NUMERIC, &[NUMERIC]),
        B::agg(51_216, "avg", INTERVAL, &[INTERVAL]),
        B::agg(51_217, "min", ANYELEMENT, &[ANYELEMENT]),
        B::agg(51_218, "max", ANYELEMENT, &[ANYELEMENT]),
        B::agg(51_219, "bool_and", BOOL, &[BOOL]),
        B::agg(51_220, "bool_or", BOOL, &[BOOL]),
        B::agg(51_221, "every", BOOL, &[BOOL]),
        B::agg(51_222, "bit_and", INT2, &[INT2]),
        B::agg(51_223, "bit_and", INT4, &[INT4]),
        B::agg(51_224, "bit_and", INT8, &[INT8]),
        B::agg(51_225, "bit_or", INT2, &[INT2]),
        B::agg(51_226, "bit_or", INT4, &[INT4]),
        B::agg(51_227, "bit_or", INT8, &[INT8]),
        B::agg(51_228, "bit_xor", INT2, &[INT2]),
        B::agg(51_229, "bit_xor", INT4, &[INT4]),
        B::agg(51_230, "bit_xor", INT8, &[INT8]),
        B::agg(51_231, "array_agg", ANYARRAY, &[ANYNONARRAY]),
        B::agg(51_232, "string_agg", TEXT, &[TEXT, TEXT]),
        B::agg(51_240, "string_agg", BYTEA, &[BYTEA, BYTEA]),
        B::agg(51_233, "percentile_cont", FLOAT8, &[FLOAT8, FLOAT8]),
        B::agg(51_238, "percentile_cont", INTERVAL, &[FLOAT8, INTERVAL]),
        B::agg(51_234, "percentile_cont", FLOAT8_ARR, &[FLOAT8_ARR, FLOAT8]),
        B::agg(
            51_239,
            "percentile_cont",
            INTERVAL_ARR,
            &[FLOAT8_ARR, INTERVAL],
        ),
        B::agg(51_235, "percentile_disc", ANYELEMENT, &[FLOAT8, ANYELEMENT]),
        B::agg(
            51_236,
            "percentile_disc",
            ANYARRAY,
            &[FLOAT8_ARR, ANYELEMENT],
        ),
        B::agg(51_237, "mode", ANYELEMENT, &[ANYELEMENT]),
        // ---- Window functions (51_300..) ----
        B::win(51_301, "row_number", INT8, &[]),
        B::win(51_302, "rank", INT8, &[]),
        B::win(51_303, "dense_rank", INT8, &[]),
        B::win(51_304, "percent_rank", FLOAT8, &[]),
        B::win(51_305, "cume_dist", FLOAT8, &[]),
        B::win(51_306, "ntile", INT4, &[INT4]),
        B::win(51_307, "lag", ANYELEMENT, &[ANYELEMENT]).non_strict(),
        B::win(51_308, "lag", ANYELEMENT, &[ANYELEMENT, INT4]).non_strict(),
        B::win(51_309, "lag", ANYELEMENT, &[ANYELEMENT, INT4, ANYELEMENT]).non_strict(),
        B::win(51_310, "lead", ANYELEMENT, &[ANYELEMENT]).non_strict(),
        B::win(51_311, "lead", ANYELEMENT, &[ANYELEMENT, INT4]).non_strict(),
        B::win(51_312, "lead", ANYELEMENT, &[ANYELEMENT, INT4, ANYELEMENT]).non_strict(),
        B::win(51_313, "first_value", ANYELEMENT, &[ANYELEMENT]).non_strict(),
        B::win(51_314, "last_value", ANYELEMENT, &[ANYELEMENT]).non_strict(),
        B::win(51_315, "nth_value", ANYELEMENT, &[ANYELEMENT, INT4]).non_strict(),
    ]
};

/// Single-entry built-ins that have additional overloads in PostgreSQL (so `'name'::regproc`
/// stays ambiguous and `oid::regproc` schema-qualifies them).
const OVERLOADED: &[&str] = &[
    "lower",
    "quote_literal",
    "quote_nullable",
    "random",
    "upper",
];

/// The functions that turn text or bytes into the values of a type, and back.
struct TypeFunctions {
    /// The type that they take. An array is an `anyarray` for them.
    type_oid: i64,
    /// How their names start.
    prefix: &'static str,
    /// Those that end with `in`, `out`, `recv` and `send`, or 0.
    oids: [i64; 4],
    /// What `in` and `recv` take after the text or bytes.
    more_args: &'static str,
}

const ARRAY_FAMILY: i64 = -1;

const TYPE_FUNCTIONS: &[TypeFunctions] = {
    const fn of(
        type_oid: i64,
        prefix: &'static str,
        oids: [i64; 4],
        more_args: &'static str,
    ) -> TypeFunctions {
        TypeFunctions {
            type_oid,
            prefix,
            oids,
            more_args,
        }
    }
    const MODIFIER: &str = ",oid,integer";
    &[
        of(16, "bool", [1242, 1243, 2436, 2437], ""),
        of(17, "bytea", [1244, 31, 2412, 2413], ""),
        of(18, "char", [1245, 33, 2434, 2435], ""),
        of(19, "name", [34, 35, 2422, 2423], ""),
        of(20, "int8", [460, 461, 2408, 2409], ""),
        of(21, "int2", [38, 39, 2404, 2405], ""),
        of(22, "int2vector", [40, 41, 2410, 2411], ""),
        of(23, "int4", [42, 43, 2406, 2407], ""),
        of(24, "regproc", [44, 45, 2444, 2445], ""),
        of(25, "text", [46, 47, 2414, 2415], ""),
        of(26, "oid", [1798, 1799, 2418, 2419], ""),
        of(28, "xid", [50, 51, 2440, 2441], ""),
        of(30, "oidvector", [54, 55, 2420, 2421], ""),
        of(114, "json_", [321, 322, 323, 324], ""),
        of(650, "cidr_", [1267, 1427, 2498, 2499], ""),
        of(700, "float4", [200, 201, 2424, 2425], ""),
        of(701, "float8", [214, 215, 2426, 2427], ""),
        of(869, "inet_", [910, 911, 2496, 2497], ""),
        of(1042, "bpchar", [1044, 1045, 2430, 2431], MODIFIER),
        of(1043, "varchar", [1046, 1047, 2432, 2433], MODIFIER),
        of(1082, "date_", [1084, 1085, 2468, 2469], ""),
        of(1083, "time_", [1143, 1144, 2470, 2471], MODIFIER),
        of(1114, "timestamp_", [1312, 1313, 2474, 2475], MODIFIER),
        of(1184, "timestamptz_", [1150, 1151, 2476, 2477], MODIFIER),
        of(1186, "interval_", [1160, 1161, 2478, 2479], MODIFIER),
        of(1266, "timetz_", [1350, 1351, 2472, 2473], MODIFIER),
        of(1700, "numeric_", [1701, 1702, 2460, 2461], MODIFIER),
        of(2202, "regprocedure", [2212, 2213, 2446, 2447], ""),
        of(2203, "regoper", [2214, 2215, 2448, 2449], ""),
        of(2204, "regoperator", [2216, 2217, 2450, 2451], ""),
        of(2205, "regclass", [2218, 2219, 2452, 2453], ""),
        of(2206, "regtype", [2220, 2221, 2454, 2455], ""),
        of(RECORD, "record_", [2290, 2291, 2402, 2403], MODIFIER),
        of(ARRAY_FAMILY, "array_", [750, 751, 2400, 2401], MODIFIER),
        of(ANY, "any_", [2294, 2295, 0, 0], ""),
        of(ANYARRAY, "anyarray_", [2296, 2297, 2502, 2503], ""),
        of(2278, "void_", [2298, 2299, 3120, 3121], ""),
        of(2279, "trigger_", [2300, 2301, 0, 0], ""),
        of(ANYELEMENT, "anyelement_", [2312, 2313, 0, 0], ""),
        of(ANYNONARRAY, "anynonarray_", [2777, 2778, 0, 0], ""),
        of(2950, "uuid_", [2952, 2953, 2961, 2962], ""),
        of(ANYENUM, "enum_", [3506, 3507, 3532, 3533], ",oid"),
        of(3614, "tsvector", [3610, 3611, 3639, 3638], ""),
        of(3615, "tsquery", [3612, 3613, 3641, 3640], ""),
        of(3734, "regconfig", [3736, 3737, 3738, 3739], ""),
        of(3769, "regdictionary", [3771, 3772, 3773, 3774], ""),
        of(3802, "jsonb_", [3806, 3804, 3805, 3803], ""),
        of(4072, "jsonpath_", [4001, 4003, 4002, 4004], ""),
        of(4089, "regnamespace", [4084, 4085, 4087, 4088], ""),
        of(4096, "regrole", [4091, 4092, 4094, 4095], ""),
        of(4191, "regcollation", [4187, 4188, 4189, 4190], ""),
        // Types of extensions, which have no fixed OIDs in PostgreSQL.
        of(
            GEOMETRY_OID,
            "geometry_",
            [499_010, 499_011, 499_012, 499_013],
            "",
        ),
        of(
            GEOGRAPHY_OID,
            "geography_",
            [499_014, 499_015, 499_016, 499_017],
            MODIFIER,
        ),
        of(
            VECTOR_OID,
            "vector_",
            [499_018, 499_019, 499_020, 499_021],
            MODIFIER,
        ),
    ]
};

/// `typinput`, `typoutput`, `typreceive` and `typsend` of a type, as `regproc` shows them.
/// `category` is its `typcategory`.
pub(super) fn type_functions(oid: i64, name: &str, category: &str) -> [String; 4] {
    const ENDS: [&str; 4] = ["in", "out", "recv", "send"];
    let oid = match category {
        // These two vectors have their own.
        "A" if !matches!(oid, 22 | 30) => ARRAY_FAMILY,
        "C" => RECORD,
        "E" => ANYENUM,
        _ if oid == 1790 => 25, // refcursor uses textin/textout/textrecv/textsend
        _ if name.starts_with('_') => ARRAY_FAMILY,
        _ => oid,
    };
    match TYPE_FUNCTIONS.iter().find(|f| f.type_oid == oid) {
        Some(f) => std::array::from_fn(|i| match f.oids[i] {
            0 => "-".into(),
            _ => format!("{}{}", f.prefix, ENDS[i]),
        }),
        None => ENDS.map(|_| "-".into()),
    }
}

/// A function of PostgreSQL that `regproc` and `regprocedure` know.
pub(crate) struct KnownBuiltin {
    pub oid: i64,
    pub name: String,
    /// The types of the arguments, as `regprocedure` shows them.
    pub args: String,
    pub is_overloaded: bool,
}

pub(crate) static KNOWN_BUILTINS: LazyLock<Vec<KnownBuiltin>> = LazyLock::new(|| {
    let shown = |oids: &[i64]| {
        let names: Vec<String> = oids
            .iter()
            .map(|&oid| format_pg_type(oid as i32, -1, &[]))
            .collect();
        names.join(",")
    };
    let mut known: Vec<KnownBuiltin> = (BUILTINS.iter())
        .map(|b| KnownBuiltin {
            oid: b.oid,
            name: b.name.into(),
            args: shown(b.args),
            is_overloaded: OVERLOADED.contains(&b.name),
        })
        .collect();
    for f in TYPE_FUNCTIONS {
        let ty = match f.type_oid {
            ARRAY_FAMILY => "anyarray".into(),
            oid => format_pg_type(oid as i32, -1, &[]),
        };
        let ends = [
            ("in", format!("cstring{}", f.more_args)),
            ("out", ty.clone()),
            ("recv", format!("internal{}", f.more_args)),
            ("send", ty),
        ];
        for ((end, args), oid) in ends.into_iter().zip(f.oids) {
            if oid != 0 {
                known.push(KnownBuiltin {
                    oid,
                    name: format!("{}{end}", f.prefix),
                    args,
                    is_overloaded: false,
                });
            }
        }
    }
    known
});

#[cfg(test)]
pub(crate) fn builtin_names() -> impl Iterator<Item = &'static str> {
    BUILTINS.iter().map(|b| b.name)
}

fn type_oid(ty: &FunctionType, enums: &[EnumSchema], domains: &[DomainSchema]) -> i64 {
    match ty.name.as_deref() {
        None => ty.data_type.pg_oid().into(),
        Some(_) if ty.data_type.composite().is_some() => ty.data_type.pg_oid().into(),
        Some("void") => 2278,
        Some("trigger") => 2279,
        Some(name) => {
            let (schema, base) = name.split_once('.').unwrap_or(("public", name));
            let is_this = |e: &EnumSchema| e.name == base && e.schema.eq_ignore_ascii_case(schema);
            if let Some(i) = enums.iter().position(is_this) {
                return enum_type_oid(i);
            }
            if let Some(d) = domains.iter().find(|d| {
                d.name.eq_ignore_ascii_case(base) && d.schema.eq_ignore_ascii_case(schema)
            }) {
                let is_array = matches!(ty.data_type, DataType::Array(_))
                    && !matches!(d.base_type, DataType::Array(_));
                return if is_array {
                    domain_array_type_oid(d.id)
                } else {
                    domain_type_oid(d.id)
                };
            }
            // Functions show the rows of tables as records.
            if matches!(ty.data_type, DataType::Array(_)) {
                2287
            } else {
                2249
            }
        }
    }
}

pub(super) fn pg_proc<V: KvView + ?Sized>(view: &V) -> SqlResult<VirtualTable> {
    let array = |t| DataType::Array(Box::new(t));
    let columns = vec![
        col("oid", DataType::Int4),
        col("proname", DataType::Text),
        col("pronamespace", DataType::Int4),
        col("proowner", DataType::Int4),
        col("prolang", DataType::Int4),
        col("procost", DataType::Float4),
        col("prorows", DataType::Float4),
        col("provariadic", DataType::Int4),
        col("prosupport", DataType::Text),
        col("prokind", DataType::Text),
        col("prosecdef", DataType::Bool),
        col("proleakproof", DataType::Bool),
        col("proisstrict", DataType::Bool),
        col("proretset", DataType::Bool),
        col("provolatile", DataType::Text),
        col("proparallel", DataType::Text),
        col("pronargs", DataType::Int2),
        col("pronargdefaults", DataType::Int2),
        col("prorettype", DataType::Int4),
        col("proargtypes", array(DataType::Int4)),
        col("proallargtypes", array(DataType::Int4)),
        col("proargmodes", array(DataType::Text)),
        col("proargnames", array(DataType::Text)),
        col("proargdefaults", DataType::Text),
        col("protrftypes", array(DataType::Int4)),
        col("prosrc", DataType::Text),
        col("probin", DataType::Text),
        col("prosqlbody", DataType::Text),
        col("proconfig", array(DataType::Text)),
        col("proacl", array(DataType::Text)),
    ];
    let text = |s: &str| Value::Text(s.into());
    let count = |n: usize| Value::Int64(n as i64);
    let mut rows = Vec::with_capacity(BUILTINS.len());
    for b in BUILTINS {
        let types = b.args.iter().map(|&oid| Value::Int64(oid));
        rows.push(vec![
            Value::Int64(b.oid),
            text(b.name),
            Value::Int64(11),
            Value::Int64(10),
            Value::Int64(12),
            Value::Float64(1.0),
            Value::Float64(if b.retset { 1000.0 } else { 0.0 }),
            Value::Int64(b.variadic),
            text("-"),
            text(b.kind),
            Value::Bool(false),
            Value::Bool(false),
            Value::Bool(b.strict),
            Value::Bool(b.retset),
            text(b.volatile),
            text(if b.volatile == "v" { "r" } else { "s" }),
            count(b.args.len()),
            Value::Int64(0),
            Value::Int64(b.ret),
            Value::Array(types.collect()),
            match b.all_arg_types {
                Some(all) => Value::Array(all.iter().map(|&oid| Value::Int64(oid)).collect()),
                None => Value::Null,
            },
            match b.arg_modes {
                Some(modes) => Value::Array(modes.iter().map(|m| text(m)).collect()),
                None => Value::Null,
            },
            match b.arg_names {
                Some(names) => Value::Array(names.iter().map(|n| text(n)).collect()),
                None => Value::Null,
            },
            Value::Null,
            Value::Null,
            text(b.name),
            Value::Null,
            Value::Null,
            Value::Null,
            Value::Null,
        ]);
    }
    let enums = list_enums(view)?;
    let domains = list_domains(view)?;
    for f in list_functions(view)? {
        let oid_of = |ty: &FunctionType| Value::Int64(type_oid(ty, &enums, &domains));
        let inputs: Vec<_> = f.inputs().collect();
        let variadic = inputs
            .last()
            .filter(|a| a.mode == FunctionArgMode::Variadic);
        let variadic = match variadic.map(|a| &a.ty.data_type) {
            Some(DataType::Array(item)) => item.pg_oid().into(),
            _ => 0,
        };
        let mode = |mode| {
            text(match mode {
                FunctionArgMode::In => "i",
                FunctionArgMode::Out => "o",
                FunctionArgMode::InOut => "b",
                FunctionArgMode::Variadic => "v",
                FunctionArgMode::Table => "t",
            })
        };
        // As in PostgreSQL, these are only there if they say more than `proargtypes`.
        let has_modes = f.args.iter().any(|a| a.mode != FunctionArgMode::In);
        let all = |of: &dyn Fn(&crate::ast::FunctionArg) -> Value| match has_modes {
            true => Value::Array(f.args.iter().map(of).collect()),
            false => Value::Null,
        };
        let has_names = f.args.iter().any(|a| a.name.is_some());
        let names = f.args.iter().map(|a| text(a.name.as_deref().unwrap_or("")));
        let settings = &f.options.settings;
        let settings_text = settings
            .iter()
            .map(|(n, v)| Value::Text(format!("{n}={v}")));
        let returns_set = f.returns_set();
        rows.push(vec![
            Value::Int64(function_oid(f.id)),
            text(&f.name),
            Value::Int64(schema_oid(view, &f.schema)),
            Value::Int64(10),
            Value::Int64(if f.language == "sql" { 14 } else { PLPGSQL_OID }),
            Value::Float64(100.0),
            Value::Float64(if returns_set { 1000.0 } else { 0.0 }),
            Value::Int64(variadic),
            text("-"),
            text(match f.kind {
                FunctionKind::Function => "f",
                FunctionKind::Procedure => "p",
            }),
            Value::Bool(f.options.security_definer),
            Value::Bool(f.options.leakproof),
            Value::Bool(f.options.strict),
            Value::Bool(returns_set),
            text(match f.options.volatility {
                Volatility::Volatile => "v",
                Volatility::Stable => "s",
                Volatility::Immutable => "i",
            }),
            text(match f.options.parallel {
                ParallelSafety::Unsafe => "u",
                ParallelSafety::Restricted => "r",
                ParallelSafety::Safe => "s",
            }),
            count(inputs.len()),
            count(inputs.iter().filter(|a| a.default.is_some()).count()),
            oid_of(f.returns.ty()),
            Value::Array(inputs.iter().map(|a| oid_of(&a.ty)).collect()),
            all(&|a| oid_of(&a.ty)),
            all(&|a| mode(a.mode)),
            match has_names {
                true => Value::Array(names.collect()),
                false => Value::Null,
            },
            Value::Null,
            Value::Null,
            text(&f.body),
            Value::Null,
            Value::Null,
            match settings.is_empty() {
                true => Value::Null,
                false => Value::Array(settings_text.collect()),
            },
            Value::Null,
        ]);
    }
    Ok(VirtualTable { columns, rows })
}

#[cfg(test)]
mod tests {
    use std::collections::HashSet;

    use super::*;
    use crate::builtins::{is_builtin, is_volatile_builtin};
    use crate::pg_catalog::is_known_base_type_oid;

    #[test]
    fn builtin_oids_and_signatures_are_unique_and_valid() {
        let mut oids = HashSet::new();
        for f in KNOWN_BUILTINS.iter() {
            assert!(
                f.oid > 0 && f.oid < function_oid(0),
                "builtin `{}` OID {} must be in 1..{}",
                f.name,
                f.oid,
                function_oid(0)
            );
            assert!(
                oids.insert(f.oid),
                "duplicate OID {} in KNOWN_BUILTINS (name=`{}`)",
                f.oid,
                f.name
            );
        }

        let mut sigs = HashSet::new();
        for b in BUILTINS {
            assert!(
                is_builtin(b.name),
                "pg_proc builtin `{}` must be recognized by is_builtin()",
                b.name
            );
            assert!(
                matches!(b.kind, "f" | "a" | "w"),
                "invalid prokind `{}` for `{}`",
                b.kind,
                b.name
            );
            assert!(
                matches!(b.volatile, "i" | "s" | "v"),
                "invalid provolatile `{}` for `{}`",
                b.volatile,
                b.name
            );
            assert_eq!(
                b.volatile == "v",
                is_volatile_builtin(b.name),
                "provolatile mismatch for `{}`: pg_proc has '{}', is_volatile_builtin={}",
                b.name,
                b.volatile,
                is_volatile_builtin(b.name)
            );
            assert!(
                is_known_base_type_oid(b.ret),
                "prorettype {} for `{}` is missing from pg_type",
                b.ret,
                b.name
            );
            for &arg in b.args {
                assert!(
                    is_known_base_type_oid(arg),
                    "proargtypes element {} for `{}` is missing from pg_type",
                    arg,
                    b.name
                );
            }
            assert!(
                sigs.insert((b.name, b.args)),
                "duplicate signature in BUILTINS: `{}({:?})`",
                b.name,
                b.args
            );
        }
    }
}
