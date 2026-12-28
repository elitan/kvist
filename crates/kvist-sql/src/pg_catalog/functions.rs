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

/// A few of the built-in functions, for clients that look one up by its name: OID, name, type of
/// the result, those of the arguments, volatility, and whether it is strict.
type Builtin = (
    i64,
    &'static str,
    DataType,
    &'static [DataType],
    &'static str,
    bool,
);

const BUILTINS: &[Builtin] = {
    use DataType::{Bool, Float8, Int4, Jsonb, Text, Timestamptz, Uuid};
    &[
        (870, "lower", Text, &[Text], "i", true),
        (871, "upper", Text, &[Text], "i", true),
        (1282, "quote_ident", Text, &[Text], "i", true),
        (1283, "quote_literal", Text, &[Text], "i", true),
        (1289, "quote_nullable", Text, &[Text], "i", false),
        (1299, "now", Timestamptz, &[], "s", true),
        (1317, "length", Int4, &[Text], "i", true),
        (1598, "random", Float8, &[], "v", true),
        (2077, "current_setting", Text, &[Text], "s", true),
        (2078, "set_config", Text, &[Text, Text, Bool], "v", false),
        (2284, "regexp_replace", Text, &[Text, Text, Text], "i", true),
        (
            2285,
            "regexp_replace",
            Text,
            &[Text, Text, Text, Text],
            "i",
            true,
        ),
        (2311, "md5", Text, &[Text], "i", true),
        (3432, "gen_random_uuid", Uuid, &[], "v", true),
        (3540, "format", Text, &[Text], "s", false),
        (3787, "to_jsonb", Jsonb, &[Text], "s", true),
    ]
};

/// These have more variants in PostgreSQL than in `BUILTINS`.
const OVERLOADED: &[&str] = &[
    "current_setting",
    "format",
    "length",
    "lower",
    "md5",
    "quote_literal",
    "quote_nullable",
    "random",
    "regexp_replace",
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

const ANYARRAY: i64 = 2277;
const ANYENUM: i64 = 3500;
const RECORD: i64 = 2249;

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
        of(ANYARRAY, "array_", [750, 751, 2400, 2401], MODIFIER),
        of(2278, "void_", [2298, 2299, 3120, 3121], ""),
        of(2279, "trigger_", [2300, 2301, 0, 0], ""),
        of(2950, "uuid_", [2952, 2953, 2961, 2962], ""),
        of(ANYENUM, "enum_", [3506, 3507, 3532, 3533], ",oid"),
        of(3614, "tsvector", [3610, 3611, 3639, 3638], ""),
        of(3615, "tsquery", [3612, 3613, 3641, 3640], ""),
        of(3734, "regconfig", [3736, 3737, 3738, 3739], ""),
        of(3769, "regdictionary", [3771, 3772, 3773, 3774], ""),
        of(3802, "jsonb_", [3806, 3804, 3805, 3803], ""),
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
        "A" if !matches!(oid, 22 | 30) => ANYARRAY,
        "C" => RECORD,
        "E" => ANYENUM,
        _ if oid == 1790 => 25, // refcursor uses textin/textout/textrecv/textsend
        _ if name.starts_with('_') => ANYARRAY,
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
    let shown = |types: &[DataType]| {
        let names: Vec<String> = types.iter().map(DataType::pg_display_name).collect();
        names.join(",")
    };
    let mut known: Vec<KnownBuiltin> = (BUILTINS.iter())
        .map(|(oid, name, _, args, ..)| KnownBuiltin {
            oid: *oid,
            name: (*name).into(),
            args: shown(args),
            is_overloaded: OVERLOADED.contains(name),
        })
        .collect();
    for f in TYPE_FUNCTIONS {
        let ty = match f.type_oid {
            ANYARRAY => "anyarray".into(),
            ANYENUM => "anyenum".into(),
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
    BUILTINS.iter().map(|(_, name, ..)| *name)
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
    let mut rows = Vec::new();
    for (oid, name, result, args, volatility, is_strict) in BUILTINS {
        let types = args.iter().map(|t| Value::Int64(t.pg_oid().into()));
        rows.push(vec![
            Value::Int64(*oid),
            text(name),
            Value::Int64(11),
            Value::Int64(10),
            Value::Int64(12),
            Value::Float64(1.0),
            Value::Float64(0.0),
            Value::Int64(0),
            text("-"),
            text("f"),
            Value::Bool(false),
            Value::Bool(false),
            Value::Bool(*is_strict),
            Value::Bool(false),
            text(volatility),
            text("s"),
            count(args.len()),
            Value::Int64(0),
            Value::Int64(result.pg_oid().into()),
            Value::Array(types.collect()),
            Value::Null,
            Value::Null,
            Value::Null,
            Value::Null,
            Value::Null,
            text(name),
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
