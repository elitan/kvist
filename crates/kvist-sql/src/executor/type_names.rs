//! The type that a text like `character varying(20)[]` means, for `'..'::regtype`.

use super::*;
use crate::pg_catalog::{
    base_type_oid, domain_array_type_oid, domain_type_oid, enum_array_type_oid, enum_type_oid,
};

impl Session {
    /// The OID of the type with this name, or of a number in a text.
    pub(super) fn type_oid(&self, text: &str, enums: &[EnumSchema]) -> SqlResult<i64> {
        self.type_oid_lookup(text, enums, true)
    }

    pub(super) fn type_oid_lookup(
        &self,
        text: &str,
        enums: &[EnumSchema],
        allow_oid: bool,
    ) -> SqlResult<i64> {
        if text.bytes().filter(|&b| b == b'"').count() % 2 != 0 {
            return Err(SqlError::syntax(format!(
                "unterminated quoted identifier in \"{text}\""
            )));
        }
        if allow_oid && let Ok(oid) = text.trim().trim_matches('"').parse::<i64>() {
            return Ok(oid);
        }
        let (name, modifiers) = split_modifiers(text)?;
        let (item, is_array) = match name.strip_suffix("[]") {
            Some(item) => (item.trim_end(), true),
            None => (name.as_str(), false),
        };
        // Only in quotes is this not `character`.
        let is_quoted_char = item == "\"char\"";
        let item = item.trim_matches('"').to_ascii_lowercase();
        let base = item.strip_prefix("pg_catalog.").unwrap_or(&item);
        let base = base.strip_prefix("public.").unwrap_or(base);
        let base = match base.trim_matches('"') {
            _ if is_quoted_char => "char",
            "float" => float_type(modifiers.as_deref())?,
            base => without_alias(base),
        };
        let own = || -> SqlResult<Option<i64>> {
            if let Some(found) = self.find_enum(&item)? {
                let is_found = |e: &EnumSchema| {
                    e.schema.eq_ignore_ascii_case(&found.schema)
                        && e.name.eq_ignore_ascii_case(&found.name)
                };
                let position = enums.iter().position(is_found);
                return Ok(position.map(|i| match is_array {
                    true => enum_array_type_oid(i),
                    false => enum_type_oid(i),
                }));
            }
            if let Some(found) = self.find_domain_in_search_path(&item)? {
                return Ok(Some(match is_array {
                    true => domain_array_type_oid(found.id),
                    false => domain_type_oid(found.id),
                }));
            }
            let composite = self.find_composite(&item)?;
            Ok(composite.map(|ty| {
                crate::composite::composite_type(ty, is_array)
                    .pg_oid()
                    .into()
            }))
        };
        // Only with this schema does an own type come first.
        let mut found = match item.starts_with("public.") {
            true => own()?,
            false => None,
        };
        let built_in = match found {
            Some(_) => None,
            None => base_type_oid(base, is_array),
        };
        if let (Some(_), Some(modifiers)) = (built_in, &modifiers) {
            check_modifiers(base, modifiers)?;
        }
        found = found.or(built_in);
        if found.is_none() {
            found = own()?;
        }
        match found {
            None => Err(SqlError::Pg {
                code: "42704",
                message: format!("type \"{}\" does not exist", name.trim_matches('"')),
            }),
            Some(_) if built_in.is_none() && modifiers.is_some() => Err(no_modifiers(&item)),
            Some(oid) => Ok(oid),
        }
    }
}

/// `timestamp(3) with time zone` as `timestamp with time zone` and `3`, with one space between words.
fn split_modifiers(text: &str) -> SqlResult<(String, Option<String>)> {
    let words = |text: &str| match text.contains('"') {
        true => text.trim().to_string(),
        false => text.split_whitespace().collect::<Vec<_>>().join(" "),
    };
    // A bracket in quotes is a part of the name.
    let unquoted = text.rfind('"').map_or(0, |i| i + 1);
    let Some(open) = text[unquoted..].find('(').map(|i| unquoted + i) else {
        return Ok((words(text), None));
    };
    let (start, rest) = (&text[..open], &text[open + 1..]);
    let Some((modifiers, end)) = rest.split_once(')') else {
        return Err(SqlError::syntax("syntax error at end of input"));
    };
    let (item, array) = match end.trim().strip_suffix("[]") {
        Some(item) => (item, "[]"),
        None => (end, ""),
    };
    let zone = words(item).to_ascii_lowercase();
    if !matches!(&*zone, "" | "with time zone" | "without time zone") {
        return Err(SqlError::syntax(format!(
            "syntax error at or near \"{zone}\""
        )));
    }
    let name = words(&format!("{start} {zone}")) + array;
    Ok((name, Some(modifiers.trim().to_string())))
}

/// The name in the catalog of a type that has more than one.
fn without_alias(name: &str) -> &str {
    match name {
        "boolean" => "bool",
        "smallint" => "int2",
        "int" | "integer" => "int4",
        "bigint" => "int8",
        "real" => "float4",
        "double precision" => "float8",
        "decimal" | "dec" => "numeric",
        "char" | "character" => "bpchar",
        "character varying" | "char varying" => "varchar",
        "time without time zone" => "time",
        "time with time zone" => "timetz",
        "timestamp without time zone" => "timestamp",
        "timestamp with time zone" => "timestamptz",
        name => name,
    }
}

fn no_modifiers(name: &str) -> SqlError {
    SqlError::syntax(format!("type modifier is not allowed for type \"{name}\""))
}

fn out_of_range(message: impl Into<String>) -> SqlError {
    SqlError::Pg {
        code: "22023",
        message: message.into(),
    }
}

fn numbers(modifiers: &str) -> SqlResult<Vec<i64>> {
    let number = |text: &str| {
        let text = text.trim();
        (text.parse()).map_err(|_| SqlError::syntax(format!("syntax error at or near \"{text}\"")))
    };
    modifiers.split(',').map(number).collect()
}

/// `float` is one of two types, depending on its precision in bits.
fn float_type(modifiers: Option<&str>) -> SqlResult<&'static str> {
    let Some(modifiers) = modifiers else {
        return Ok("float8");
    };
    match numbers(modifiers)?[..] {
        [1..=24] => Ok("float4"),
        [25..=53] => Ok("float8"),
        [n] if n < 1 => Err(out_of_range(
            "precision for type float must be at least 1 bit",
        )),
        [_] => Err(out_of_range(
            "precision for type float must be less than 54 bits",
        )),
        _ => Err(SqlError::syntax("syntax error at or near \",\"")),
    }
}

/// Check the numbers after a built-in type. They have no part in the OID.
fn check_modifiers(name: &str, modifiers: &str) -> SqlResult<()> {
    match name {
        "float4" | "float8" => Ok(()),
        // Theirs are not only numbers.
        "geometry" | "geography" => Ok(()),
        "numeric" => match numbers(modifiers)?[..] {
            [1..=1000] | [1..=1000, -1000..=1000] => Ok(()),
            [precision] | [precision, _] if !(1..=1000).contains(&precision) => Err(out_of_range(
                format!("NUMERIC precision {precision} must be between 1 and 1000"),
            )),
            [_, scale] => Err(out_of_range(format!(
                "NUMERIC scale {scale} must be between -1000 and 1000"
            ))),
            _ => Err(out_of_range("invalid NUMERIC type modifier")),
        },
        "varchar" | "bpchar" | "vector" => match numbers(modifiers)?[..] {
            [n] if n > 0 => Ok(()),
            [_] => Err(out_of_range(format!(
                "length for type {name} must be at least 1"
            ))),
            _ => Err(SqlError::syntax("syntax error at or near \",\"")),
        },
        "time" | "timetz" | "timestamp" | "timestamptz" | "interval" => {
            match numbers(modifiers)?[..] {
                [n] if n >= 0 => Ok(()),
                _ => Err(SqlError::syntax("invalid precision")),
            }
        }
        _ => Err(no_modifiers(name)),
    }
}
