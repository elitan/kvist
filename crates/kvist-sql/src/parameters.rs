//! The settings of PostgreSQL that clients send: which ones there are, and the values they can have
//! here. What a value does is up to the session.

use std::collections::HashMap;
use std::sync::LazyLock;

use crate::error::{SqlError, SqlResult};
use crate::time_zone;

/// Those that clients hear about whenever they change (`ParameterStatus`), as PostgreSQL 18 spells
/// them.
pub(crate) const REPORTED: [&str; 9] = [
    "application_name",
    "client_encoding",
    "DateStyle",
    "default_transaction_read_only",
    "in_hot_standby",
    "IntervalStyle",
    "search_path",
    "standard_conforming_strings",
    "TimeZone",
];

// The next ones change how PostgreSQL works or what it logs, but never a result, so nothing is lost
// if they do nothing.

/// `on` or `off`.
const BOOLEANS: &str = "
    check_function_bodies debug_pretty_print debug_print_parse debug_print_plan
    debug_print_rewritten default_transaction_deferrable enable_async_append enable_bitmapscan
    enable_distinct_reordering enable_gathermerge enable_group_by_reordering enable_hashagg
    enable_hashjoin enable_incremental_sort enable_indexonlyscan enable_indexscan
    enable_material enable_memoize enable_mergejoin enable_nestloop enable_parallel_append
    enable_parallel_hash enable_partition_pruning enable_partitionwise_aggregate
    enable_partitionwise_join enable_presorted_aggregate enable_self_join_elimination
    enable_seqscan enable_sort enable_tidscan escape_string_warning geqo jit
    jit_debugging_support jit_dump_bitcode jit_expressions jit_profiling_support
    jit_tuple_deforming log_disconnections log_duration log_executor_stats log_lock_failures
    log_lock_waits log_parser_stats log_planner_stats log_replication_commands
    log_statement_stats parallel_leader_participation synchronize_seqscans track_activities
    track_cost_delay_timing track_counts track_io_timing track_wal_io_timing
    update_process_title vacuum_truncate wal_init_zero wal_recycle";

/// Numbers without a unit.
const NUMBERS: &str = "
    commit_delay commit_siblings cpu_index_tuple_cost cpu_operator_cost cpu_tuple_cost
    cursor_tuple_fraction default_statistics_target effective_io_concurrency from_collapse_limit
    geqo_effort geqo_generations geqo_pool_size geqo_seed geqo_selection_bias geqo_threshold
    hash_mem_multiplier jit_above_cost jit_inline_above_cost jit_optimize_above_cost
    join_collapse_limit log_statement_sample_rate log_transaction_sample_rate
    maintenance_io_concurrency max_parallel_maintenance_workers max_parallel_workers
    max_parallel_workers_per_gather parallel_setup_cost parallel_tuple_cost random_page_cost
    recursive_worktable_factor seq_page_cost tcp_keepalives_count vacuum_cost_limit
    vacuum_cost_page_dirty vacuum_cost_page_hit vacuum_cost_page_miss vacuum_failsafe_age
    vacuum_freeze_min_age vacuum_freeze_table_age vacuum_max_eager_freeze_failure_rate
    vacuum_multixact_failsafe_age vacuum_multixact_freeze_min_age
    vacuum_multixact_freeze_table_age";

/// Numbers that can have one of `SIZE_UNITS`.
const SIZES: &str = "
    backend_flush_after effective_cache_size gin_pending_list_limit io_combine_limit
    log_parameter_max_length log_parameter_max_length_on_error log_temp_files
    logical_decoding_work_mem maintenance_work_mem max_stack_depth min_parallel_index_scan_size
    min_parallel_table_scan_size temp_buffers temp_file_limit vacuum_buffer_usage_limit
    wal_skip_threshold work_mem";

/// Numbers that can have one of `TIME_UNITS`.
const TIMES: &str = "
    deadlock_timeout log_min_duration_sample log_min_duration_statement tcp_keepalives_idle
    tcp_keepalives_interval tcp_user_timeout vacuum_cost_delay";

/// Anything.
const TEXTS: &str = "
    default_table_access_method log_connections";

const SIZE_UNITS: [&str; 5] = ["B", "kB", "MB", "GB", "TB"];
const TIME_UNITS: [&str; 6] = ["us", "ms", "s", "min", "h", "d"];

const LOG_LEVELS: &str =
    "debug5 debug4 debug3 debug2 debug1 debug info notice warning error log fatal panic";

/// Settings with a list of values.
const CHOICES: [(&str, &str); 13] = [
    ("compute_query_id", "auto regress on off"),
    ("constraint_exclusion", "partition on off"),
    ("debug_parallel_query", "off on regress"),
    ("default_toast_compression", "pglz lz4"),
    ("file_copy_method", "copy clone"),
    ("log_error_verbosity", "terse default verbose"),
    ("log_min_error_statement", LOG_LEVELS),
    ("log_min_messages", LOG_LEVELS),
    ("log_statement", "none ddl mod all"),
    (
        "plan_cache_mode",
        "auto force_generic_plan force_custom_plan",
    ),
    ("stats_fetch_consistency", "none cache snapshot"),
    ("track_functions", "none pl all"),
    ("wal_compression", "pglz lz4 zstd on off"),
];

/// PostgreSQL has these, and who sets one when it connects counts on it.
const NOT_SUPPORTED: &str = "
    array_nulls backslash_quote createrole_self_grant default_tablespace exit_on_error
    gin_fuzzy_search_limit icu_validation_level idle_session_timeout local_preload_libraries
    password_encryption quote_all_identifiers restrict_nonsystem_relation_kind scram_iterations
    session_replication_role temp_tablespaces timezone_abbreviations transaction_deferrable
    transaction_isolation transaction_read_only transform_null_equals
    wal_sender_timeout xmlbinary xmloption";

/// What a setting that does nothing can be set to.
#[derive(Clone, Copy)]
enum Kind {
    Boolean,
    /// With one of these units, or none.
    Number(&'static [&'static str]),
    Choice(&'static str),
    Text,
    NotSupported,
}

/// Looked up for every row of a query with `set_config`.
static KINDS: LazyLock<HashMap<&str, Kind>> = LazyLock::new(|| {
    let lists = [
        (BOOLEANS, Kind::Boolean),
        (NUMBERS, Kind::Number(&[])),
        (SIZES, Kind::Number(&SIZE_UNITS)),
        (TIMES, Kind::Number(&TIME_UNITS)),
        (TEXTS, Kind::Text),
        (NOT_SUPPORTED, Kind::NotSupported),
    ];
    (lists.into_iter())
        .flat_map(|(names, kind)| names.split_whitespace().map(move |name| (name, kind)))
        .chain(CHOICES.map(|(name, values)| (name, Kind::Choice(values))))
        .collect()
});

/// Is this a setting that does nothing?
pub(crate) fn is_without_effect(name: &str) -> bool {
    (KINDS.get(name)).is_some_and(|kind| !matches!(kind, Kind::NotSupported))
}

/// Why a client cannot choose the setting `name` when it connects.
pub(crate) fn not_at_startup(name: &str) -> SqlError {
    match KINDS.get(name) {
        Some(Kind::NotSupported) => {
            SqlError::feature_not_supported(format!("parameter \"{name}\" is not supported"))
        }
        _ => unrecognized(name),
    }
}

fn error(code: &'static str, message: String) -> SqlError {
    SqlError::Pg { code, message }
}

fn unrecognized(name: &str) -> SqlError {
    error(
        "42704",
        format!("unrecognized configuration parameter \"{name}\""),
    )
}

pub(crate) fn invalid(name: &str, value: &str) -> SqlError {
    error(
        "22023",
        format!("invalid value for parameter \"{name}\": \"{value}\""),
    )
}

/// PostgreSQL has this value, but what a client reads would not be what it asked for.
fn unsupported(name: &str, value: &str) -> SqlError {
    SqlError::feature_not_supported(format!("parameter \"{name}\" cannot be \"{value}\" here"))
}

/// Is this a name that a client can make up, like `app.user`?
pub(crate) fn check_custom_name(name: &str) -> SqlResult<()> {
    let is_word = |part: &str| {
        part.starts_with(|c: char| c.is_alphabetic() || c == '_')
            && (part.chars()).all(|c| c.is_alphanumeric() || matches!(c, '_' | '$'))
    };
    if name.split('.').all(is_word) {
        return Ok(());
    }
    let message = format!("invalid configuration parameter name \"{name}\"");
    Err(error("42602", message).with_detail(
        "Custom parameter names must be two or more simple identifiers separated by dots.",
    ))
}

/// The value as `SHOW` has it, for a setting that is not `DEFAULT`. `name` is in lower case.
///
/// Fails for what PostgreSQL does not accept, and for what would make clients misread results.
pub(crate) fn check_value(name: &str, value: &str) -> SqlResult<String> {
    let known = match name {
        "client_encoding" => return client_encoding(value),
        "datestyle" => return date_style(value),
        "intervalstyle" => one_of(
            "IntervalStyle",
            value,
            &["postgres"],
            &["postgres_verbose", "sql_standard", "iso_8601"],
        )?,
        "bytea_output" => one_of(name, value, &["hex"], &["escape"])?,
        "client_min_messages" => one_of(
            name,
            value,
            &[
                "debug5", "debug4", "debug3", "debug2", "debug1", "debug", "log", "info", "notice",
                "warning", "error",
            ],
            &[],
        )?,
        "standard_conforming_strings" => match boolean(name, value)? {
            "off" => return Err(unsupported(name, value)),
            on => on,
        },
        "default_transaction_read_only" => boolean(name, value)?,
        "row_security" => choice(name, value, "on off force")?,
        "role" => {
            let trimmed = value.trim().trim_matches('\'').trim();
            if trimmed.is_empty() || trimmed.eq_ignore_ascii_case("none") {
                return Ok("none".into());
            }
            return Ok(trimmed.to_string());
        }
        "synchronous_commit" => choice(name, value, "local remote_write remote_apply on off")?,
        "default_transaction_isolation" => match value.to_ascii_lowercase().as_str() {
            "serializable" => "serializable",
            "repeatable read" => "repeatable read",
            // Never weaker than what was asked for.
            "read committed" | "read uncommitted" => "read committed",
            _ => return Err(invalid(name, value)),
        },
        "timezone" => {
            if time_zone::has_posix_summer_time(value) {
                return Err(unsupported("TimeZone", value));
            }
            return time_zone::canonical_name(value).ok_or_else(|| invalid("TimeZone", value));
        }
        "extra_float_digits" => return float_digits(name, value),
        "server_version"
        | "server_version_num"
        | "server_encoding"
        | "integer_datetimes"
        | "is_superuser"
        | "in_hot_standby"
        | "max_identifier_length"
        | "block_size" => {
            let message = format!("parameter \"{name}\" cannot be changed");
            return Err(error("55P02", message));
        }
        "max_connections"
        | "max_locks_per_transaction"
        | "max_prepared_transactions"
        | "wal_level" => {
            let message =
                format!("parameter \"{name}\" cannot be changed without restarting the server");
            return Err(error("55P02", message));
        }
        _ => match KINDS.get(name) {
            Some(Kind::Boolean) => boolean(name, value)?,
            Some(Kind::Number(units)) => number(name, value, units)?,
            Some(Kind::Choice(values)) => choice(name, value, values)?,
            Some(Kind::Text | Kind::NotSupported) | None => value,
        },
    };
    Ok(known.to_string())
}

/// A number with one of `units`, if there are any, or without.
fn number<'a>(name: &str, value: &'a str, units: &[&str]) -> SqlResult<&'a str> {
    let value = value.trim();
    let unit = units
        .iter()
        .filter(|u| value.ends_with(*u))
        .max_by_key(|u| u.len());
    let digits = value
        .strip_suffix(unit.unwrap_or(&""))
        .unwrap_or(value)
        .trim_end();
    match digits.parse::<f64>() {
        Ok(n) if n.is_finite() => Ok(value),
        _ => Err(invalid(name, value)),
    }
}

/// One of `values`. Where these are more than `on` and `off`, other words for the two still work.
fn choice(name: &str, value: &str, values: &'static str) -> SqlResult<&'static str> {
    let found = values.split(' ').find(|v| v.eq_ignore_ascii_case(value));
    match boolean(name, value) {
        Ok(word) if found.is_none() && values.split(' ').any(|v| v == word) => Ok(word),
        _ => found.ok_or_else(|| invalid(name, value)),
    }
}

/// One of the values in `supported`, or an error, which tells apart those that PostgreSQL has.
fn one_of(
    name: &str,
    value: &str,
    supported: &[&'static str],
    others: &[&str],
) -> SqlResult<&'static str> {
    let is_it = |v: &&str| v.eq_ignore_ascii_case(value);
    if let Some(found) = supported.iter().copied().find(|v| is_it(v)) {
        return Ok(found);
    }
    Err(match others.iter().any(is_it) {
        true => unsupported(name, value),
        false => invalid(name, value),
    })
}

/// Words can be cut short as long as it is clear which one it is.
fn boolean(name: &str, value: &str) -> SqlResult<&'static str> {
    let value = value.to_ascii_lowercase();
    let is = |word: &str| !value.is_empty() && word.starts_with(&value);
    if value == "1" || value == "on" || is("true") || is("yes") {
        return Ok("on");
    }
    if value == "0" || value.len() > 1 && is("off") || is("false") || is("no") {
        return Ok("off");
    }
    Err(error(
        "22023",
        format!("parameter \"{name}\" requires a Boolean value"),
    ))
}

fn float_digits(name: &str, value: &str) -> SqlResult<String> {
    let digits: i64 = value.trim().parse().map_err(|_| invalid(name, value))?;
    if !(-15..=3).contains(&digits) {
        let message =
            format!("{digits} is outside the valid range for parameter \"{name}\" (-15 .. 3)");
        return Err(error("22023", message));
    }
    Ok(digits.to_string())
}

/// All text is UTF-8. `SQL_ASCII` asks for it as it is stored.
fn client_encoding(value: &str) -> SqlResult<String> {
    const OTHERS: [&str; 17] = [
        "abc", "alt", "big5", "euc", "gb18030", "gbk", "iso8859", "johab", "koi8", "latin",
        "mskanji", "mule", "shiftjis", "sjis", "tcvn", "uhc", "win",
    ];
    let mut key = value.to_ascii_lowercase();
    key.retain(|c| c.is_ascii_alphanumeric());
    match key.as_str() {
        "utf8" | "unicode" => Ok("UTF8".into()),
        "sqlascii" => Ok("SQL_ASCII".into()),
        key if OTHERS.iter().any(|name| key.starts_with(name)) => {
            // Some clients ask for that of their terminal.
            Err(unsupported("client_encoding", value).with_hint(
                "All text is UTF-8. With psql, set the environment variable PGCLIENTENCODING=UTF8.",
            ))
        }
        _ => Err(invalid("client_encoding", value)),
    }
}

/// Dates are written as `ISO`, and read as `MDY` where that matters.
fn date_style(value: &str) -> SqlResult<String> {
    let (mut style, mut order) = (None, None);
    let words = value.split(',').map(|w| w.trim().to_ascii_lowercase());
    for word in words.filter(|_| !value.trim().is_empty()) {
        let (slot, found) = match word.as_str() {
            "iso" => (&mut style, "ISO"),
            "sql" => (&mut style, "SQL"),
            "german" => (&mut style, "German"),
            w if w.starts_with("postgres") => (&mut style, "Postgres"),
            "ymd" => (&mut order, "YMD"),
            "dmy" => (&mut order, "DMY"),
            w if w.starts_with("euro") => (&mut order, "DMY"),
            "mdy" | "us" => (&mut order, "MDY"),
            w if w.starts_with("noneuro") => (&mut order, "MDY"),
            "default" => continue,
            _ => {
                let detail = format!("Unrecognized key word: \"{word}\".");
                return Err(invalid("DateStyle", value).with_detail(detail));
            }
        };
        if slot.replace(found).is_some_and(|old| old != found) {
            let detail = "Conflicting \"DateStyle\" specifications.";
            return Err(invalid("DateStyle", value).with_detail(detail));
        }
    }
    match (style.unwrap_or("ISO"), order.unwrap_or("MDY")) {
        ("ISO", "MDY") => Ok("ISO, MDY".into()),
        _ => Err(unsupported("DateStyle", value)),
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    /// What PostgreSQL 18 shows after `SET`, or the SQLSTATE. `0A000` is for what only it can do.
    #[test]
    fn values_are_checked_and_written_as_in_postgres() {
        for (name, value, expected) in [
            ("client_encoding", "utf-8", "UTF8"),
            ("client_encoding", "Unicode", "UTF8"),
            ("client_encoding", "sql_ascii", "SQL_ASCII"),
            ("client_encoding", "LATIN1", "0A000"),
            ("client_encoding", "win1252", "0A000"),
            ("client_encoding", "foo", "22023"),
            ("client_encoding", "", "22023"),
            ("datestyle", "iso", "ISO, MDY"),
            ("datestyle", "ISO,MDY", "ISO, MDY"),
            ("datestyle", "ISO , MDY", "ISO, MDY"),
            ("datestyle", "us", "ISO, MDY"),
            ("datestyle", "", "ISO, MDY"),
            ("datestyle", "iso, iso", "ISO, MDY"),
            ("datestyle", "ISO, DMY", "0A000"),
            ("datestyle", "German", "0A000"),
            ("datestyle", "iso, german", "22023"),
            ("datestyle", "iso mdy", "22023"),
            ("datestyle", "foo", "22023"),
            ("intervalstyle", "POSTGRES", "postgres"),
            ("intervalstyle", "iso_8601", "0A000"),
            ("intervalstyle", "foo", "22023"),
            ("bytea_output", "HEX", "hex"),
            ("bytea_output", "escape", "0A000"),
            ("bytea_output", "foo", "22023"),
            ("standard_conforming_strings", "1", "on"),
            ("standard_conforming_strings", "off", "0A000"),
            ("default_transaction_read_only", "t", "on"),
            ("default_transaction_read_only", "of", "off"),
            ("default_transaction_read_only", "o", "22023"),
            ("default_transaction_read_only", "maybe", "22023"),
            ("default_transaction_read_only", "", "22023"),
            (
                "default_transaction_isolation",
                "Repeatable Read",
                "repeatable read",
            ),
            ("default_transaction_isolation", "x serializable", "22023"),
            ("extra_float_digits", "3", "3"),
            ("extra_float_digits", "4", "22023"),
            ("extra_float_digits", "x", "22023"),
            ("timezone", "europe/stockholm", "Europe/Stockholm"),
            ("timezone", "utc", "UTC"),
            ("timezone", "zulu", "Zulu"),
            ("timezone", "-3", "<-03>+03"),
            ("timezone", "+3", "<+03>-03"),
            ("timezone", "5.5", "<+05:30>-05:30"),
            ("timezone", "INTERVAL '-08:00' HOUR TO MINUTE", "<-08>+08"),
            ("timezone", "+02:00", "+02:00"),
            ("timezone", "UTC+3", "UTC+3"),
            ("timezone", "GMT-03:00", "GMT-03:00"),
            ("timezone", "<+03>-03", "<+03>-03"),
            ("timezone", "CET-1CEST", "0A000"),
            ("timezone", "est5edt", "EST5EDT"),
            ("timezone", "UTC+100", "UTC+100"),
            ("timezone", "AAA4", "AAA4"),
            ("timezone", "200", "22023"),
            ("timezone", "PST", "22023"),
            ("timezone", "Z", "22023"),
            ("timezone", "Foo/Bar", "22023"),
            ("timezone", "", "22023"),
            ("server_version", "9.0", "55P02"),
            ("max_connections", "9", "55P02"),
            ("application_name", "UTF8", "UTF8"),
            ("work_mem", " 64MB ", "64MB"),
            ("work_mem", "1.5 GB", "1.5 GB"),
            ("work_mem", "64mb", "22023"),
            ("work_mem", "MB", "22023"),
            ("work_mem", "foo", "22023"),
            ("work_mem", "", "22023"),
            ("deadlock_timeout", "1min", "1min"),
            ("deadlock_timeout", "1kB", "22023"),
            ("log_min_duration_statement", "-1", "-1"),
            ("seq_page_cost", "1e2", "1e2"),
            ("seq_page_cost", "x", "22023"),
            ("geqo_threshold", "3kB", "22023"),
            ("jit", "false", "off"),
            ("jit", "maybe", "22023"),
            ("log_statement", "ALL", "all"),
            ("log_statement", "on", "22023"),
            ("compute_query_id", "yes", "on"),
            ("constraint_exclusion", "partition", "partition"),
            ("synchronous_commit", "0", "off"),
            ("synchronous_commit", "remote_write", "remote_write"),
            ("synchronous_commit", "foo", "22023"),
        ] {
            let shown = check_value(name, value).unwrap_or_else(|e| e.sqlstate().to_string());
            assert_eq!(shown, expected, "{name} = {value:?}");
        }
    }

    #[test]
    fn custom_names_are_words_with_dots() {
        for name in ["app.user", "a.b.c", "_x.y$1"] {
            assert!(check_custom_name(name).is_ok(), "{name}");
        }
        for name in ["9a.b", "a.", ".b", "a.b-c"] {
            let e = check_custom_name(name).unwrap_err();
            assert_eq!(e.sqlstate(), "42602", "{name}");
        }
    }
}
