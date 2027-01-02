//! Names of the functions that are built in. All others are looked up in the catalog.

use std::collections::HashSet;
use std::sync::LazyLock;

use crate::executor::is_agg_name;
use crate::{encoding, extensions, geo, net, scalar, tsearch};

static NAMES: LazyLock<HashSet<&str>> = LazyLock::new(|| {
    "_pg_char_max_length _pg_truetypid _pg_truetypmod abs acldefault aclexplode array_append array_cat array_fill array_length array_lower array_position array_prepend
    array_to_string array_upper bm25_score btrim cardinality ceil ceiling char_length
    character_length clock_timestamp coalesce col_description concat concat_ws cume_dist
    current_branch current_database current_date current_role current_schema current_schemas current_setting
    current_time current_user currval date_part date_trunc dense_rank extract first_value floor format
    format_type fts_match gen_random_uuid gen_uuid_v7 generate_series generate_subscripts get_byte greatest
    has_any_column_privilege has_database_privilege has_function_privilege has_schema_privilege has_sequence_privilege
    has_parameter_privilege has_table_privilege hashtext hashtextextended int2shl int2shr int4shl int4shr int8shl int8shr json_array_elements json_array_elements_text json_array_length json_build_array json_build_object json_each json_each_text json_extract_path
    json_extract_path_text json_object_keys json_populate_record json_populate_recordset json_strip_nulls json_to_record json_to_recordset json_typeof jsonb_array_elements jsonb_array_elements_text jsonb_array_length jsonb_build_array
    jsonb_build_object jsonb_each jsonb_each_text jsonb_extract_path jsonb_extract_path_text jsonb_object_keys jsonb_path_exists jsonb_path_match jsonb_path_query jsonb_path_query_array jsonb_path_query_first jsonb_populate_record jsonb_populate_recordset jsonb_set jsonb_strip_nulls
    jsonb_to_record jsonb_to_recordset jsonb_typeof kvist_branch kvist_current_commit kvist_last_commit kvist_register_read_set
    kvist_unregister_read_set kvist_unregister_read_sets_by_prefix lag last_value lastval lead least
    left length localtime localtimestamp log lower lpad ltrim make_date make_interval make_time make_timestamp make_timestamptz md5 merge_action nextval normalize now nth_value ntile nullif num_nonnulls num_nulls
    obj_description octet_length overlay
    percent_rank pg_advisory_lock pg_advisory_unlock pg_advisory_unlock_all pg_advisory_xact_lock
    pg_backend_pid pg_blocking_pids pg_control_system pg_basetype pg_collation_is_visible pg_current_wal_lsn pg_current_xact_id pg_database_size
    pg_encoding_to_char pg_function_is_visible pg_get_constraintdef pg_get_expr
    pg_get_function_arguments pg_get_function_identity_arguments pg_get_function_result
    pg_get_functiondef pg_get_indexdef pg_get_partkeydef pg_get_ruledef pg_get_serial_sequence pg_get_statisticsobjdef_columns
    pg_get_triggerdef pg_get_userbyid pg_get_viewdef pg_has_role pg_is_in_recovery pg_last_wal_replay_lsn pg_notify
    pg_partition_ancestors pg_partition_root pg_partition_tree pg_postmaster_start_time pg_relation_is_publishable pg_relation_is_updatable pg_relation_size
    pg_sequence_last_value pg_size_pretty pg_table_is_visible pg_table_size pg_tablespace_location pg_total_relation_size
    pg_trigger_depth pg_try_advisory_lock pg_try_advisory_xact_lock pg_type_is_visible pg_typeof position pow power
    quote_ident quote_literal quote_nullable random rank regexp_match regexp_matches regexp_replace regexp_split_to_array regexp_split_to_table repeat replace right round row row_number
    row_to_json rpad rrf_score rtrim session_user set_byte set_config set_limit setval shobj_description split_part sqrt starts_with
    statement_timestamp string_to_array string_to_table strpos substr substring timezone to_json to_jsonb
    to_regclass to_regtype to_regnamespace to_regproc to_regprocedure to_regrole transaction_timestamp trim trunc txid_current unnest upper uuid_generate_v4 uuidv7 version"
        .split_whitespace()
        .collect()
});

/// Whether `name`, which has no schema, is a function that needs no catalog.
pub fn is_builtin(name: &str) -> bool {
    let known = |name: &str| {
        NAMES.contains(name)
            || name.starts_with("__kvist_")
            || is_agg_name(name)
            || tsearch::functions::result_type(name).is_some()
            || extensions::result_type(name).is_some()
            || encoding::result_type(name).is_some()
            || geo::functions::is_function(name)
            || net::is_function(name)
            || scalar::is_function(name)
    };
    match name.bytes().any(|b| b.is_ascii_uppercase()) {
        true => known(&name.to_ascii_lowercase()),
        false => known(name),
    }
}

/// Whether a function that is built in may give another result each time.
pub(crate) fn is_volatile_builtin(name: &str) -> bool {
    matches!(
        name.to_ascii_lowercase().as_str(),
        "random"
            | "gen_random_uuid"
            | "uuid_generate_v4"
            | "uuidv7"
            | "gen_uuid_v7"
            | "clock_timestamp"
            | "timeofday"
            | "gen_random_bytes"
            | "gen_salt"
            | "set_limit"
            | "set_config"
            | "nextval"
            | "setval"
            | "currval"
            | "lastval"
            | "txid_current"
            | "pg_current_xact_id"
            | "pg_blocking_pids"
            | "pg_control_system"
            | "pg_sleep"
            | "pg_notify"
            | "pg_advisory_lock"
            | "pg_advisory_xact_lock"
            | "pg_try_advisory_lock"
            | "pg_try_advisory_xact_lock"
            | "pg_advisory_unlock"
            | "pg_advisory_unlock_all"
            | "kvist_register_read_set"
            | "kvist_unregister_read_set"
            | "kvist_unregister_read_sets_by_prefix"
    )
}

#[cfg(test)]
mod tests {
    use super::*;

    /// The names in the arms of the outermost `match` of a function: `"name"` or `| "name"`, each
    /// after `indent` or more spaces.
    fn names_in(source: &str, function: &str, indent: usize) -> Vec<String> {
        let start = source.find(function).expect(function);
        let end = start + source[start..].find("\n}\n").unwrap();
        let mut found = Vec::new();
        for line in source[start..end].lines() {
            let Some(arm) = line.get(indent..) else {
                continue;
            };
            if !line.starts_with(&" ".repeat(indent)) || !arm.starts_with(['"', '|']) {
                continue;
            }
            for name in arm.split("=>").next().unwrap().split('|') {
                let name = name.trim().trim_matches('"');
                if !name.is_empty() && name.bytes().all(|b| b.is_ascii_alphanumeric() || b == b'_')
                {
                    found.push(name.to_string());
                }
            }
        }
        found
    }

    /// A name that is missing above would be looked up in the catalog instead.
    #[test]
    fn all_functions_are_listed() {
        let evaluated = names_in(include_str!("eval.rs"), "fn eval_scalar_function", 8);
        assert!(evaluated.len() > 100, "found only {}", evaluated.len());
        let typed = names_in(include_str!("typing.rs"), "fn function(", 8);
        assert!(typed.len() > 100, "found only {}", typed.len());
        let of_session = names_in(include_str!("executor.rs"), "fn is_session_function(", 12);
        assert!(of_session.len() > 20, "found only {}", of_session.len());
        for name in [evaluated, typed, of_session].concat() {
            assert!(is_builtin(&name), "{name} is not listed");
        }
    }

    #[test]
    fn what_the_catalog_shows_is_there() {
        for name in crate::pg_catalog::builtin_names() {
            assert!(is_builtin(name), "{name} is in pg_proc");
        }
    }

    /// Every volatile builtin must be explicitly classified as either:
    /// - `PURE_VOLATILE_READS`: changes value per call without mutating shared/session state
    ///   outside the statement, OR
    /// - `GUARDED_SIDE_EFFECT_VOLATILES`: mutates session/store/RNG/lock/sequence/reactive state
    ///   and MUST call `before_side_effect` and return `false` from `function_is_demotable_read`.
    ///
    /// Adding a new volatile builtin without classifying and guarding it fails this test.
    #[test]
    fn all_volatile_builtins_are_audited_for_inline_safety() {
        const PURE_VOLATILE_READS: &[&str] = &[
            "clock_timestamp",
            "timeofday",
            "gen_random_uuid",
            "uuid_generate_v4",
            "uuidv7",
            "pg_blocking_pids",
            "pg_control_system",
            "gen_uuid_v7",
            "gen_random_bytes",
            "gen_salt",
            "currval",
            "lastval",
        ];
        const GUARDED_SIDE_EFFECT_VOLATILES: &[&str] = &[
            "random",
            "set_limit",
            "set_config",
            "nextval",
            "setval",
            "txid_current",
            "pg_current_xact_id",
            "pg_sleep",
            "pg_notify",
            "pg_advisory_lock",
            "pg_advisory_xact_lock",
            "pg_try_advisory_lock",
            "pg_try_advisory_xact_lock",
            "pg_advisory_unlock",
            "pg_advisory_unlock_all",
            "kvist_register_read_set",
            "kvist_unregister_read_set",
            "kvist_unregister_read_sets_by_prefix",
        ];

        let mut volatile_names = Vec::new();
        for name in NAMES
            .iter()
            .copied()
            .chain(crate::pg_catalog::builtin_names())
            .chain(
                ["timeofday", "gen_random_bytes", "gen_salt", "pg_sleep"]
                    .iter()
                    .copied(),
            )
        {
            if is_volatile_builtin(name) && !volatile_names.contains(&name) {
                volatile_names.push(name);
            }
        }
        assert!(
            volatile_names.len() >= 25,
            "expected >= 25 volatile builtins, found {}",
            volatile_names.len()
        );
        for name in &volatile_names {
            let in_pure = PURE_VOLATILE_READS.contains(name);
            let in_guarded = GUARDED_SIDE_EFFECT_VOLATILES.contains(name);
            assert!(
                in_pure ^ in_guarded,
                "volatile builtin `{name}` must be in exactly one of PURE_VOLATILE_READS or GUARDED_SIDE_EFFECT_VOLATILES"
            );
            if in_guarded {
                let stmts = crate::parse_sql(&format!("SELECT {name}()")).unwrap();
                assert!(
                    !crate::Session::stmt_is_demotable_read(&stmts[0]),
                    "guarded volatile builtin `{name}` must NOT be demotable"
                );
            }
        }
    }
}
